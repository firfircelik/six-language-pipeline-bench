//! ETL stage: gz NDJSON -> bronze/silver Parquet per hour (parallel across hour files), sequential commit (DQ, drift, state), gold.
//! Semantics: SEMANTICS.md section 2 and the Python reference; line numbers are 1-based over non-empty lines.
use crate::pq::{ts_type, Sink};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use serde::Deserialize;
use serde_json::{json, Map, Value as J};
use sha2::{Digest, Sha256};
use sonic_rs::{JsonContainerTrait, JsonValueTrait, LazyValue, Value};
use crate::stage::{self, JV};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

const TOPKEY_SAMPLE: u64 = 2000;

fn schema(cols: &[(&str, DataType)]) -> SchemaRef {
    Arc::new(Schema::new(cols.iter().map(|(n, t)| Field::new(*n, t.clone(), true)).collect::<Vec<_>>()))
}
pub fn bronze_schema() -> SchemaRef {
    use DataType::*;
    schema(&[("id", Int64), ("type", Utf8), ("created_at", ts_type()), ("actor_id", Int64), ("actor_login", Utf8), ("repo_id", Int64),
             ("repo_name", Utf8), ("org_login", Utf8), ("public", Boolean), ("payload", Utf8)])
}
pub fn silver_schema() -> SchemaRef {
    use DataType::*;
    schema(&[("id", Int64), ("type", Utf8), ("created_at", ts_type()), ("actor_login", Utf8), ("repo_name", Utf8), ("org_login", Utf8), ("action", Utf8)])
}
pub fn pr_schema() -> SchemaRef {
    use DataType::*;
    schema(&[("id", Int64), ("created_at", ts_type()), ("repo_name", Utf8), ("action", Utf8), ("number", Int64), ("merged", Boolean),
             ("additions", Int64), ("deletions", Int64), ("changed_files", Int64), ("commits", Int64), ("comments", Int64),
             ("review_comments", Int64), ("pr_created_at", ts_type()), ("pr_closed_at", ts_type()), ("draft", Boolean), ("author_association", Utf8)])
}

#[derive(Deserialize)]
struct Ev<'a> {
    #[serde(default)] id: Option<Value>,
    #[serde(default, rename = "type")] typ: Option<Value>,
    #[serde(default)] created_at: Option<Value>,
    #[serde(default)] actor: Option<Value>,
    #[serde(default)] repo: Option<Value>,
    #[serde(default)] org: Option<Value>,
    #[serde(default)] public: Option<Value>,
    #[serde(default, borrow)] payload: Option<LazyValue<'a>>,
}

#[derive(Deserialize)]
struct Payload<'a> {
    #[serde(default)] action: Option<Value>,
    #[serde(default)] number: Option<Value>,
    #[serde(default, borrow)] pull_request: Option<LazyValue<'a>>,
}

/// Python truthiness of a JSON value
fn truthy<V: JV>(v: &V) -> bool {
    if v.j_null() { return false; }
    if let Some(b) = v.j_bool() { return b; }
    if let Some(s) = v.j_str() { return !s.is_empty(); }
    if v.j_is_number() { return v.j_f64().map(|x| x != 0.0).unwrap_or(true); }
    if let Some(a) = v.j_arr_len() { return a != 0; }
    if let Some(o) = v.j_obj_len() { return o != 0; }
    true
}
/// int64 only: bool, float, integers wider than int64 -> None (SEMANTICS 1)
fn as_int<V: JV>(v: Option<&V>) -> Option<i64> {
    let v = v?;
    if v.j_is_bool() { return None; }
    if v.j_is_i64() { v.j_i64() } else { None }
}
fn as_bool<V: JV>(v: Option<&V>) -> Option<bool> { v.and_then(|v| v.j_bool()) }
fn as_str<V: JV>(v: Option<&V>) -> Option<&str> { v.and_then(|v| v.j_str()) }
/// RFC 3339 with offset -> UTC microseconds
pub fn to_us(s: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(s).ok().map(|d| d.timestamp_micros())
}
/// dict.get(key, default) with Python semantics: missing -> default, null -> None
fn get_str<'v, V: JV>(o: Option<&'v V>, k: &str) -> Option<Option<&'v str>> {
    match o.and_then(|o| o.j_get(k)) { None => None, Some(v) if v.j_null() => Some(None), Some(v) => Some(v.j_str()) }
}
fn get_i64<V: JV>(o: Option<&V>, k: &str) -> Option<Option<i64>> {
    match o.and_then(|o| o.j_get(k)) { None => None, Some(v) if v.j_null() => Some(None), Some(v) => Some(as_int(Some(v))) }
}

pub fn file_sha(p: &Path) -> std::io::Result<String> {
    let mut f = File::open(p)?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 { break; }
        h.update(&buf[..n]);
    }
    Ok(h.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

/// "2025-09-03-11.json.gz" -> (date, hour)
pub fn parse_name(p: &Path) -> Option<(String, u32)> {
    let n = p.file_name()?.to_str()?.strip_suffix(".json.gz")?;
    if n.len() < 12 { return None; }
    let (d, h) = (&n[..10], &n[11..]);
    if n.as_bytes()[10] != b'-' { return None; }
    chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d").ok()?;
    let h: u32 = h.parse().ok()?;
    if h > 23 { return None; }
    Some((d.to_string(), h))
}
pub fn hour_start_us(d: &str, h: u32) -> i64 {
    let nd = chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d").unwrap();
    nd.and_hms_opt(h, 0, 0).unwrap().and_utc().timestamp_micros()
}
fn fmt_us(us: i64) -> String {
    chrono::DateTime::from_timestamp_micros(us).unwrap().format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

fn id_of<V: JV>(v: &Option<V>) -> Option<i64> {
    let v = v.as_ref()?;
    if let Some(s) = v.j_str() { return s.trim().parse::<i64>().ok(); }
    if let Some(b) = v.j_bool() { return Some(b as i64); }
    if v.j_is_i64() { return v.j_i64(); }
    if v.j_is_f64() { let f = v.j_f64()?; if f.is_finite() && f.abs() < 9.2e18 { return Some(f.trunc() as i64); } }
    None
}
fn qid<V: JV>(v: &Option<V>) -> J {
    match v {
        Some(v) if v.j_str().is_some() => J::String(v.j_str().unwrap().to_string()),
        Some(v) if v.j_is_i64() || v.j_is_u64() => J::String(v.j_num_str().unwrap_or_default()),
        Some(v) if v.j_is_bool() => J::String(if v.j_bool().unwrap() { "True".into() } else { "False".into() }),
        _ => J::Null,
    }
}

#[derive(Deserialize)]
struct EvS<'a> {
    #[serde(default)] id: Option<serde_json::Value>,
    #[serde(default, rename = "type")] typ: Option<serde_json::Value>,
    #[serde(default)] created_at: Option<serde_json::Value>,
    #[serde(default)] actor: Option<serde_json::Value>,
    #[serde(default)] repo: Option<serde_json::Value>,
    #[serde(default)] org: Option<serde_json::Value>,
    #[serde(default)] public: Option<serde_json::Value>,
    #[serde(default, borrow)] payload: Option<&'a serde_json::value::RawValue>,
}
#[derive(Deserialize)]
struct PayloadS<'a> {
    #[serde(default)] action: Option<serde_json::Value>,
    #[serde(default)] number: Option<serde_json::Value>,
    #[serde(default, borrow)] pull_request: Option<&'a serde_json::value::RawValue>,
}

enum Parsed<V> { Bad, Ok(Ev2<V>) }
use crate::stage::Ev2;

fn parse_sonic(line: &[u8]) -> Parsed<Value> {
    match sonic_rs::from_slice::<Ev>(line) {
        Ok(ev) => {
            let keys = if true { sonic_rs::from_slice::<Value>(line).ok().map(|v| v.j_keys()).unwrap_or_default() } else { vec![] };
            Parsed::Ok(Ev2 { id: ev.id, typ: ev.typ, created_at: ev.created_at, actor: ev.actor, repo: ev.repo, org: ev.org, public: ev.public,
                             payload: ev.payload.as_ref().map(|p| p.as_raw_str().to_string()), keys })
        }
        Err(_) => Parsed::Bad,
    }
}
fn parse_serde(line: &[u8]) -> Parsed<serde_json::Value> {
    match serde_json::from_slice::<EvS>(line) {
        Ok(ev) => {
            let keys = serde_json::from_slice::<serde_json::Value>(line).ok().map(|v| v.j_keys()).unwrap_or_default();
            Parsed::Ok(Ev2 { id: ev.id, typ: ev.typ, created_at: ev.created_at, actor: ev.actor, repo: ev.repo, org: ev.org, public: ev.public,
                             payload: ev.payload.as_ref().map(|p| p.get().to_string()), keys })
        }
        Err(_) => Parsed::Bad,
    }
}

pub fn process_hour(path: &Path, lake: &Path) -> std::io::Result<J> {
    if stage::use_serde() { process_hour_g::<serde_json::Value, fn(&[u8]) -> Parsed<serde_json::Value>>(path, lake, parse_serde, payload_serde) }
    else { process_hour_g::<Value, fn(&[u8]) -> Parsed<Value>>(path, lake, parse_sonic, payload_sonic) }
}

struct PObj<V> { action: Option<V>, number: Option<V>, pull_request: Option<String> }
fn payload_sonic(praw: &str) -> Option<PObj<Value>> {
    sonic_rs::from_str::<Payload>(praw).ok().map(|p| PObj { action: p.action, number: p.number, pull_request: p.pull_request.as_ref().map(|l| l.as_raw_str().to_string()) })
}
fn payload_serde(praw: &str) -> Option<PObj<serde_json::Value>> {
    serde_json::from_str::<PayloadS>(praw).ok().map(|p| PObj { action: p.action, number: p.number, pull_request: p.pull_request.as_ref().map(|l| l.get().to_string()) })
}
fn pr_value_sonic(r: &str) -> Option<Value> { sonic_rs::from_str::<Value>(r).ok() }

fn process_hour_g<V: JV, F>(path: &Path, lake: &Path, parse: fn(&[u8]) -> Parsed<V>, pparse: fn(&str) -> Option<PObj<V>>) -> std::io::Result<J>
where V: serde::de::DeserializeOwned {
    let _ = pr_value_sonic;
    let t0 = std::time::Instant::now();
    let (d, h) = parse_name(path).ok_or_else(|| std::io::Error::other("bad file name"))?;
    let key = format!("dt={d}/hour={h:02}");
    let lo = hour_start_us(&d, h);
    let hi = lo + 3_600_000_000;
    let mut bronze = Sink::new(&lake.join("bronze/events").join(&key).join("part.parquet"), bronze_schema())?;
    let mut silver = Sink::new(&lake.join("silver/events").join(&key).join("part.parquet"), silver_schema())?;
    let mut prs = Sink::new(&lake.join("silver/pull_requests").join(&key).join("part.parquet"), pr_schema())?;
    let qpath = lake.join("quarantine").join(&key).join("rejects.jsonl");
    std::fs::create_dir_all(qpath.parent().unwrap())?;
    let qtmp = qpath.with_extension("jsonl.tmp");
    let mut qf = std::io::BufWriter::new(File::create(&qtmp)?);
    let (mut lines_in, mut rows_ok, mut dup, mut empty_ar, mut org_null, mut pr_events, mut pr_closed, mut pr_missing) = (0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64);
    let mut quarantined: BTreeMap<String, u64> = BTreeMap::new();
    let mut type_counts: BTreeMap<String, u64> = BTreeMap::new();
    let (mut top_keys, mut pr_keys): (BTreeSet<String>, BTreeSet<String>) = (BTreeSet::new(), BTreeSet::new());
    let mut seen: HashSet<i64> = HashSet::with_capacity(200_000);
    let f = File::open(path)?;
    let gz = flate2::read::MultiGzDecoder::new(BufReader::with_capacity(1 << 20, f));
    let mut rd = stage::Chunks::new(gz);
    let mut stg = stage::Stages::default();
    stage::write_reset();
    macro_rules! quarantine {
        ($reason:expr, $ln:expr, $raw:expr, $id:expr) => {{
            *quarantined.entry($reason.to_string()).or_default() += 1;
            let o = json!({"reason": $reason, "id": $id, "line_no": $ln, "raw": String::from_utf8_lossy($raw)});
            serde_json::to_writer(&mut qf, &o)?;
            qf.write_all(b"\n")?
        }};
    }
    let mut clk = stage::Lap::new();
    loop {
        let chunk = rd.next_chunk()?;
        stg.read += clk.lap();
        let mut parsed: Vec<(Vec<u8>, u64, Parsed<V>, bool)> = Vec::with_capacity(chunk.len());
        for line in chunk {
            if line.is_empty() { continue; }
            lines_in += 1;
            let first = line.iter().find(|c| !c.is_ascii_whitespace()).copied();
            if std::str::from_utf8(&line).is_err() || first != Some(b'{') {
                parsed.push((line, lines_in, Parsed::Bad, true));
                continue;
            }
            let p = parse(&line);
            parsed.push((line, lines_in, p, false));
        }
        stg.parse += clk.lap();
        let wbefore = stage::write_get();
        for (line, ln, p, prebad) in parsed {
            if prebad { quarantine!("malformed_json", ln, &line, J::Null); continue; }
            let ev = match p { Parsed::Ok(e) => e, Parsed::Bad => { quarantine!("malformed_json", ln, &line, J::Null); continue; } };
            if ln <= TOPKEY_SAMPLE { for k in &ev.keys { top_keys.insert(k.clone()); } }
            let eid = id_of(&ev.id);
            let etype_s = ev.typ.as_ref().and_then(|t| t.j_str()).filter(|s| !s.is_empty()).map(|s| s.to_string());
            let cat_ok = ev.created_at.as_ref().map(truthy).unwrap_or(false);
            let (eid, etype) = match (eid, etype_s, cat_ok) {
                (Some(i), Some(t), true) => (i, t),
                _ => { quarantine!("missing_required", ln, &line, qid(&ev.id)); continue; }
            };
            let etype = etype.as_str();
            let ts = match ev.created_at.as_ref().and_then(|c| c.j_str()).and_then(to_us) {
                Some(t) => t,
                None => { quarantine!("bad_timestamp", ln, &line, qid(&ev.id)); continue; }
            };
            if ts < lo || ts >= hi { quarantine!("out_of_window", ln, &line, qid(&ev.id)); continue; }
            if !seen.insert(eid) { dup += 1; continue; }
            rows_ok += 1;
            *type_counts.entry(etype.to_string()).or_default() += 1;
            let actor = ev.actor.as_ref().filter(|a| a.j_is_object());
            let repo = ev.repo.as_ref().filter(|a| a.j_is_object());
            let alogin = get_str(actor, "login").unwrap_or(Some(""));
            let rname = get_str(repo, "name").unwrap_or(Some(""));
            let falsy = |v: Option<&V>| v.map(|v| !truthy(v)).unwrap_or(true);
            if falsy(actor.and_then(|a| a.j_get("login"))) || falsy(repo.and_then(|r| r.j_get("name"))) { empty_ar += 1; }
            let org_login: Option<&str> = match ev.org.as_ref().filter(|o| o.j_is_object()) { Some(o) => get_str(Some(o), "login").unwrap_or(Some("")), None => None };
            if org_login.is_none() { org_null += 1; }
            let public = ev.public.as_ref().map(truthy).unwrap_or(false);
            let praw_s = ev.payload.as_deref().map(|p| p.trim()).unwrap_or("null").to_string();
            let praw = praw_s.as_str();
            let ptruthy = !matches!(praw, "null" | "{}" | "[]" | "\"\"" | "0" | "false" | "0.0" | "-0");
            let pobj: Option<PObj<V>> = if ptruthy && praw.starts_with('{') { pparse(praw) } else { None };
            let payload_is_dict = !ptruthy || praw.starts_with('{');
            bronze.i64(0, Some(eid)); bronze.str(1, Some(etype)); bronze.ts(2, Some(ts));
            bronze.i64(3, get_i64(actor, "id").unwrap_or(Some(0))); bronze.str(4, alogin);
            bronze.i64(5, get_i64(repo, "id").unwrap_or(Some(0))); bronze.str(6, rname);
            bronze.str(7, org_login); bronze.bool(8, Some(public)); bronze.str(9, Some(if ptruthy { praw } else { "{}" }));
            bronze.end_row()?;
            let action: Option<String> = if etype != "PushEvent" && payload_is_dict { pobj.as_ref().and_then(|p| as_str(p.action.as_ref())).map(|s| s.to_string()) } else { None };
            let action = action.as_deref();
            if etype == "PullRequestEvent" {
                pr_events += 1;
                let praw_pr: Option<String> = pobj.as_ref().and_then(|p| p.pull_request.clone());
                let p: Option<V> = praw_pr.as_deref().and_then(|r0| {
                    let r = r0.trim();
                    if r.starts_with('{') { serde_json_or_sonic::<V>(r) } else { None }
                });
                let pv = p.as_ref();
                if let Some(o) = pv.filter(|v| v.j_is_object()) { for k in o.j_keys() { pr_keys.insert(k); } }
                let g = |k: &str| pv.and_then(|v| v.j_get(k));
                let merged = as_bool(g("merged"));
                let add = as_int(g("additions"));
                prs.i64(0, Some(eid)); prs.ts(1, Some(ts)); prs.str(2, rname); prs.str(3, action);
                prs.i64(4, as_int(pobj.as_ref().and_then(|p| p.number.as_ref()))); prs.bool(5, merged); prs.i64(6, add);
                prs.i64(7, as_int(g("deletions"))); prs.i64(8, as_int(g("changed_files"))); prs.i64(9, as_int(g("commits")));
                prs.i64(10, as_int(g("comments"))); prs.i64(11, as_int(g("review_comments")));
                prs.ts(12, as_str(g("created_at")).and_then(to_us)); prs.ts(13, as_str(g("closed_at")).and_then(to_us));
                prs.bool(14, as_bool(g("draft"))); prs.str(15, as_str(g("author_association")));
                prs.end_row()?;
                if action == Some("closed") {
                    pr_closed += 1;
                    if merged.is_none() || add.is_none() { pr_missing += 1; }
                }
            }
            silver.i64(0, Some(eid)); silver.str(1, Some(etype)); silver.ts(2, Some(ts)); silver.str(3, alogin);
            silver.str(4, rname); silver.str(5, org_login); silver.str(6, action);
            silver.end_row()?;
        }
        stg.trans += clk.lap() - (stage::write_get() - wbefore);
        if rd.eof { break; }
    }
    let qf = qf.into_inner().map_err(|e| e.into_error())?;
    qf.sync_all()?;
    drop(qf);
    std::fs::rename(&qtmp, &qpath)?;
    let tw = std::time::Instant::now();
    bronze.close()?; silver.close()?; prs.close()?;
    stg.write = stage::write_get() + tw.elapsed().as_secs_f64();
    let mut rep = json!({"file": path.file_name().unwrap().to_str().unwrap(), "key": key, "sha256": file_sha(path)?, "bytes": std::fs::metadata(path)?.len(),
        "lines_in": lines_in, "rows_ok": rows_ok, "dup_in_file": dup, "quarantined": quarantined, "empty_actor_or_repo": empty_ar,
        "org_null": org_null, "pr_events": pr_events, "pr_closed": pr_closed, "pr_closed_missing_features": pr_missing, "type_counts": type_counts,
        "top_level_keys_sampled": top_keys, "pull_request_keys": pr_keys, "seconds": t0.elapsed().as_secs_f64(), "_start_us": lo});
    rep["_stages"] = json!([stg.read, stg.parse, stg.trans, stg.write]);
    Ok(rep)
}

fn serde_json_or_sonic<V: JV + serde::de::DeserializeOwned>(r: &str) -> Option<V> {
    // V is either sonic_rs::Value or serde_json::Value; both parse JSON text
    if stage::use_serde() { serde_json::from_str::<V>(r).ok() }
    else { sonic_rs::from_str::<V>(r).ok() }
}

fn write_json_atomic(path: &Path, v: &J) -> std::io::Result<()> {
    std::fs::create_dir_all(path.parent().unwrap())?;
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(v)?)?;
    std::fs::rename(&tmp, path)
}

fn str_set(v: &J) -> BTreeSet<String> {
    v.as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default()
}

pub fn commit(reps: &mut [J], st: &mut J, lake: &Path) -> std::io::Result<Vec<String>> {
    let mut failed = Vec::new();
    for rep in reps.iter_mut() {
        let cur = str_set(&rep["pull_request_keys"]);
        if str_set(&st["pr_schema_baseline"]).is_empty() && !cur.is_empty() { st["pr_schema_baseline"] = json!(cur); }
        let base = str_set(&st["pr_schema_baseline"]);
        let added: Vec<&String> = cur.difference(&base).collect();
        let removed: Vec<&String> = base.difference(&cur).collect();
        rep["pr_keys_added_vs_baseline"] = json!(added);
        rep["pr_keys_removed_vs_baseline"] = json!(removed);
        let q: u64 = rep["quarantined"].as_object().unwrap().values().map(|v| v.as_u64().unwrap()).sum();
        let n = |k: &str| rep[k].as_u64().unwrap() as f64;
        let checks = json!({
            "quarantine_rate_le_1pct": (q as f64) <= 0.01 * n("lines_in"),
            "empty_actor_repo_le_0.1pct": n("empty_actor_or_repo") <= 0.001 * n("rows_ok"),
            "closed_pr_features_present_ge_95pct": n("pr_closed") == 0.0 || n("pr_closed_missing_features") <= 0.05 * n("pr_closed"),
            "pr_schema_no_removed_keys": removed.is_empty(),
        });
        let pr_ok = checks["closed_pr_features_present_ge_95pct"].as_bool().unwrap();
        rep["checks"] = checks;
        rep["pr_ok"] = json!(pr_ok);
        let key = rep["key"].as_str().unwrap().to_string();
        if !pr_ok { failed.push(key.clone()); }
        let start = rep.as_object_mut().unwrap().remove("_start_us").unwrap().as_i64().unwrap();
        rep.as_object_mut().unwrap().remove("_stages");
        write_json_atomic(&lake.join("_dq").join(&key).join("dq.json"), rep)?;
        let file = rep["file"].as_str().unwrap().to_string();
        st["loaded"][file] = json!({"sha256": rep["sha256"], "key": key, "rows_ok": rep["rows_ok"], "pr_ok": pr_ok,
                                     "loaded_at": chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()});
        let end = fmt_us(start + 3_600_000_000);
        if end.as_str() > st["watermark"].as_str().unwrap_or("") { st["watermark"] = json!(end); }
        write_json_atomic(&lake.join("_state.json"), st)?;
    }
    Ok(failed)
}

pub fn fsync_tree(root: &Path, since: std::time::SystemTime) -> std::io::Result<()> {
    for e in std::fs::read_dir(root)? {
        let e = e?;
        let p = e.path();
        let md = e.metadata()?;
        if md.is_dir() { fsync_tree(&p, since)?; } else if md.modified()? >= since { File::open(&p)?.sync_all()?; }
    }
    File::open(root)?.sync_all()
}

pub fn run(raw: &Path, lake: &Path, workers: usize, force: bool) -> std::io::Result<J> {
    let t0 = std::time::Instant::now();
    let since = std::time::SystemTime::now() - std::time::Duration::from_secs(1);
    std::fs::create_dir_all(lake)?;
    let mut st: J = std::fs::read(lake.join("_state.json")).ok().and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_else(|| json!({"watermark": "", "loaded": {}, "pr_schema_baseline": []}));
    let mut files: Vec<PathBuf> = std::fs::read_dir(raw)?.filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.to_str().map(|s| s.ends_with(".json.gz")).unwrap_or(false)).collect();
    files.sort();
    let (mut todo, mut skipped) = (Vec::new(), 0usize);
    for f in &files {
        let (d, h) = parse_name(f).ok_or_else(|| std::io::Error::other(format!("bad input name {f:?}")))?;
        let name = f.file_name().unwrap().to_str().unwrap();
        if let Some(ent) = st["loaded"].get(name) {
            if !force && ent["sha256"].as_str() == Some(file_sha(f)?.as_str()) { skipped += 1; continue; }
        }
        todo.push((f.clone(), hour_start_us(&d, h)));
    }
    todo.sort_by_key(|x| x.1);
    let results: Mutex<Vec<Option<std::io::Result<J>>>> = Mutex::new((0..todo.len()).map(|_| None).collect());
    let next = AtomicUsize::new(0);
    std::thread::scope(|s| {
        for _ in 0..workers.max(1).min(todo.len().max(1)) {
            s.spawn(|| loop {
                let i = next.fetch_add(1, Ordering::SeqCst);
                if i >= todo.len() { break; }
                let r = process_hour(&todo[i].0, lake);
                results.lock().unwrap()[i] = Some(r);
            });
        }
    });
    let mut reps = Vec::new();
    for r in results.into_inner().unwrap() { reps.push(r.unwrap()?); }
    let mut stg = [0f64; 4];
    for r in &reps { if let Some(a) = r["_stages"].as_array() { for (i, v) in a.iter().enumerate() { stg[i] += v.as_f64().unwrap_or(0.0); } } }
    let t1 = t0.elapsed().as_secs_f64();
    let rows_ok: u64 = reps.iter().map(|r| r["rows_ok"].as_u64().unwrap()).sum();
    let quarantined: u64 = reps.iter().map(|r| r["quarantined"].as_object().unwrap().values().map(|v| v.as_u64().unwrap()).sum::<u64>()).sum();
    let failed = if reps.is_empty() { vec![] } else { commit(&mut reps, &mut st, lake)? };
    let gold = if reps.is_empty() { json!({}) } else { crate::gold::build(lake, workers)? };
    fsync_tree(lake, since)?;
    let mut out = Map::new();
    out.insert("stage".into(), json!("etl")); out.insert("ok".into(), json!(true)); out.insert("lang".into(), json!("rust"));
    out.insert("workers".into(), json!(workers)); out.insert("files_seen".into(), json!(todo.len() + skipped));
    out.insert("files_loaded".into(), json!(todo.len())); out.insert("files_skipped".into(), json!(skipped));
    out.insert("rows_ok".into(), json!(rows_ok)); out.insert("quarantined".into(), json!(quarantined));
    out.insert("dq_failed_hours".into(), json!(failed)); out.insert("gold".into(), gold);
    out.insert("hours_s".into(), json!(t1)); out.insert("total_s".into(), json!(t0.elapsed().as_secs_f64()));
    let gold_s = t0.elapsed().as_secs_f64() - t1;
    let r6 = |v: f64| (v * 1e6).round() / 1e6;
    out.insert("json_parser".into(), json!(stage::parser_name()));
    out.insert("stage_times".into(), json!({"read_gunzip_s": r6(stg[0]), "parse_s": r6(stg[1]), "transform_validate_s": r6(stg[2]), "write_parquet_s": r6(stg[3]),
        "gold_s": r6(gold_s), "hours_wall_s": r6(t1),
        "note": "read/parse/transform/write are sums over hour workers (overlap in wall time); gold_s includes commit, gold and fsync"}));
    Ok(J::Object(out))
}

//! Gold tables rebuilt from ALL silver partitions (dedupe by id across hours: earliest partition wins, then file order).
use crate::pq::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::array::Array;
use serde_json::{json, Value as J};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn partitions(dir: &Path) -> Vec<(String, PathBuf)> {
    let mut out = Vec::new();
    if let Ok(dts) = std::fs::read_dir(dir) {
        for d in dts.flatten() {
            if let Ok(hs) = std::fs::read_dir(d.path()) {
                for h in hs.flatten() {
                    let f = h.path().join("part.parquet");
                    if f.exists() {
                        out.push((format!("{}/{}", d.file_name().to_string_lossy(), h.file_name().to_string_lossy()), f));
                    }
                }
            }
        }
    }
    out.sort();
    out
}

/// read files in parallel (bounded by workers), return batches in partition order
fn read_parallel(files: &[PathBuf], workers: usize) -> std::io::Result<Vec<Vec<arrow::record_batch::RecordBatch>>> {
    let res: std::sync::Mutex<Vec<Option<std::io::Result<Vec<_>>>>> = std::sync::Mutex::new((0..files.len()).map(|_| None).collect());
    let next = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|s| {
        for _ in 0..workers.max(1) {
            s.spawn(|| loop {
                let i = next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if i >= files.len() { break; }
                let r = read_all(&files[i]);
                res.lock().unwrap()[i] = Some(r);
            });
        }
    });
    res.into_inner().unwrap().into_iter().map(|r| r.unwrap()).collect()
}

pub fn build(lake: &Path, workers: usize) -> std::io::Result<J> {
    let ev_parts = partitions(&lake.join("silver/events"));
    let files: Vec<PathBuf> = ev_parts.iter().map(|p| p.1.clone()).collect();
    let batches = read_parallel(&files, workers)?;
    let mut seen: HashSet<i64> = HashSet::with_capacity(2_000_000);
    let mut repo: HashMap<Option<String>, [i64; 7]> = HashMap::with_capacity(600_000);
    let mut minute: BTreeMap<i64, i64> = BTreeMap::new();
    let (mut events_in, mut dedup) = (0u64, 0u64);
    for bs in &batches {
        for b in bs {
            let id = col_i64(b, "id"); let ty = col_str(b, "type"); let rn = col_str(b, "repo_name"); let ts = col_ts(b, "created_at");
            for i in 0..b.num_rows() {
                events_in += 1;
                if !seen.insert(id.value(i)) { continue; }
                dedup += 1;
                let k = if rn.is_null(i) { None } else { Some(rn.value(i).to_string()) };
                let e = repo.entry(k).or_insert([0; 7]);
                match ty.value(i) {
                    "PushEvent" => e[0] += 1, "PullRequestEvent" => e[1] += 1, "IssuesEvent" => e[2] += 1,
                    "IssueCommentEvent" => e[3] += 1, "WatchEvent" => e[4] += 1, "ForkEvent" => e[5] += 1, _ => {}
                }
                e[6] += 1;
                let t = ts.value(i);
                *minute.entry(t - t.rem_euclid(60_000_000)).or_default() += 1;
            }
        }
    }
    drop(batches);
    std::fs::create_dir_all(lake.join("gold"))?;
    // repo_activity
    let mut keys: Vec<&Option<String>> = repo.keys().collect();
    keys.sort();
    let s = Arc::new(Schema::new(["repo_name", "push", "pr", "issues", "comment", "watch", "fork", "total"].iter().enumerate()
        .map(|(i, n)| Field::new(*n, if i == 0 { DataType::Utf8 } else { DataType::Int64 }, true)).collect::<Vec<_>>()));
    let mut w = Sink::new(&lake.join("gold/repo_activity.parquet"), s)?;
    for k in &keys {
        let v = repo[*k];
        w.str(0, k.as_deref());
        for j in 0..7 { w.i64(j + 1, Some(v[j])); }
        w.end_row()?;
    }
    w.close()?;
    // minute_rates
    let s = Arc::new(Schema::new(vec![Field::new("minute", ts_type(), true), Field::new("events", DataType::Int64, true)]));
    let mut w = Sink::new(&lake.join("gold/minute_rates.parquet"), s)?;
    for (m, c) in &minute { w.ts(0, Some(*m)); w.i64(1, Some(*c)); w.end_row()?; }
    w.close()?;
    // pr_features from PR partitions whose hour passed the PR feature check
    let mut pr_files = Vec::new();
    for (key, f) in partitions(&lake.join("silver/pull_requests")) {
        let dq: J = serde_json::from_slice(&std::fs::read(lake.join("_dq").join(&key).join("dq.json"))?)?;
        if dq["pr_ok"].as_bool() == Some(true) { pr_files.push(f); }
    }
    let ints = ["additions", "deletions", "changed_files", "commits", "comments", "review_comments"];
    struct Row { id: i64, repo: Option<String>, merged: bool, ints: [i64; 6], hours: f64, hour: i32, member: bool, draft: bool }
    let mut rows: Vec<Row> = Vec::new();
    let mut pseen: HashSet<i64> = HashSet::new();
    for bs in read_parallel(&pr_files, workers)? {
        for b in &bs {
            let id = col_i64(b, "id"); let act = col_str(b, "action"); let mg = col_bool(b, "merged"); let rn = col_str(b, "repo_name");
            let pc = col_ts(b, "pr_created_at"); let pcl = col_ts(b, "pr_closed_at"); let ca = col_ts(b, "created_at");
            let dr = col_bool(b, "draft"); let aa = col_str(b, "author_association");
            let iv: Vec<_> = ints.iter().map(|c| col_i64(b, c)).collect();
            for i in 0..b.num_rows() {
                if act.is_null(i) || act.value(i) != "closed" || mg.is_null(i) || pc.is_null(i) || pcl.is_null(i) || iv.iter().any(|a| a.is_null(i)) { continue; }
                if !pseen.insert(id.value(i)) { continue; }
                let mut x = [0i64; 6];
                for j in 0..6 { x[j] = iv[j].value(i); }
                let hour = chrono::DateTime::from_timestamp_micros(ca.value(i)).map(|d| chrono::Timelike::hour(&d) as i32).unwrap();
                rows.push(Row { id: id.value(i), repo: if rn.is_null(i) { None } else { Some(rn.value(i).to_string()) }, merged: mg.value(i), ints: x,
                    hours: (pcl.value(i) - pc.value(i)) as f64 / 3.6e9, hour,
                    member: !aa.is_null(i) && matches!(aa.value(i), "OWNER" | "MEMBER" | "COLLABORATOR"), draft: !dr.is_null(i) && dr.value(i) });
            }
        }
    }
    rows.sort_by_key(|r| r.id);
    use DataType::*;
    let cols: Vec<(&str, DataType)> = vec![("id", Int64), ("repo_name", Utf8), ("merged", Boolean), ("additions", Int64), ("deletions", Int64),
        ("changed_files", Int64), ("commits", Int64), ("comments", Int64), ("review_comments", Int64), ("hours_open", Float64), ("hour", Int32),
        ("repo_events", Int64), ("is_member", Boolean), ("draft", Boolean)];
    let s = Arc::new(Schema::new(cols.iter().map(|(n, t)| Field::new(*n, t.clone(), true)).collect::<Vec<_>>()));
    let mut w = Sink::new(&lake.join("gold/pr_features.parquet"), s)?;
    for r in &rows {
        w.i64(0, Some(r.id)); w.str(1, r.repo.as_deref()); w.bool(2, Some(r.merged));
        for j in 0..6 { w.i64(3 + j, Some(r.ints[j])); }
        w.f64(9, Some(r.hours)); w.i32(10, Some(r.hour));
        w.i64(11, Some(repo.get(&r.repo).map(|v| v[6]).unwrap_or(0))); w.bool(12, Some(r.member)); w.bool(13, Some(r.draft));
        w.end_row()?;
    }
    w.close()?;
    Ok(json!({"events_in": events_in, "events_deduped": dedup, "repos": repo.len(), "pr_features": rows.len()}))
}

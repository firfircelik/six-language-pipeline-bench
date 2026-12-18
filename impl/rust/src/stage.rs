//! Stage attribution + parser switch (2026-12-17).
//! Clock is read only at chunk (~1 MiB decompressed) boundaries and at Parquet row-group flushes.
use std::cell::Cell;
use std::io::Read;
use std::time::Instant;

#[derive(Default, Clone, Copy, Debug)]
pub struct Stages { pub read: f64, pub parse: f64, pub trans: f64, pub write: f64 }

thread_local! {
    static WRITE_S: Cell<f64> = const { Cell::new(0.0) };
}
pub fn write_add(s: f64) { WRITE_S.with(|c| c.set(c.get() + s)); }
pub fn write_get() -> f64 { WRITE_S.with(|c| c.get()) }
pub fn write_reset() { WRITE_S.with(|c| c.set(0.0)); }

pub struct Lap(Instant);
impl Lap {
    pub fn new() -> Lap { Lap(Instant::now()) }
    pub fn lap(&mut self) -> f64 { let n = Instant::now(); let d = n.duration_since(self.0).as_secs_f64(); self.0 = n; d }
}

/// Yields chunks of complete lines (trailing newlines removed, as the original read_until loop did) of ~1 MiB.
pub struct Chunks<R: Read> { r: R, buf: Vec<u8>, pub eof: bool }
impl<R: Read> Chunks<R> {
    pub fn new(r: R) -> Self { Chunks { r, buf: Vec::new(), eof: false } }
    pub fn next_chunk(&mut self) -> std::io::Result<Vec<Vec<u8>>> {
        let mut data = std::mem::take(&mut self.buf);
        let mut tmp = vec![0u8; 1 << 20];
        let mut size = 0;
        while size < 1 << 20 {
            let n = self.r.read(&mut tmp)?;
            if n == 0 { self.eof = true; break; }
            data.extend_from_slice(&tmp[..n]);
            size += n;
        }
        let mut body: Vec<u8>;
        if self.eof {
            body = data;
            while body.last() == Some(&b'\n') { body.pop(); }
            if body.is_empty() { return Ok(vec![]); }
        } else {
            match data.iter().rposition(|&c| c == b'\n') {
                None => { self.buf = data; return Ok(vec![]); }
                Some(cut) => {
                    self.buf = data[cut + 1..].to_vec();
                    body = data[..cut].to_vec();
                    while body.last() == Some(&b'\n') { body.pop(); }
                }
            }
        }
        Ok(body.split(|&c| c == b'\n').map(|l| { let mut v = l.to_vec(); while v.last() == Some(&b'\n') { v.pop(); } v }).collect())
    }
}

pub fn parser_name() -> &'static str {
    match std::env::var("BENCH_JSON_PARSER").as_deref() {
        Ok("serde_json") => "serde_json",
        _ => "sonic-rs",
    }
}
pub fn use_serde() -> bool { parser_name() == "serde_json" }

/// Minimal view over a JSON value, implemented for sonic_rs::Value and serde_json::Value.
pub trait JV {
    fn j_null(&self) -> bool;
    fn j_bool(&self) -> Option<bool>;
    fn j_str(&self) -> Option<&str>;
    fn j_is_number(&self) -> bool;
    fn j_f64(&self) -> Option<f64>;
    fn j_arr_len(&self) -> Option<usize>;
    fn j_obj_len(&self) -> Option<usize>;
    fn j_is_bool(&self) -> bool;
    fn j_is_i64(&self) -> bool;
    fn j_i64(&self) -> Option<i64>;
    fn j_get(&self, k: &str) -> Option<&Self>;
    fn j_is_object(&self) -> bool { self.j_obj_len().is_some() }
    fn j_keys(&self) -> Vec<String>;
    fn j_is_u64(&self) -> bool;
    fn j_is_f64(&self) -> bool;
    fn j_num_str(&self) -> Option<String>;
}

use sonic_rs::{JsonContainerTrait, JsonValueTrait};
impl JV for sonic_rs::Value {
    fn j_null(&self) -> bool { self.is_null() }
    fn j_bool(&self) -> Option<bool> { self.as_bool() }
    fn j_str(&self) -> Option<&str> { self.as_str() }
    fn j_is_number(&self) -> bool { self.is_number() }
    fn j_f64(&self) -> Option<f64> { self.as_f64() }
    fn j_arr_len(&self) -> Option<usize> { self.as_array().map(|a| a.len()) }
    fn j_obj_len(&self) -> Option<usize> { self.as_object().map(|o| o.len()) }
    fn j_is_bool(&self) -> bool { self.is_boolean() }
    fn j_is_i64(&self) -> bool { self.is_i64() }
    fn j_i64(&self) -> Option<i64> { self.as_i64() }
    fn j_get(&self, k: &str) -> Option<&Self> { self.get(k) }
    fn j_keys(&self) -> Vec<String> { self.as_object().map(|o| o.iter().map(|(k, _)| k.to_string()).collect()).unwrap_or_default() }
    fn j_is_u64(&self) -> bool { self.is_u64() }
    fn j_is_f64(&self) -> bool { self.is_f64() }
    fn j_num_str(&self) -> Option<String> { self.as_raw_number().map(|n| n.as_str().to_string()).or_else(|| sonic_rs::to_string(self).ok()) }
}
impl JV for serde_json::Value {
    fn j_null(&self) -> bool { self.is_null() }
    fn j_bool(&self) -> Option<bool> { self.as_bool() }
    fn j_str(&self) -> Option<&str> { self.as_str() }
    fn j_is_number(&self) -> bool { self.is_number() }
    fn j_f64(&self) -> Option<f64> { self.as_f64() }
    fn j_arr_len(&self) -> Option<usize> { self.as_array().map(|a| a.len()) }
    fn j_obj_len(&self) -> Option<usize> { self.as_object().map(|o| o.len()) }
    fn j_is_bool(&self) -> bool { self.is_boolean() }
    fn j_is_i64(&self) -> bool { self.is_i64() }
    fn j_i64(&self) -> Option<i64> { self.as_i64() }
    fn j_get(&self, k: &str) -> Option<&Self> { self.get(k) }
    fn j_keys(&self) -> Vec<String> { self.as_object().map(|o| o.keys().cloned().collect()).unwrap_or_default() }
    fn j_is_u64(&self) -> bool { self.is_u64() }
    fn j_is_f64(&self) -> bool { self.is_f64() }
    fn j_num_str(&self) -> Option<String> { self.as_number().map(|n| n.to_string()) }
}

/// Owned envelope produced by either parser. Payload and pull_request are kept as raw JSON text.
pub struct Ev2<V> {
    pub id: Option<V>,
    pub typ: Option<V>,
    pub created_at: Option<V>,
    pub actor: Option<V>,
    pub repo: Option<V>,
    pub org: Option<V>,
    pub public: Option<V>,
    pub payload: Option<String>,
    pub keys: Vec<String>,
}
pub struct Payload2 {
    pub action: Option<String>,
    pub number: Option<i64>,
    pub number_is_int: bool,
    pub pull_request: Option<String>,
}

//! Rust implementation of the benchmark CONTRACT (etl, ds, version). Iceberg is the separate 'rsdata-iceberg' binary.
mod ds;
mod etl;
mod gold;
mod pq;
mod stage;

// tuned profile uses mimalloc (default build). The "default" profile build (--features system-alloc, binary target/sysalloc/release/rsdata)
// uses the Rust/system allocator with no allocator override.
#[cfg(not(feature = "system-alloc"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::path::PathBuf;

fn flag(args: &[String], name: &str) -> Option<String> {
    args.iter().position(|a| a == name).and_then(|i| args.get(i + 1).cloned())
}
fn need(args: &[String], name: &str) -> String {
    flag(args, name).unwrap_or_else(|| { eprintln!("missing {name}"); std::process::exit(2) })
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let cmd = args.get(1).map(|s| s.as_str()).unwrap_or("");
    let workers: usize = flag(&args, "--workers").and_then(|w| w.parse().ok()).unwrap_or(1);
    let res: Result<serde_json::Value, String> = match cmd {
        "version" => {
            let libs: serde_json::Map<String, serde_json::Value> = env!("LIB_VERSIONS").split(',').filter_map(|kv| kv.split_once('=')).map(|(k, v)| (k.to_string(), v.into())).collect();
            Ok(serde_json::json!({"lang": "rust", "runtime": env!("RUSTC_VERSION"), "libs": libs}))
        }
        "etl" => etl::run(&PathBuf::from(need(&args, "--raw")), &PathBuf::from(need(&args, "--lake")), workers, args.iter().any(|a| a == "--force")).map_err(|e| e.to_string()),
        "ds" => ds::run(&PathBuf::from(need(&args, "--lake")), &PathBuf::from(need(&args, "--out")), &PathBuf::from(need(&args, "--init")), workers),
        _ => { eprintln!("usage: rsdata version | etl --raw D --lake D [--workers N] [--force] | ds --lake D --out D --init F [--workers N]"); std::process::exit(2) }
    };
    match res {
        Ok(v) => println!("{}", serde_json::to_string(&v).unwrap()),
        Err(e) => { eprintln!("error: {e}"); std::process::exit(1) }
    }
}

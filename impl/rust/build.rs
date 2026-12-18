use std::process::Command;
fn main() {
    let v = Command::new(std::env::var("RUSTC").unwrap_or("rustc".into())).arg("-V").output().map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string()).unwrap_or_default();
    println!("cargo:rustc-env=RUSTC_VERSION={v}");
    // library versions from the lockfile, so 'version' never lies. The workspace lock holds two arrow/parquet
    // versions (60.x for this binary, 58.x for the iceberg binary), so a version named in rsdata's own
    // dependency list wins; otherwise all locked versions are listed.
    let lock = std::fs::read_to_string("Cargo.lock").unwrap_or_default();
    let blocks: Vec<&str> = lock.split("[[package]]").collect();
    let field = |b: &str, k: &str| b.lines().find_map(|l| l.strip_prefix(&format!("{k} = \"")).map(|r| r.trim_end_matches('"').to_string()));
    let own = blocks.iter().find(|b| field(b, "name").as_deref() == Some("rsdata")).copied().unwrap_or("");
    let mut out = Vec::new();
    for name in ["arrow", "parquet", "sonic-rs", "flate2", "zlib-rs", "faer", "mimalloc", "chrono"] {
        let mut vers: Vec<String> = blocks.iter().filter(|b| field(b, "name").as_deref() == Some(name)).filter_map(|b| field(b, "version")).collect();
        vers.dedup();
        let pinned = own.lines().find_map(|l| l.trim().trim_matches(|c| c == '"' || c == ',').strip_prefix(&format!("{name} ")).map(|s| s.to_string()));
        let vs = pinned.unwrap_or_else(|| vers.join("|"));
        if !vs.is_empty() { out.push(format!("{name}={vs}")); }
    }
    println!("cargo:rustc-env=LIB_VERSIONS={}", out.join(","));
    println!("cargo:rerun-if-changed=Cargo.lock");
}

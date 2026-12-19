use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::Command;

pub fn framework_path() -> PathBuf {
    let host = Command::new("rustc")
        .args(["--print", "host-tuple"])
        .output()
        .unwrap();
    let metadata = Command::new(env!("CARGO"))
        .args([
            "metadata",
            "--offline",
            "--locked",
            "--format-version",
            "1",
            "--filter-platform",
        ])
        .arg(std::str::from_utf8(&host.stdout).unwrap().trim())
        .output()
        .unwrap();
    assert!(
        metadata.status.success(),
        "{}",
        String::from_utf8_lossy(&metadata.stderr)
    );
    let graph: Value = serde_json::from_slice(&metadata.stdout).unwrap();
    let package = graph["packages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|package| package["name"] == "sandbox-framework")
        .expect("framework dependency missing");
    Path::new(package["manifest_path"].as_str().unwrap())
        .parent()
        .unwrap()
        .to_owned()
}

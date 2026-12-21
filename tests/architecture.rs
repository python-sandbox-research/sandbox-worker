use crate::support::framework_path::framework_path;
use std::fs;
use std::path::Path;
use std::process::Command;

#[test]
fn application_compiles_without_database_or_broker_dependencies() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let temp = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("worker-application-{}", std::process::id()));
    fs::create_dir_all(&temp).unwrap();
    fs::write(
        temp.join("lib.rs"),
        format!(
            "pub mod executions {{ #[path = {:?}] pub mod domain; #[path = {:?}] pub mod application; }} #[path = {:?}] pub mod error;",
            root.join("src/executions/domain/mod.rs"),
            root.join("src/executions/application/mod.rs"),
            root.join("src/error.rs"),
        ),
    )
    .unwrap();
    fs::write(
        temp.join("Cargo.toml"),
        format!(
            r#"
[workspace]
[package]
name = "worker_application_check"
version = "0.0.0"
edition = "2024"
[lib]
path = "lib.rs"
[dependencies]
sandbox-framework = {{ path = {:?} }}
uuid = "1"
"#,
            framework_path(),
        ),
    )
    .unwrap();
    let output = Command::new(env!("CARGO"))
        .current_dir(&temp)
        .args(["check", "--offline", "--target-dir", "target"])
        .output()
        .unwrap();
    fs::remove_dir_all(temp).unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

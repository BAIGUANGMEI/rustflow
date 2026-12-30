use std::process::Command;

use tempfile::TempDir;

#[test]
fn cli_init_migrate_and_status_smoke() {
    let bin = env!("CARGO_BIN_EXE_rustflow");
    let temp = TempDir::new().expect("temp dir");
    let db_path = temp.path().join("smoke.db");
    let cfg_path = temp.path().join("rustflow.toml");

    // Verify version command.
    let ver = Command::new(bin)
        .arg("version")
        .output()
        .expect("run rustflow version");
    assert!(
        ver.status.success(),
        "version stderr: {}",
        String::from_utf8_lossy(&ver.stderr)
    );
    let ver_stdout = String::from_utf8_lossy(&ver.stdout);
    assert!(ver_stdout.contains("rustflow"));
    assert!(ver_stdout.contains("sqlite"));
    assert!(ver_stdout.contains("postgres"));

    // Write config pointing to the isolated temporary SQLite database.
    let escaped_db = db_path.to_string_lossy().replace('\\', "/");
    let toml = format!(
        r#"
[storage]
backend = "sqlite"
path = "{escaped_db}"
max_read_connections = 2
busy_timeout_ms = 5000

[observability]
log_level = "error"
log_format = "json"
"#
    );
    std::fs::write(&cfg_path, toml).expect("write temp config");

    // Run `db migrate`.
    let migrate = Command::new(bin)
        .args(["db", "migrate", "--config"])
        .arg(&cfg_path)
        .output()
        .expect("run db migrate");
    assert!(
        migrate.status.success(),
        "migrate failed: stdout={}, stderr={}",
        String::from_utf8_lossy(&migrate.stdout),
        String::from_utf8_lossy(&migrate.stderr)
    );
    assert!(String::from_utf8_lossy(&migrate.stdout).contains("backend=sqlite"));
    assert!(db_path.exists(), "sqlite db file should be created");

    // Run `db status`.
    let status = Command::new(bin)
        .args(["db", "status", "--config"])
        .arg(&cfg_path)
        .output()
        .expect("run db status");
    assert!(
        status.status.success(),
        "status failed: stdout={}, stderr={}",
        String::from_utf8_lossy(&status.stdout),
        String::from_utf8_lossy(&status.stderr)
    );
    assert!(String::from_utf8_lossy(&status.stdout).contains("database reachable"));
}

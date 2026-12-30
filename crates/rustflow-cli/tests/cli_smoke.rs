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

#[test]
fn cli_management_commands_with_api_key_auth() {
    use std::net::TcpListener;
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let bin = env!("CARGO_BIN_EXE_rustflow");
    let temp = TempDir::new().expect("temp dir");
    let db_path = temp.path().join("cli_mgmt.db");
    let cfg_path = temp.path().join("rustflow.toml");
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind free port");
    let port = listener.local_addr().expect("addr").port();
    drop(listener);
    let api_url = format!("http://127.0.0.1:{port}");
    let api_key = "cli-smoke-token";

    let escaped_db = db_path.to_string_lossy().replace('\\', "/");
    std::fs::write(
        &cfg_path,
        format!(
            r#"
[server]
host = "127.0.0.1"
port = {port}
api_keys = ["{api_key}"]
secret_key = "cli-smoke-master-secret"

[storage]
backend = "sqlite"
path = "{escaped_db}"
max_read_connections = 2
busy_timeout_ms = 5000

[observability]
log_level = "error"
log_format = "json"
"#
        ),
    )
    .expect("write cfg");

    let mut srv = Command::new(bin)
        .args(["server", "start", "--config"])
        .arg(&cfg_path)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn server");

    let run_cli = |args: &[&str]| -> serde_json::Value {
        let mut cmd = Command::new(bin);
        cmd.args(args)
            .env("RUSTFLOW_API_URL", &api_url)
            .env("RUSTFLOW_API_KEY", api_key)
            .env("NO_PROXY", "127.0.0.1,localhost");
        let out = cmd.output().expect("run cli command");
        assert!(
            out.status.success(),
            "cli {args:?} failed: stdout={}, stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout)
            .unwrap_or_else(|e| panic!("invalid json from {args:?}: {e}"))
    };

    // Wait until server accepts authenticated requests.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let probe = Command::new(bin)
            .args(["flow", "list"])
            .env("RUSTFLOW_API_URL", &api_url)
            .env("RUSTFLOW_API_KEY", api_key)
            .output()
            .expect("probe");
        if probe.status.success() {
            break;
        }
        assert!(Instant::now() < deadline, "server did not start in time");
        std::thread::sleep(Duration::from_millis(100));
    }

    // Without API key, management CLI must fail with 401.
    let unauth = Command::new(bin)
        .args(["flow", "list", "--api-url", &api_url])
        .output()
        .expect("unauth probe");
    assert!(!unauth.status.success());

    // Work pool create / pause / resume / list.
    let created_pool = run_cli(&["work-pool", "create", "cli-pool", "--type", "process"]);
    assert_eq!(created_pool["work_pool"]["name"], "cli-pool");
    let paused_pool = run_cli(&["work-pool", "pause", "cli-pool"]);
    assert_eq!(paused_pool["work_pool"]["paused"], true);
    let resumed_pool = run_cli(&["work-pool", "resume", "cli-pool"]);
    assert_eq!(resumed_pool["work_pool"]["paused"], false);
    let pools = run_cli(&["work-pool", "list"]);
    assert_eq!(pools["work_pools"].as_array().unwrap().len(), 1);

    // Work queue create / list / pause / resume / delete (accepting pool name).
    let created_q = run_cli(&[
        "work-queue",
        "create",
        "--pool",
        "cli-pool",
        "--name",
        "priority-q",
        "--priority",
        "2",
        "--concurrency-limit",
        "4",
    ]);
    let q_id = created_q["work_queue"]["id"].as_str().unwrap().to_string();
    assert_eq!(created_q["work_queue"]["priority"], 2);
    assert_eq!(created_q["work_queue"]["concurrency_limit"], 4);
    let listed_q = run_cli(&["work-queue", "list", "--pool", "cli-pool"]);
    assert_eq!(listed_q["work_queues"].as_array().unwrap().len(), 1);
    let paused_q = run_cli(&["work-queue", "pause", &q_id]);
    assert_eq!(paused_q["work_queue"]["paused"], true);
    let resumed_q = run_cli(&["work-queue", "resume", &q_id]);
    assert_eq!(resumed_q["work_queue"]["paused"], false);
    let deleted_q = run_cli(&["work-queue", "delete", &q_id]);
    assert_eq!(deleted_q["deleted"], true);

    // Concurrency set (with rate-limit decay) / list.
    let set_lim = run_cli(&[
        "concurrency",
        "set",
        "cli-gpu",
        "--max-slots",
        "5",
        "--decay",
        "1.5",
    ]);
    assert_eq!(set_lim["limit"]["max_slots"], 5);
    assert_eq!(set_lim["limit"]["slot_decay_per_second"], 1.5);
    let lims = run_cli(&["concurrency", "list"]);
    assert_eq!(lims["limits"].as_array().unwrap().len(), 1);

    // Variable set (secret) / list (masked) / get (decrypted) / delete.
    let set_var = run_cli(&[
        "variable",
        "set",
        "cli_secret",
        "top-secret-42",
        "--secret",
        "--description",
        "smoke secret",
    ]);
    assert_eq!(set_var["variable"]["value"], "********");
    let listed_vars = run_cli(&["variable", "list"]);
    assert_eq!(listed_vars["variables"][0]["value"], "********");
    let got_var = run_cli(&["variable", "get", "cli_secret"]);
    assert_eq!(got_var["variable"]["value"], "top-secret-42");
    let del_var = run_cli(&["variable", "delete", "cli_secret"]);
    assert_eq!(del_var["deleted"], true);

    // Deployment delete route wiring & auth check.
    let del_dep = run_cli(&[
        "deployment",
        "delete",
        "01950000-0000-7000-8000-000000000001",
    ]);
    assert_eq!(del_dep["deleted"], false);

    // M7 CLI subcommands: artifact, block, automation, auth, audit, profile.
    let created_art = run_cli(&[
        "artifact",
        "create",
        "--kind",
        "markdown",
        "--key",
        "cli-md",
        "--data",
        r#"{"markdown":"hello"}"#,
    ]);
    let art_id = created_art["artifact"]["id"].as_str().unwrap().to_string();
    let arts = run_cli(&["artifact", "list", "--kind", "markdown"]);
    assert_eq!(arts["artifacts"].as_array().unwrap().len(), 1);
    let del_art = run_cli(&["artifact", "delete", &art_id]);
    assert_eq!(del_art["deleted"], true);

    let btypes = run_cli(&["block", "types"]);
    assert!(!btypes["block_types"].as_array().unwrap().is_empty());
    let set_blk = run_cli(&[
        "block",
        "set",
        "secret-credential",
        "cli-tok",
        "--data",
        r#"{"value":"tok-xyz"}"#,
    ]);
    assert_eq!(set_blk["block"]["data"]["value"], "********");
    let got_blk = run_cli(&["block", "get", "secret-credential", "cli-tok"]);
    assert_eq!(got_blk["block"]["data"]["value"], "tok-xyz");
    let del_blk = run_cli(&["block", "delete", "secret-credential", "cli-tok"]);
    assert_eq!(del_blk["deleted"], true);

    let who = run_cli(&["auth", "whoami"]);
    assert_eq!(who["principal"]["role"], "admin");
    let dyn_key = run_cli(&[
        "auth",
        "key",
        "create",
        "temp-ci",
        "--role",
        "viewer",
        "--workspace",
        "default",
    ]);
    let dyn_id = dyn_key["record"]["id"].as_str().unwrap().to_string();
    let keys_list = run_cli(&["auth", "key", "list"]);
    assert_eq!(keys_list["api_keys"].as_array().unwrap().len(), 1);
    let rev = run_cli(&["auth", "key", "revoke", &dyn_id]);
    assert_eq!(rev["revoked"], true);

    let audits = run_cli(&["audit", "list", "--limit", "10"]);
    assert!(!audits["audit_logs"].as_array().unwrap().is_empty());

    let autos = run_cli(&["automation", "list"]);
    assert!(autos["automations"].is_array());

    // Profile set / use / list / delete in isolated temp file.
    let profile_path = temp.path().join("profiles.json");
    let run_profile = |args: &[&str]| -> serde_json::Value {
        let out = Command::new(bin)
            .args(args)
            .env("RUSTFLOW_PROFILES_PATH", &profile_path)
            .output()
            .expect("profile cli");
        assert!(
            out.status.success(),
            "profile cli {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).expect("profile json")
    };
    run_profile(&[
        "profile",
        "set",
        "staging",
        "--api-url",
        &api_url,
        "--api-key",
        api_key,
    ]);
    run_profile(&["profile", "use", "staging"]);
    let plist = run_profile(&["profile", "list"]);
    assert_eq!(plist["active"], "staging");
    let pdel = run_profile(&["profile", "delete", "staging"]);
    assert_eq!(pdel["deleted"], true);

    let _ = srv.kill();
    let _ = srv.wait();
}

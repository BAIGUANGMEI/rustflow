"""Smoke-test the embedded console against a fresh, loopback-only Rustflow CLI.

Set RUSTFLOW_CLI_BIN to a locally built CLI. Requires pytest and Playwright
with Chromium installed. Use --channel msedge to test an installed Edge.
"""

import argparse
import json
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
import time
from uuid import uuid4

from playwright.sync_api import expect, sync_playwright

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "crates/rustflow-sdk-python/tests"))
from rustflow_test_support import recovery_server  # noqa: E402


def seed(root):
    """Insert deterministic history only in the database just created by recovery_server."""
    now = time.time_ns() // 1000 - 10_000_000
    flow, pool, deployment = (str(uuid4()) for _ in range(3))
    failed = str(uuid4())
    db = sqlite3.connect(root / "rustflow.db")
    try:
        with db:
            db.execute("INSERT INTO flows(id,namespace,name,created_at,updated_at) VALUES(?,?,?,?,?)",
                       (flow, "demo", "batch", now, now))
            db.execute("INSERT INTO work_pools(id,name,pool_type,created_at,updated_at) VALUES(?,?,?,?,?)",
                       (pool, "batch-workers", "process", now, now))
            db.execute("""INSERT INTO deployments(id,flow_id,work_pool_id,name,created_at,updated_at)
                          VALUES(?,?,?,?,?,?)""", (deployment, flow, pool, "hourly", now, now))
            for i in range(120):
                at = now - (120-i) * 60_000_000
                state = "failed" if i == 0 else "completed"
                db.execute("""INSERT INTO flow_runs
                    (id,flow_id,deployment_id,work_pool_id,name,state_type,state_name,parameters_json,
                     start_time,end_time,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (failed if not i else str(uuid4()), flow, deployment, pool, f"batch-{i:03d}",
                     state, state.title(), json.dumps({"execution_id": f"exec-{i:03d}"}),
                     at, at + 500_000 + (i % 5) * 400_000, at, at))
            at = now - 120 * 60_000_000
            for i in range(8):
                state = "failed" if i == 7 else "completed"
                db.execute("""INSERT INTO task_runs
                    (id,flow_run_id,task_key,name,state_type,state_name,start_time,end_time,created_at,updated_at)
                    VALUES(?,?,?,?,?,?,?,?,?,?)""",
                    (str(uuid4()), failed, "map", f"map-{i}", state, state.title(),
                     at, at + 20_000 * (i+1), at, at))
            db.execute("INSERT INTO execution_checkpoints VALUES (?,?,?,?,?)",
                       ("exec-000", "prepare", 1, "{}", at // 1000))
    finally:
        db.close()


def exercise(browser, url, shots):
    errors = []
    page = browser.new_page(viewport={"width": 1440, "height": 940}, reduced_motion="reduce")
    page.set_default_timeout(7000)
    page.on("pageerror", lambda exc: errors.append(str(exc)))
    page.on("response", lambda response: errors.append(f"{response.status} {response.url}")
            if response.status >= 400 else None)
    page.add_init_script("""localStorage.setItem('rf_theme','light');
        localStorage.setItem('rf_refresh_ms','0');
        localStorage.setItem('rf_lang', innerWidth < 600 ? 'zh' : 'en');""")

    def capture(name):
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), name
        if shots:
            page.screenshot(path=shots / (name + ".png"), animations="disabled")

    page.goto(url + "/#overview")
    expect(page.get_by_text("99.2% success")).to_be_visible()
    failed = page.get_by_role("button", name=re.compile("Failed.*1"))
    expect(failed).to_be_visible()
    capture("overview")
    page.keyboard.press("Control+k")
    palette = page.get_by_role("dialog", name="Command palette")
    expect(palette.get_by_role("textbox")).to_be_focused()
    page.keyboard.press("Shift+Tab")
    assert palette.evaluate("(p) => p.contains(document.activeElement)")
    page.keyboard.press("Escape")
    expect(palette).to_have_count(0)
    failed.click()
    expect(page.get_by_text("Clear time range")).to_be_visible()
    expect(page.get_by_role("button", name="batch-000", exact=True)).to_be_visible()
    assert "created_before=" in page.url and "state_type=failed" in page.url
    page.get_by_role("searchbox").fill("exec-000")
    page.wait_for_url("**/*q=exec-000*")
    page.reload()
    expect(page.get_by_role("searchbox")).to_have_value("exec-000")
    row = page.get_by_role("button", name="batch-000", exact=True)
    row.focus()
    row.press("Enter")
    drawer = page.get_by_role("dialog")
    expect(drawer.locator("section").get_by_role("button", name="Logs for map-7")).to_be_visible()
    expect(drawer.get_by_role("button", name="Close drawer")).to_be_focused()
    drawer.get_by_role("button", name=re.compile("Checkpoints")).click()
    expect(drawer.get_by_text("prepare", exact=True)).to_be_visible()
    expect(drawer.get_by_role("button", name="Expand parallel tasks", exact=True)).to_be_attached()
    capture("diagnostics")
    resume = drawer.get_by_role("button", name="Resume from checkpoints")
    resume.click()
    confirmation = page.get_by_role("dialog", name="Resume from checkpoints")
    expect(confirmation).to_be_visible()
    page.keyboard.press("Escape")
    expect(confirmation).to_have_count(0)
    expect(resume).to_be_focused()
    # Cancel leaves the original run untouched. Confirming schedules a new attempt.
    resume.click()
    with page.expect_response(re.compile(r"/flow-runs/[^/]+/resume$")) as recovery:
        confirmation.get_by_role("button", name="Resume from checkpoints").click()
    assert recovery.value.status == 201, recovery.value.text()
    result = recovery.value.json()
    assert result["flow_run"]["id"] != result["resumed_from"]
    assert result["flow_run"]["state_type"] == "scheduled"
    expect(drawer.get_by_role("button", name="Open recovery run")).to_be_visible()
    retry = page.request.post(recovery.value.url, data={"execution_id": "exec-000"})
    assert retry.status == 200 and retry.json()["flow_run"]["id"] == result["flow_run"]["id"]
    original = page.request.get(url + "/api/v1/flow-runs/" + result["resumed_from"])
    assert original.json()["flow_run"]["state_type"] == "failed"
    drawer.get_by_role("button", name="Expand groups (1)").click()
    expect(drawer.get_by_role("button", name="Group parallel tasks")).to_be_visible()
    drawer.get_by_role("button", name="Gantt").click()
    drawer.get_by_role("button", name="Longest first").click()
    capture("timeline")
    with page.expect_request(re.compile(r"/logs\?.*task_run_id=")):
        drawer.get_by_role("button", name=re.compile("^map-7")).click()
    page.keyboard.press("Escape")
    expect(drawer).to_have_count(0)
    expect(row).to_be_focused()
    expect(page.get_by_role("searchbox")).to_have_value("exec-000")
    page.goto(url + "/#overview")
    page.get_by_role("link", name=re.compile("Dead letters")).click()
    expect(page.get_by_role("heading", name="Dead letters")).to_be_visible()
    page.goto(url + "/#overview")
    page.get_by_role("button", name=re.compile("batch-workers")).click()
    expect(page.get_by_text("batch-workers", exact=True)).to_be_visible()
    page.set_viewport_size({"width": 390, "height": 844})
    page.goto(url + "/#overview")
    page.reload()
    expect(page.get_by_text("99.2% 成功率")).to_be_visible()
    capture("mobile")
    page.goto(url + "/#runs")
    expect(page.get_by_role("searchbox")).to_be_visible()
    page.get_by_role("searchbox").fill("exec-000")
    expect(page.get_by_role("button", name="batch-000", exact=True)).to_be_visible()
    capture("mobile-runs")
    flow_cells = page.get_by_text("demo/batch", exact=True)
    expect(flow_cells).to_have_count(2)
    expect(flow_cells.first).to_be_in_viewport()
    assert page.locator(".rf-run-list").evaluate("(t) => t.scrollWidth <= t.clientWidth")
    page.get_by_role("button", name="batch-000", exact=True).click()
    expect(drawer.get_by_text("map-7", exact=True).first).to_be_visible()
    capture("mobile-inspector")
    assert not errors, errors
    page.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--channel")
    parser.add_argument("--screenshots", type=Path)
    args = parser.parse_args()
    if args.screenshots:
        args.screenshots.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp, sync_playwright() as playwright:
        root = Path(tmp)
        with recovery_server(root, False) as url:
            seed(root)
            browser = playwright.chromium.launch(channel=args.channel, headless=True)
            try:
                exercise(browser, url, args.screenshots)
            finally:
                browser.close()
    print("Embedded workbench smoke passed with 120 runs and 8 tasks")


if __name__ == "__main__":
    main()

"""Test archive commands against a fresh PostgreSQL 17 database."""
from contextlib import ExitStack
import json
from pathlib import Path
import subprocess
import sys

from isolated_server import Sandbox


def test(binary, stack):
    db = Sandbox(stack)
    db.migrate(binary)
    db.sql("""
      INSERT INTO flows(id, namespace, name, created_at, updated_at)
      VALUES (gen_random_uuid(),'archive','case',now(),now());
      INSERT INTO flow_runs(id,flow_id,name,state_type,state_name,created_at,updated_at,end_time)
      SELECT gen_random_uuid(),id,'old-'||i,'completed','Completed','2023-01-01','2023-01-02','2023-01-02'
      FROM flows CROSS JOIN generate_series(1,300) i;
      INSERT INTO flow_runs(id,flow_id,name,state_type,state_name,created_at,updated_at)
      SELECT gen_random_uuid(),id,'active','running','Running','2023-01-01',now() FROM flows;
      INSERT INTO logs(id,flow_run_id,message,level,logger_name,timestamp)
      SELECT gen_random_uuid(),id,name,'info','test','2023-01-01' FROM flow_runs;
      INSERT INTO logs(id,flow_run_id,message,level,logger_name,timestamp)
      SELECT gen_random_uuid(),id,'boundary','info','test','2024-01-01' FROM flow_runs LIMIT 1;
    """)

    def export(kind, file, *extra, fails=False):
        target = Path(db.folder)/file
        res = subprocess.run([binary, "db", "archive-"+kind, "--before", "2024-01-01T00:00:00Z",
                              "--output", str(target), *extra], cwd=db.folder, env=db.env, timeout=45)
        assert (res.returncode != 0) == fails
        return [json.loads(row) for row in target.read_text(encoding="utf8").splitlines()]

    runs = export("runs", "runs.jsonl")
    assert [r["id"] for r in runs] == db.sql("SELECT id FROM flow_runs WHERE end_time IS NOT NULL ORDER BY id").splitlines()
    preview = export("logs", "logs.jsonl", "--limit", "150")
    assert len(preview) == 150
    assert export("logs", "logs.jsonl", "--prune", fails=True) == preview
    assert db.sql("SELECT count(*) FROM logs WHERE archived") == "0"
    assert export("logs", "batch1.jsonl", "--prune", "--limit", "150") == preview
    tail = export("logs", "batch2.jsonl", "--prune")
    assert len(tail) == 150 and len({row["id"] for row in preview+tail}) == 300
    assert export("logs", "empty.jsonl", "--prune") == []
    assert db.sql("SELECT count(*) FROM logs WHERE archived AND message=''") == "300"
    assert db.sql("SELECT message FROM logs WHERE NOT archived ORDER BY message").splitlines() == ["active","boundary"]
    assert db.sql("SELECT count(*) FROM flow_runs") == "301"
    print("PASS tied pages, no overwrite, cutoff, active run, exact batches and empty retry")


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 2:
        raise SystemExit("Usage: python scripts/test_archive.py <rustflow>")
    with ExitStack() as stack:
        test(str(Path(sys.argv[1]).resolve(strict=True)), stack)

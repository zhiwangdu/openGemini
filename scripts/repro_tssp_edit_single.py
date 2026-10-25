#!/usr/bin/env python3
"""Exercise ts-tssp against HTTP-written data in an isolated single server.

The run directory must not exist. All listeners use loopback. The only direct
database-file mutation replaces this run's TSSP while its server is stopped.
Original and edited copies, HTTP requests/responses and final queries are kept.
"""

import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request


def save_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def configuration(root, port):
    return f'''[common]
  meta-join = ["127.0.0.1:{port + 6}"]
  ha-policy = "write-available-first"
  ignore-empty-tag = true
  report-enable = false
  pprof-enabled = false
  cpu-num = 2

[meta]
  bind-address = "127.0.0.1:{port + 2}"
  http-bind-address = "127.0.0.1:{port + 5}"
  rpc-bind-address = "127.0.0.1:{port + 6}"
  dir = "{root}/meta"

[http]
  bind-address = "127.0.0.1:{port}"
  flight-enabled = false
  auth-enabled = false

[data]
  store-ingest-addr = "127.0.0.1:{port + 314}"
  store-select-addr = "127.0.0.1:{port + 315}"
  store-data-dir = "{root}/data"
  store-wal-dir = "{root}/wal"
  store-meta-dir = "{root}/meta"
  enable-mmap-read = false
  chunk-meta-compress-mode = 0
  max-rows-per-segment = 1000

[data.memtable]
  write-cold-duration = "1h"
  force-snapShot-duration = "1h"

[data.compact]
  compact-full-write-cold-duration = "1h"
  correct-time-disorder = true
  compaction-method = 1

[coordinator]
  query-timeout = "30s"

[index]
  cache-compress-enable = false

[logging]
  path = "{root}/logs"
  level = "info"

[gossip]
  enabled = false

[monitor]
  store-enabled = false
  pushers = ""

[record-write]
  enabled = false

[hierarchical_storage]
  enabled = false
  index-enabled = false

[runtime-config]
  enabled = false
'''


class Trial:
    def __init__(self, root, port):
        self.root = root
        self.port = port
        self.base_url = f"http://127.0.0.1:{port}"
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        self.transcript = (root / "http-transcript.jsonl").open("w")
        self.process = None
        self.phase = 0
        self.db = "tssp_edit_repro"

    def request(self, path, params, body=None, timeout=40):
        url = self.base_url + path + "?" + urllib.parse.urlencode(params)
        request = urllib.request.Request(url, data=body.encode() if body else b"", method="POST")
        try:
            with self.opener.open(request, timeout=timeout) as response:
                status, text = response.status, response.read().decode()
        except urllib.error.HTTPError as error:
            status, text = error.code, error.read().decode()
        self.transcript.write(json.dumps({
            "time": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "method": "POST", "url": url, "request_body": body,
            "status": status, "response_body": text,
        }, ensure_ascii=False) + "\n")
        self.transcript.flush()
        if status not in (200, 204):
            raise RuntimeError(f"HTTP {status} {url}: {text}")
        return text

    def query(self, sql, db=True, timeout=40):
        params = {"q": sql, "epoch": "ns"}
        if db:
            params["db"] = self.db
        result = json.loads(self.request("/query", params, timeout=timeout))
        for part in [result, *result.get("results", [])]:
            if "error" in part:
                raise RuntimeError(f"{sql}: {part['error']}")
        return result

    def control(self, mod, **params):
        result = self.request("/debug/ctrl", {"mod": mod, **params})
        if "success" not in result.lower() or "failed" in result.lower():
            raise RuntimeError(f"Control {mod} failed: {result}")

    def start(self):
        self.phase += 1
        output = (self.root / f"server-{self.phase}.stdout.log").open("w")
        self.process = subprocess.Popen(
            [str(self.root / "bin/ts-server"), "-config", str(self.root / "single.conf")],
            cwd=self.root, stdout=output, stderr=subprocess.STDOUT, start_new_session=True,
        )
        output.close()
        (self.root / "server.pid").write_text(f"{self.process.pid}\n")
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(f"server exited: see server-{self.phase}.stdout.log")
            try:
                self.query("SHOW DATABASES", db=False, timeout=2)
                self.control("compen", allshards="false")
                self.control("merge", allshards="false")
                print(f"single server ready: pid={self.process.pid}, {self.base_url}", flush=True)
                return
            except (OSError, urllib.error.URLError, TimeoutError):
                time.sleep(0.5)
        raise RuntimeError("server did not become ready within 90 seconds")

    def stop(self):
        if self.process is None or self.process.poll() is not None:
            return
        self.process.terminate()
        try:
            self.process.wait(timeout=45)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=10)
            raise RuntimeError("server needed SIGKILL; do not continue the offline edit")

    def files(self):
        return sorted(p for p in (self.root / "data").rglob("*.tssp") if self.db in p.parts)

    def flush(self, expected):
        self.control("flush")
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            files = self.files()
            if len(files) == expected:
                return files
            time.sleep(0.25)
        raise RuntimeError(f"expected {expected} files, got {self.files()}")

    def tool(self, name, args):
        command = [str(self.root / "bin/ts-tssp"), *args]
        result = subprocess.run(command, text=True, capture_output=True, check=False)
        (self.root / f"{name}.json").write_text(result.stdout)
        (self.root / f"{name}.stderr.log").write_text(result.stderr)
        with (self.root / "tool-commands.jsonl").open("a") as output:
            output.write(json.dumps({"argv": command, "exit_code": result.returncode}) + "\n")
        if result.returncode:
            raise RuntimeError(f"ts-tssp failed: {result.stderr}")
        return json.loads(result.stdout)


def rows_from_query(result):
    series = result["results"][0].get("series", [])
    if len(series) != 1:
        raise RuntimeError(f"expected one query series, got {result}")
    return [dict(zip(series[0]["columns"], row)) for row in series[0]["values"]]


def run(trial):
    root = trial.root
    trial.start()
    trial.query(f"CREATE DATABASE {trial.db}", db=False)
    # All points are recent, in one shard and in one SID. One request followed
    # by a public flush produces one chunk with 1000/1000/500 rows per segment.
    base = (time.time_ns() // 3_600_000_000_000) * 3_600_000_000_000 + 1_000_000_000
    step = 1_000_000

    def line(row):
        return f'points,host=single value={row}i,note="row-{row}",flag={str(row % 2 == 0).lower()} {base + row * step}'

    body = "\n".join(line(i) for i in range(2500)) + "\n"
    (root / "write-2500.lp").write_text(body)
    trial.request("/write", {"db": trial.db, "precision": "ns"}, body)
    original = trial.flush(1)[0]
    baseline = trial.query("SELECT count(value),sum(value) FROM points")
    save_json(root / "query-before.json", baseline)
    baseline_row = rows_from_query(baseline)[0]
    assert baseline_row["count"] == 2500 and baseline_row["sum"] == 3123750, baseline
    trial.stop()

    before = trial.tool("inspect-before", ["inspect", "-in", str(original), "-values"])
    assert before["chunk_meta_codec"] == 0
    assert len(before["chunks"]) == 1
    chunk = before["chunks"][0]
    assert [s["rows"] for s in chunk["segments"]] == [1000, 1000, 500], chunk
    print("HTTP write + flush generated one TSSP with segments [1000, 1000, 500]", flush=True)
    backup = root / "original" / original.name
    backup.parent.mkdir()
    shutil.copy2(original, backup)
    edited = root / "edited" / original.name
    edited.parent.mkdir()
    edit = trial.tool("edit", ["edit-time", "-in", str(backup), "-out", str(edited),
                               "-sid", str(chunk["sid"]), "-segment", "1", "-swap", "1,2"])
    after = trial.tool("inspect-after", ["inspect", "-in", str(edited), "-values"])
    assert edit["first_disorder"] == 2
    for index, (old, new) in enumerate(zip(chunk["segments"], after["chunks"][0]["segments"])):
        expected = old["times"].copy()
        if index == 1:
            expected[1], expected[2] = expected[2], expected[1]
        assert new["times"] == expected
    assert original.read_bytes() == backup.read_bytes()
    staging = original.with_name(original.name + ".edit-staging")
    shutil.copy2(edited, staging)
    os.replace(staging, original)
    print("edited second segment rows 1/2; replaced only this stopped instance's file", flush=True)

    trial.start()
    # Eight level-0 files are needed by the normal level-compaction planner.
    for extra in range(7):
        row = 2500 + extra
        trial.request("/write", {"db": trial.db, "precision": "ns"}, line(row) + "\n")
        trial.flush(extra + 2)
    save_json(root / "files-before-compaction.json", [str(p) for p in trial.files()])
    trial.control("compen", allshards="true")
    deadline = time.monotonic() + 120
    compacted = []
    while time.monotonic() < deadline:
        files = trial.files()
        if len(files) == 1 and int(files[0].name.split("-")[1], 16) > 0:
            compacted = files
            break
        if trial.process.poll() is not None:
            raise RuntimeError("server exited during compaction")
        time.sleep(0.5)
    if not compacted:
        raise RuntimeError(f"level compaction did not complete: {trial.files()}")
    final = trial.tool("inspect-compacted", ["inspect", "-in", str(compacted[0]), "-values"])
    for cm in final["chunks"]:
        for segment in cm["segments"]:
            assert segment["first_disorder"] == -1
    asc = trial.query("SELECT value,note,flag FROM points ORDER BY time ASC")
    desc = trial.query("SELECT value,note,flag FROM points ORDER BY time DESC")
    save_json(root / "query-after-asc.json", asc)
    save_json(root / "query-after-desc.json", desc)
    asc_rows, desc_rows = rows_from_query(asc), rows_from_query(desc)
    assert len(asc_rows) == 2507
    for index, row in enumerate(asc_rows):
        expected_value = {1001: 1002, 1002: 1001}.get(index, index)
        assert row == {"time": base + index * step, "value": expected_value,
                       "note": f"row-{expected_value}", "flag": expected_value % 2 == 0}, row
    assert desc_rows == list(reversed(asc_rows))
    aggregates = trial.query("SELECT count(value),sum(value) FROM points")
    save_json(root / "query-after-aggregate.json", aggregates)
    aggregate_row = rows_from_query(aggregates)[0]
    assert aggregate_row["count"] == 2507
    assert aggregate_row["sum"] == 2506 * 2507 // 2
    print("normal level compaction: 8 L0 files -> 1 L1; ASC/DESC and all 2507 rows verified", flush=True)
    return {
        "passed": True, "http_endpoint": trial.base_url, "pid": trial.process.pid,
        "run_dir": str(root), "database": trial.db, "measurement": "points", "base_time_ns": base,
        "step_ns": step, "original_file": str(backup), "edited_file": str(edited),
        "live_compacted_file": str(compacted[0]), "source_segment_rows": [1000, 1000, 500],
        "chunk_meta_codec": 0, "edited_sid": chunk["sid"], "edited_segment": 1,
        "swap_segment_rows": [1, 2], "swap_record_rows": [1001, 1002],
        "first_disorder": edit["first_disorder"], "file_size_before": edit["old_file_size"],
        "file_size_after": edit["new_file_size"], "final_rows": 2507,
        "correct_time_disorder": True, "configured_compaction_method": 1,
        "source_sha256": hashlib.sha256(backup.read_bytes()).hexdigest(),
        "edited_sha256": hashlib.sha256(edited.read_bytes()).hexdigest(),
        "query_verified": "all timestamps, integer/string/bool associations, ASC/DESC, count/sum",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--tool", type=Path, required=True)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--port", type=int, default=18086)
    parser.add_argument("--keep-running", action="store_true")
    args = parser.parse_args()
    binary, tool = args.binary.resolve(strict=True), args.tool.resolve(strict=True)
    for offset in (0, 2, 5, 6, 314, 315):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", args.port + offset))
    root = args.run_dir.resolve()
    root.mkdir(parents=True, exist_ok=False)
    (root / "bin").mkdir()
    shutil.copy2(binary, root / "bin/ts-server")
    shutil.copy2(tool, root / "bin/ts-tssp")
    (root / "single.conf").write_text(configuration(root, args.port))
    save_json(root / "run-arguments.json", vars(args) | {"binary": str(binary), "tool": str(tool), "run_dir": str(root)})
    trial = Trial(root, args.port)
    result = {"passed": False}
    try:
        result = run(trial)
        result["server_running"] = args.keep_running
    except Exception as error:
        result["error"] = repr(error)
        raise
    finally:
        if not (result.get("passed") and args.keep_running):
            trial.stop()
        save_json(root / "result.json", result)
        trial.transcript.close()


if __name__ == "__main__":
    main()

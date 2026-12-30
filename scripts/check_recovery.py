"""Opt-in local Flink TaskManager restart. Only run on a dedicated test cluster."""
import argparse
import json
import subprocess
import time
from pathlib import Path

import requests

from scripts.stream_health import running_aeroguard_jobs


def read(path):
    r = requests.get("http://127.0.0.1:8081/jobs/" + path, timeout=5)
    r.raise_for_status()
    return r.json()


def dedicated_job():
    jobs = [j for j in read("overview")["jobs"]
            if j["state"] not in {"FAILED", "FINISHED", "CANCELED"}]
    if len(jobs) != 1 or not running_aeroguard_jobs(jobs):
        raise RuntimeError("Un unique job AeroGuard actif est requis")
    return jobs[0]["jid"]


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--restart-taskmanager", action="store_true", required=True)
    cli.add_argument("folder", type=Path)
    args = cli.parse_args()
    job = dedicated_job()
    before = read(job + "/checkpoints")
    checkpoint = before["latest"]["completed"]
    if not checkpoint or time.time() - checkpoint["latest_ack_timestamp"] / 1000 > 120:
        raise RuntimeError("Checkpoint récent absent")
    report = {"job": job, "before": checkpoint["id"], "start": time.time()}
    output = args.folder / "recovery.json"
    with output.open("x") as stream:
        json.dump(report, stream)
    subprocess.run(["docker", "compose", "restart", "flink-taskmanager"], check=True, timeout=90)
    while time.time() - report["start"] < 240:
        info = read(job)
        state = read(job + "/checkpoints")["latest"]
        restored = state["restored"]
        if (restored and restored["restore_timestamp"] >= report["start"] * 1000
                and restored["id"] >= report["before"] and info["state"] == "RUNNING"
                and info["vertices"] and all(v["status"] == "RUNNING" for v in info["vertices"])):
            report.setdefault("running_after_s", round(time.time() - report["start"], 2))
            report["restored"] = restored["id"]
            latest = state["completed"]
            if latest and latest["trigger_timestamp"] > restored["restore_timestamp"]:
                report["after"] = latest["id"]
                report["passed"] = dedicated_job() == job
                break
        if info["state"] in {"FAILED", "CANCELED"}:
            break
        time.sleep(2)
    output.write_text(json.dumps(report, indent=2))
    print(report)
    if not report.get("passed"):
        raise SystemExit("Reprise non confirmée")


if __name__ == "__main__":
    main()

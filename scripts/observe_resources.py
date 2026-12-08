"""Record bounded, project-scoped Docker samples; these are not exact peaks."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import signal
import subprocess
import threading
import time


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def command(argv):
    started = utc_now()
    before = time.monotonic()
    try:
        result = subprocess.run(argv, capture_output=True, text=True, timeout=20)
        return dict(argv=argv, started_at=started, finished_at=utc_now(),
                    seconds=time.monotonic()-before, exit_code=result.returncode,
                    stdout=result.stdout, stderr=result.stderr)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return dict(argv=argv, started_at=started, finished_at=utc_now(),
                    seconds=time.monotonic()-before, exit_code=None, error=str(exc))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--stop-file", type=Path, required=True)
    parser.add_argument("--interval-seconds", type=float, default=5.0)
    parser.add_argument("--duration-seconds", type=float, default=3600.0)
    args = parser.parse_args()
    if args.interval_seconds < 1 or args.duration_seconds < 1:
        parser.error("interval and duration must be at least one second")
    if args.stop_file.exists():
        parser.error("Stop file already exists")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    stopped = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stopped.set())
    begun = time.monotonic()
    next_disk = begun
    next_sample = begun
    count = 0
    with args.output.open("x", encoding="utf-8", buffering=1) as output:
        def emit(row):
            output.write(json.dumps(row, ensure_ascii=False) + "\n")
            output.flush()

        emit(dict(kind="observer_start", sampled_at=utc_now(), project=args.project,
                  interval_seconds=args.interval_seconds,
                  limitation="Periodic container samples, not absolute process or host peaks"))
        print("RESOURCE_OBSERVER_STARTED=" + str(args.output), flush=True)
        while not stopped.is_set() and not args.stop_file.exists():
            if time.monotonic()-begun >= args.duration_seconds:
                break
            count += 1
            row = dict(kind="sample", index=count, sampled_at=utc_now(),
                       elapsed_seconds=time.monotonic()-begun, project=args.project)
            listing = command(["docker", "ps", "--filter", "label=com.docker.compose.project="+args.project,
                               "--format", "{{.ID}}"])
            row["container_query"] = listing
            ids = listing.get("stdout", "").split() if listing.get("exit_code") == 0 else []
            if ids:
                stats = command(["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids])
                row["stats_command"] = stats
                if stats.get("exit_code") == 0:
                    try:
                        row["docker_stats"] = [json.loads(line) for line in stats["stdout"].splitlines() if line]
                    except json.JSONDecodeError as exc:
                        row["parse_error"] = str(exc)
            else:
                row["docker_stats"] = []
            if time.monotonic() >= next_disk:
                disks = {}
                for drive in ("C:/", "F:/"):
                    try:
                        usage = shutil.disk_usage(drive)
                        disks[drive] = dict(total_bytes=usage.total, used_bytes=usage.used, free_bytes=usage.free)
                    except OSError as exc:
                        disks[drive] = dict(error=str(exc))
                row["physical_disks"] = disks
                row["physical_disks_sampled_at"] = utc_now()
                next_disk = time.monotonic()+30
            row["finished_at"] = utc_now()
            emit(row)
            next_sample += args.interval_seconds
            while time.monotonic() < next_sample and not stopped.is_set() and not args.stop_file.exists():
                stopped.wait(min(0.5, next_sample-time.monotonic()))
        reason = "stop_file" if args.stop_file.exists() else "signal" if stopped.is_set() else "duration_limit"
        emit(dict(kind="observer_stop", sampled_at=utc_now(), samples=count,
                  elapsed_seconds=time.monotonic()-begun, reason=reason))
        print("RESOURCE_OBSERVER_STOPPED=" + reason + "; samples=" + str(count), flush=True)


if __name__ == "__main__":
    main()

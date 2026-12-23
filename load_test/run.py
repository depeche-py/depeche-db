"""
Compares two versions of depeche_db under overload. See README.md.

    python load_test/run.py --old v0.15.0 --new WORKTREE
"""

import argparse
import concurrent.futures
import json
import re
import shutil
import subprocess
import tarfile
import tempfile
import time
from io import BytesIO
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
IMAGE = "depeche-load-test"
PREFIX = "depeche-lt"

STREAMS = {"all_events": "%", "company": "company-%"}
# name: (version, CPUs per worker)
STACKS = {
    "old-overload": ("old", 0.1),
    "new-overload": ("new", 0.1),
    "new-starved": ("new", 0.05),
    "old-control": ("old", 0.8),
}
RECOVERY_CPUS = 0.8
WARMUP = 15
SAMPLE_INTERVAL = 3


def docker(*args: str, check: bool = True) -> str:
    result = subprocess.run(["docker", *args], capture_output=True, text=True)
    if check and result.returncode:
        raise RuntimeError(f"docker {args[0]} failed: {result.stderr[-2000:]}")
    return result.stdout.strip()


def export_version(ref: str, target: Path, hour: float) -> None:
    """Copies the code and shortens the hard-coded hour of the window start cache."""
    if ref == "WORKTREE":
        shutil.copytree(REPO / "depeche_db", target / "depeche_db")
    else:
        archive = subprocess.run(
            ["git", "-C", str(REPO), "archive", ref, "depeche_db"],
            capture_output=True,
            check=True,
        ).stdout
        tarfile.open(fileobj=BytesIO(archive)).extractall(target, filter="data")
    path = target / "depeche_db" / "_aggregated_stream.py"
    source, count = re.subn(
        r"timedelta\(\s*hours=1\s*\)", f"timedelta(seconds={hour})", path.read_text()
    )
    if count != 1:
        raise RuntimeError(f"{ref}: expected one hard-coded hour, found {count}")
    path.write_text(source)


class Stack:
    def __init__(self, name: str, code: Path, cpus: float, args: argparse.Namespace):
        self.id = f"{PREFIX}-{name}"
        self.name = name
        self.code = code
        self.cpus = cpus
        self.args = args
        self.containers: list = []

    def sql(self, query: str) -> list:
        out = docker(
            "exec", f"{self.id}-db", "psql", "-U", "postgres", "-AtX", "-c", query
        )
        return [line.split("|") for line in out.split("\n") if line]

    def start(self, role: str, command: str, cpus: float, detach: bool = True) -> None:
        name = f"{self.id}-{role}"
        self.containers.append(name)
        env = {
            "DB_HOST": f"{self.id}-db",
            "HOUR_SECONDS": self.args.hour,
            "WARMUP_SECONDS": WARMUP,
            "OVERLOAD_SECONDS": self.args.overload,
            "RATE": self.args.rate,
            "PYTHONPATH": "/code",
            "PYTHONDONTWRITEBYTECODE": 1,
        }
        docker(
            "run",
            "-d" if detach else "--rm",
            *("--name", name, "--network", self.id),
            *("--cpus", str(cpus), "--memory", "512m"),
            *[arg for key, value in env.items() for arg in ("-e", f"{key}={value}")],
            *("-v", f"{self.code}:/code:ro", "-v", f"{HERE / 'app.py'}:/app.py:ro"),
            *(IMAGE, "python", "-W", "ignore", "/app.py", command),
        )

    def start_db(self) -> None:
        docker("network", "create", self.id)
        self.containers.append(f"{self.id}-db")
        docker(
            *("run", "-d", "--name", f"{self.id}-db", "--network", self.id),
            *("--cpus", "1.5", "--memory", "1g", "-e", "POSTGRES_PASSWORD=x"),
            *("postgres:16", "-c", "max_connections=300"),
        )
        # The image restarts Postgres once during its setup, so wait for two
        # successful queries in a row.
        successes = 0
        for _ in range(60):
            time.sleep(1)
            try:
                self.sql("SELECT 1")
                successes += 1
            except RuntimeError:
                successes = 0
            if successes == 3:
                return
        raise RuntimeError("Database did not start")

    def sample(self, name: str, wildcard: str) -> dict:
        merged = f"depeche_stream_{name}"
        row = self.sql(
            f"""
            WITH head AS (
              SELECT origin_stream_added_at AS at FROM {merged}
              ORDER BY origin_stream_global_position DESC LIMIT 1
            ), unmerged AS (
              SELECT m.added_at FROM depeche_msgs_main m
              WHERE m.stream LIKE '{wildcard}' AND NOT EXISTS (
                SELECT 1 FROM {merged} a
                WHERE a.origin_stream_global_position = m.global_position)
            )
            SELECT
              (SELECT count(*) FROM depeche_msgs_main WHERE stream LIKE '{wildcard}'),
              (SELECT count(*) FROM {merged}),
              count(*) FILTER (WHERE added_at < (SELECT at FROM head)
                               - interval '{self.args.hour} seconds'),
              coalesce(extract(epoch FROM
                (now() AT TIME ZONE 'utc') - min(added_at)), 0)
            FROM unmerged
            """
        )[0]
        return {
            "stored": int(row[0]),
            "merged": int(row[1]),
            "outside_window": int(row[2]),
            "oldest_unmerged_seconds": round(float(row[3]), 1),
        }

    def final_check(self, name: str, wildcard: str) -> dict:
        merged = f"depeche_stream_{name}"
        stored, n_merged, lost = self.sql(
            f"""
            SELECT count(*), (SELECT count(*) FROM {merged}),
              count(*) FILTER (WHERE NOT EXISTS (
                SELECT 1 FROM {merged} a WHERE a.message_id = m.message_id))
            FROM depeche_msgs_main m WHERE stream LIKE '{wildcard}'
            """
        )[0]
        order_errors = self.sql(
            f"""
            SELECT count(*) FROM (
              SELECT origin_stream_version AS v, lag(origin_stream_version)
                OVER (PARTITION BY origin_stream ORDER BY position) AS previous
              FROM {merged}) x
            WHERE previous > v
            """
        )[0][0]
        # How far the head was ahead of messages which were merged in a later
        # transaction. Transaction IDs give us the order of the updates.
        head_ahead = self.sql(
            f"""
            WITH updates AS (
              SELECT xmin::text::bigint AS tx, min(origin_stream_added_at) AS lo,
                max(origin_stream_added_at) AS hi
              FROM {merged} GROUP BY 1
            ), heads AS (
              SELECT max(hi) OVER (ORDER BY tx) AS head, min(lo) OVER (ORDER BY tx
                ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) AS later
              FROM updates)
            SELECT round(coalesce(max(extract(epoch FROM head - later)), 0), 1)
            FROM heads
            """
        )[0][0]
        return {
            "stored": int(stored),
            "merged": int(n_merged),
            "lost": int(lost),
            "stream_order_errors": int(order_errors),
            "head_ahead_seconds": float(head_ahead),
        }

    def run(self) -> dict:
        args = self.args
        overload_end = WARMUP + args.overload
        samples: list = []
        caught_up_for = 0.0
        recovering = False
        self.start_db()
        self.start("init", "init", 1, detach=False)
        self.start("worker1", "worker", self.cpus)
        self.start("worker2", "worker", self.cpus)
        self.start("writer", "writer", 2)
        started_at = time.time()
        # Messages are only lost for good when nothing else is left to merge and the
        # head has moved on for more than the lookback.
        while caught_up_for < 1.5 * args.hour:
            time.sleep(SAMPLE_INTERVAL)
            elapsed = time.time() - started_at
            if elapsed > args.timeout:
                break
            if not recovering and elapsed > overload_end + args.hour / 2:
                recovering = True
                for worker in ("worker1", "worker2"):
                    docker(
                        "update", "--cpus", str(RECOVERY_CPUS), f"{self.id}-{worker}"
                    )
            row: dict = {"seconds": round(elapsed)}
            for name, wildcard in STREAMS.items():
                row[name] = self.sample(name, wildcard)
            samples.append(row)
            waiting = max(
                row[s]["stored"] - row[s]["merged"] - row[s]["outside_window"]
                for s in STREAMS
            )
            if elapsed > overload_end + 3 and waiting < 150:
                caught_up_for += SAMPLE_INTERVAL
            else:
                caught_up_for = 0
        docker("stop", "-t", "20", f"{self.id}-writer")

        # Let the consumers finish
        for _ in range(60):
            time.sleep(2)
            handled, expected = self.sql(
                "SELECT (SELECT count(*) FROM handled), 2 * ("
                "(SELECT count(*) FROM depeche_stream_all_events)"
                " + (SELECT count(*) FROM depeche_stream_company))"
            )[0]
            if int(handled) >= int(expected):
                break
        consumers = self.sql(
            """
            SELECT consumer, count(*), count(DISTINCT (stream, version)),
              count(*) FILTER (WHERE previous > version)
            FROM (SELECT *, lag(version) OVER
                    (PARTITION BY consumer, stream ORDER BY id) AS previous
                  FROM handled) x
            GROUP BY 1 ORDER BY 1
            """
        )
        return {
            "name": self.name,
            "cpus_per_worker": self.cpus,
            "hour_seconds": args.hour,
            "warmup_seconds": WARMUP,
            "overload_seconds": args.overload,
            "caught_up": caught_up_for >= 1.5 * args.hour,
            "final": {n: self.final_check(n, w) for n, w in STREAMS.items()},
            "consumers": [
                {
                    "name": name,
                    "handled": int(handled),
                    "distinct": int(distinct),
                    "order_errors": int(errors),
                }
                for name, handled, distinct, errors in consumers
            ],
            "samples": samples,
        }

    def cleanup(self) -> None:
        for name in self.containers:
            docker("rm", "-f", "-v", name, check=False)
        docker("network", "rm", self.id, check=False)


def run_stack(stack: Stack, output: Path) -> dict:
    try:
        result = stack.run()
    finally:
        stack.cleanup()
    (output / f"{stack.name}.json").write_text(json.dumps(result, indent=1) + "\n")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--old", default="v0.15.0", help="git ref or WORKTREE")
    parser.add_argument("--new", default="WORKTREE", help="git ref or WORKTREE")
    parser.add_argument("--stacks", nargs="+", choices=STACKS, default=list(STACKS))
    parser.add_argument("--hour", type=float, default=30, help="simulated hour (s)")
    parser.add_argument("--overload", type=float, default=180, help="seconds")
    parser.add_argument("--rate", type=float, default=1500, help="target messages/s")
    parser.add_argument("--timeout", type=float, default=600, help="seconds per stack")
    parser.add_argument("--output", type=Path, default=HERE / "results")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)

    docker("build", "-q", "-t", IMAGE, str(HERE))
    with tempfile.TemporaryDirectory() as tmp:
        code = {}
        for version, ref in (("old", args.old), ("new", args.new)):
            code[version] = Path(tmp) / version
            code[version].mkdir()
            export_version(ref, code[version], args.hour)
        stacks = [
            Stack(name, code[STACKS[name][0]], STACKS[name][1], args)
            for name in args.stacks
        ]
        with concurrent.futures.ThreadPoolExecutor(len(stacks)) as pool:
            futures = [pool.submit(run_stack, stack, args.output) for stack in stacks]
            results = [future.result() for future in futures]

    print("| Stack | Stream | Stored | Lost | Head ahead | Caught up |")
    print("|---|---|---|---|---|---|")
    for result in results:
        for stream, final in result["final"].items():
            print(
                f"| {result['name']} | {stream} | {final['stored']:,} "
                f"| {final['lost']:,} | {final['head_ahead_seconds']} s "
                f"| {'yes' if result['caught_up'] else 'NO, result is invalid'} |"
            )


if __name__ == "__main__":
    main()

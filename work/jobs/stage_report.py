"""prints what the spark ui shows for one finished run: shuffle, spill and task times.

reads the spark history server, so start it first:
    docker compose --profile history up -d spark-history
then run it with any python (no spark needed):
    python work/jobs/stage_report.py --app latest --top 8 --save docs/evidence/run.json
"""

import argparse
import json
from datetime import UTC, datetime
from http import HTTPStatus
from http.client import HTTPConnection
from pathlib import Path
from typing import Any

MB = 1024 * 1024
# how the history server writes times (always gmt), for example 2026-12-17T13:28:01.123GMT
STAMP = "%Y-%m-%dT%H:%M:%S.%fGMT"


class HistoryServerError(RuntimeError):
    """the history server could not give what was asked for."""

    def __init__(self, asked_for: str) -> None:
        """say which page or run could not be found or read."""
        super().__init__(f"the history server gave nothing usable for {asked_for}")


def get_json(host: str, port: int, path: str) -> object:
    """fetch one page of the history server's rest api and decode it."""
    connection = HTTPConnection(host, port, timeout=60)
    try:
        connection.request("GET", "/api/v1" + path)
        response = connection.getresponse()
        body = response.read()
    finally:
        connection.close()
    if response.status != HTTPStatus.OK:
        message = f"{path} (status {response.status})"
        raise HistoryServerError(message)
    decoded: object = json.loads(body)
    return decoded


def get_list(host: str, port: int, path: str) -> list[dict[str, Any]]:
    """a page that holds a list of records, such as runs or stages."""
    page = get_json(host, port, path)
    if not isinstance(page, list):
        raise HistoryServerError(path)
    return page


def get_record(host: str, port: int, path: str) -> dict[str, Any]:
    """a page that holds one record, such as a stage's task summary."""
    page = get_json(host, port, path)
    if not isinstance(page, dict):
        raise HistoryServerError(path)
    return page


def pick_app(host: str, port: int, app: str) -> dict[str, Any]:
    """find the run by id, or the newest finished run when asked for 'latest'."""
    apps = get_list(host, port, "/applications?status=completed&limit=50")
    if app == "latest":
        return apps[0]
    for found in apps:
        if found["id"] == app:
            return found
    raise HistoryServerError(app)


def task_times(host: str, port: int, app_id: str, stage: dict[str, Any]) -> list[float]:
    """shortest, middle and longest task of one stage, in seconds."""
    path = (
        f"/applications/{app_id}/stages/{stage['stageId']}/{stage['attemptId']}"
        "/taskSummary?quantiles=0,0.5,1.0"
    )
    summary = get_record(host, port, path)
    return [round(ms / 1000, 1) for ms in summary["executorRunTime"]]


def stage_seconds(stage: dict[str, Any]) -> float:
    """wall clock time of one stage, from its start and end stamps."""
    if not stage.get("submissionTime") or not stage.get("completionTime"):
        return 0.0
    start = datetime.strptime(stage["submissionTime"], STAMP).replace(tzinfo=UTC)
    end = datetime.strptime(stage["completionTime"], STAMP).replace(tzinfo=UTC)
    return (end - start).total_seconds()


def summarise(host: str, port: int, app: dict[str, Any], top: int) -> dict[str, Any]:
    """totals for the whole run plus the slowest stages with their task spread."""
    stages = get_list(host, port, f"/applications/{app['id']}/stages?status=complete")
    slowest = sorted(stages, key=stage_seconds, reverse=True)[:top]
    rows = []
    for stage in slowest:
        shortest, middle, longest = task_times(host, port, app["id"], stage)
        rows.append(
            {
                "stage": stage["stageId"],
                "name": stage["name"][:48],
                "seconds": round(stage_seconds(stage), 1),
                "tasks": stage["numTasks"],
                "input_mb": round(stage["inputBytes"] / MB, 1),
                "shuffle_write_mb": round(stage["shuffleWriteBytes"] / MB, 1),
                "spill_mb": round(stage["diskBytesSpilled"] / MB, 1),
                "task_min_s": shortest,
                "task_median_s": middle,
                "task_max_s": longest,
            }
        )
    return {
        "app_id": app["id"],
        "app_name": app["name"],
        "run_seconds": round(app["attempts"][0]["duration"] / 1000, 1),
        "stages": len(stages),
        "shuffle_write_mb": round(sum(s["shuffleWriteBytes"] for s in stages) / MB, 1),
        "shuffle_read_mb": round(sum(s["shuffleReadBytes"] for s in stages) / MB, 1),
        "spill_mb": round(sum(s["diskBytesSpilled"] for s in stages) / MB, 1),
        "slowest_stages": rows,
    }


def show(report: dict[str, Any]) -> None:
    """print the totals line and one line per slow stage."""
    print(
        f"{report['app_id']} ({report['app_name']}): {report['run_seconds']} s, "
        f"{report['stages']} stages, shuffle written {report['shuffle_write_mb']} MB, "
        f"spilled {report['spill_mb']} MB"
    )
    print("stage  seconds  tasks  input_mb  shuffle_mb  spill_mb  task min/median/max  name")
    for row in report["slowest_stages"]:
        spread = f"{row['task_min_s']}/{row['task_median_s']}/{row['task_max_s']}"
        print(
            f"{row['stage']:>5}  {row['seconds']:>7}  {row['tasks']:>5}  "
            f"{row['input_mb']:>8}  {row['shuffle_write_mb']:>10}  {row['spill_mb']:>8}  "
            f"{spread:>19}  {row['name']}"
        )


def main() -> None:
    """read the arguments, build the summary, print it and maybe save it."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--app", default="latest", help="application id, or 'latest'")
    parser.add_argument("--top", type=int, default=8, help="how many slow stages to list")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=18080)
    parser.add_argument("--save", type=Path, help="also write the summary as json here")
    args = parser.parse_args()

    report = summarise(args.host, args.port, pick_app(args.host, args.port, args.app), args.top)
    show(report)
    if args.save:
        args.save.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()

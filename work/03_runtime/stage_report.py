"""Print the slowest stages of a finished Spark application, read from the history server's REST API.
Used as evidence for runtime_report.md (duration, input, shuffle, spill per stage)."""
import argparse
import datetime as dt
import json
import urllib.request


def get(base, path):
    with urllib.request.urlopen(f"{base}{path}") as r:
        return json.load(r)


def ts(text):
    """'2026-12-16T15:54:00.123GMT' -> datetime"""
    return dt.datetime.strptime(text.replace("GMT", ""), "%Y-%m-%dT%H:%M:%S.%f")


def mb(n):
    return f"{n / 2**20:,.1f}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", default="ingest_month_2025-11", help="part of the application name")
    ap.add_argument("--top", type=int, default=10)
    ap.add_argument("--base", default="http://spark-history:18080/api/v1")
    a = ap.parse_args()

    apps = [x for x in get(a.base, "/applications") if a.name in x["name"]]
    if not apps:
        raise SystemExit(f"No finished application whose name contains '{a.name}'.")
    app = max(apps, key=lambda x: x["attempts"][0]["startTime"])          # the newest one
    att = app["attempts"][0]
    print(f"application {app['id']}  {app['name']}  started {att['startTime']}  duration {att['duration'] / 1000:.1f} s\n")

    stages = [s for s in get(a.base, f"/applications/{app['id']}/stages") if s.get("completionTime")]
    for s in stages:
        s["wall_s"] = (ts(s["completionTime"]) - ts(s["submissionTime"])).total_seconds()
    stages.sort(key=lambda s: s["wall_s"], reverse=True)

    print(f"{'stage':>5} {'wall s':>7} {'tasks':>6} {'input MB':>9} {'shuf read MB':>12} {'shuf write MB':>13} "
          f"{'spill mem MB':>12} {'spill disk MB':>13}  name")
    for s in stages[:a.top]:
        print(f"{s['stageId']:>5} {s['wall_s']:>7.1f} {s['numTasks']:>6} {mb(s['inputBytes']):>9} "
              f"{mb(s['shuffleReadBytes']):>12} {mb(s['shuffleWriteBytes']):>13} "
              f"{mb(s['memoryBytesSpilled']):>12} {mb(s['diskBytesSpilled']):>13}  {s['name'][:60]}")
    total = sum(s["wall_s"] for s in stages)
    print(f"\nstages: {len(stages)}, total stage wall time {total:.1f} s, "
          f"spill to disk {mb(sum(s['diskBytesSpilled'] for s in stages))} MB")


if __name__ == "__main__":
    main()
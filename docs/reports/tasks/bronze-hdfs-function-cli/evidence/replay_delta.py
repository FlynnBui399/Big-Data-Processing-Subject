"""Chạy các điểm vào Silver Delta, Gold và context trên cụm thử."""

import json

from replay import BATCH, EXEC, cli, run


def load(path):
    return json.loads(run("read-" + path.split("/")[-1], [*EXEC, "cat", path]))


def main():
    cli("bronze-publish-receipt", "publish", "--input", f"ingestion/staging/{BATCH}", "--output", "/tmp/cli-bronze.json")
    cli("bronze-check-receipt", "check_remote", "--input", "/tmp/cli-bronze.json", "--output", "/tmp/cli-checked-again.json")
    cli("silver-args", "parse_args", "--output", "/tmp/silver-args.json", "--", "--batch-id", BATCH, "--mode", "init")
    cli("silver-delta", "run_silver_job", "--arguments", "/tmp/silver-args.json", "--output", "/tmp/silver-delta.json")
    silver = load("/tmp/silver-delta.json")
    assert (silver["silver_rows_after"], silver["silver_delta_version"]) == (115636, 0)
    cli("delta-metrics", "get_latest_delta_metrics", "--input", "/tmp/silver-delta.json", "--output", "/tmp/metrics.json")
    assert load("/tmp/metrics.json") == {"version": 0, "inserted": 115636, "updated": 0, "deleted": 0}

    snapshot = "/tmp/cli-delta-gold"
    cli("gold-full", "gold.main", "--output", "/tmp/gold-full.json", "--",
        "--silver-version", "0", "--snapshot-dir", snapshot)
    gold = load("/tmp/gold-full.json")
    assert gold["silver_version"] == 0 and set(gold["gold_versions"]) == {
        "gold_traffic_hourly_route", "gold_ship_details", "gold_hourly_features",
    }
    run("context-bronze", [*EXEC, "python3", "-m", "ingestion.context", "/workspace/ingestion/staging/context", "--hdfs"])
    cli("context-gold", "context.main", "--output", "/tmp/context-gold.json", "--",
        "--yarn", "--snapshot", snapshot, "--source", "/workspace/ingestion/staging/context")
    context = load("/tmp/context-gold.json")
    assert (context["weather_rows"], context["documents"], context["hours"], context["events"]) == (48672, 100, 12168, 115636)
    assert context["engine"] == "yarn"
    print("Verified CLI receipt → Silver Delta v0 → Gold snapshot → context Gold", flush=True)


if __name__ == "__main__":
    main()

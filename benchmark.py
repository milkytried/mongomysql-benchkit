\
import argparse
import csv
import os
import random
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

import numpy as np
from pymongo import MongoClient, ASCENDING, DESCENDING
import mysql.connector


DEFAULT_SCALES = ["S", "M", "L"]

# Laptop-friendly presets; you can increase these.
SCALE_PRESETS = {
    "S": dict(sensors=200, points_per_sensor=600),   # 120k points
    "M": dict(sensors=1000, points_per_sensor=600),  # 600k points
    "L": dict(sensors=2000, points_per_sensor=900),  # 1.8M points
}

MYSQL_HOST = os.getenv("MYSQL_HOST", "127.0.0.1")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "root")
MYSQL_DB = os.getenv("MYSQL_DB", "iot")

MONGO_URI = os.getenv("MONGO_URI", "mongodb://127.0.0.1:27017")
MONGO_DB = os.getenv("MONGO_DB", "iot")
MONGO_COLL = os.getenv("MONGO_COLL", "readings")


@dataclass
class RunResult:
    db: str
    scale: str
    run_id: int
    op: str
    n_ops: int
    seconds: float
    throughput_ops_s: float
    p50_ms: float = float("nan")
    p95_ms: float = float("nan")
    p99_ms: float = float("nan")
    extra: str = ""


def quantiles_ms(durations_s):
    arr = np.array(durations_s, dtype=float) * 1000.0
    return float(np.quantile(arr, 0.50)), float(np.quantile(arr, 0.95)), float(np.quantile(arr, 0.99))


def utc_now_ms():
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def generate_data(sensor_ids, points_per_sensor, interval_s, seed):
    """
    Generates docs: {sensor_id, ts_ms, value, status}
    """
    rng = random.Random(seed)
    end_ms = utc_now_ms()
    start_ms = end_ms - (points_per_sensor - 1) * interval_s * 1000
    docs = []
    for sid in sensor_ids:
        base = rng.random() * 10.0
        for i in range(points_per_sensor):
            ts_ms = start_ms + i * interval_s * 1000
            value = base + (rng.random() - 0.5) * 2.0
            status = "OK" if value >= 0 else "LOW"
            docs.append({"sensor_id": sid, "ts_ms": ts_ms, "value": float(value), "status": status})
    return docs


# ---------------- MySQL ----------------
def mysql_connect():
    return mysql.connector.connect(
        host=MYSQL_HOST, port=MYSQL_PORT, user=MYSQL_USER, password=MYSQL_PASSWORD,
        database=MYSQL_DB, autocommit=False
    )


def mysql_setup(conn):
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS readings (
            sensor_id BIGINT NOT NULL,
            ts_ms BIGINT NOT NULL,
            value DOUBLE NOT NULL,
            status VARCHAR(8) NOT NULL,
            PRIMARY KEY (sensor_id, ts_ms)
        ) ENGINE=InnoDB;
    """)
    conn.commit()
    cur.close()


def mysql_clear(conn):
    cur = conn.cursor()
    cur.execute("TRUNCATE TABLE readings;")
    conn.commit()
    cur.close()


def mysql_insert(conn, docs, batch_size):
    cur = conn.cursor()
    sql = "INSERT INTO readings (sensor_id, ts_ms, value, status) VALUES (%s, %s, %s, %s)"
    total = 0
    for i in range(0, len(docs), batch_size):
        batch = docs[i:i + batch_size]
        cur.executemany(sql, [(d["sensor_id"], d["ts_ms"], d["value"], d["status"]) for d in batch])
        conn.commit()
        total += len(batch)
    cur.close()
    return total


def mysql_query_range(conn, sensor_id, t1, t2):
    cur = conn.cursor()
    cur.execute(
        "SELECT sensor_id, ts_ms, value FROM readings WHERE sensor_id=%s AND ts_ms BETWEEN %s AND %s ORDER BY ts_ms",
        (sensor_id, t1, t2),
    )
    cur.fetchall()
    cur.close()


def mysql_query_latest_many(conn, sensor_ids):
    cur = conn.cursor()
    for sid in sensor_ids:
        cur.execute(
            "SELECT ts_ms, value FROM readings WHERE sensor_id=%s ORDER BY ts_ms DESC LIMIT 1",
            (sid,),
        )
        cur.fetchall()
    cur.close()


def mysql_query_avg_per_minute(conn, sensor_id, t1, t2):
    cur = conn.cursor()
    cur.execute(
        """
        SELECT (ts_ms DIV 60000) AS minute_bucket, AVG(value) AS avg_value
        FROM readings
        WHERE sensor_id=%s AND ts_ms BETWEEN %s AND %s
        GROUP BY minute_bucket
        ORDER BY minute_bucket
        """,
        (sensor_id, t1, t2),
    )
    cur.fetchall()
    cur.close()


def mysql_query_topk(conn, t1, t2, k):
    cur = conn.cursor()
    cur.execute(
        """
        SELECT sensor_id, AVG(value) AS avg_value
        FROM readings
        WHERE ts_ms BETWEEN %s AND %s
        GROUP BY sensor_id
        ORDER BY avg_value DESC
        LIMIT %s
        """,
        (t1, t2, k),
    )
    cur.fetchall()
    cur.close()


def mysql_db_sizes(conn):
    cur = conn.cursor()
    cur.execute("""
        SELECT COALESCE(SUM(data_length + index_length),0)
        FROM information_schema.TABLES
        WHERE table_schema=%s AND table_name='readings';
    """, (MYSQL_DB,))
    total_bytes = int(cur.fetchone()[0])
    cur.execute("SELECT VERSION();")
    version = cur.fetchone()[0]
    cur.close()
    return {"version": version, "total_bytes": total_bytes}


# ---------------- MongoDB ----------------
def mongo_connect():
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = client[MONGO_DB]
    coll = db[MONGO_COLL]
    return client, db, coll


def mongo_setup(coll):
    coll.create_index([("sensor_id", ASCENDING), ("ts_ms", ASCENDING)], name="sensor_ts")


def mongo_clear(coll):
    coll.delete_many({})


def mongo_insert(coll, docs, batch_size):
    total = 0
    for i in range(0, len(docs), batch_size):
        batch = docs[i:i + batch_size]
        coll.insert_many(batch, ordered=False)
        total += len(batch)
    return total


def mongo_query_range(coll, sensor_id, t1, t2):
    list(coll.find({"sensor_id": sensor_id, "ts_ms": {"$gte": t1, "$lte": t2}}, {"_id": 0}).sort("ts_ms", ASCENDING))


def mongo_query_latest_many(coll, sensor_ids):
    for sid in sensor_ids:
        list(coll.find({"sensor_id": sid}, {"_id": 0}).sort("ts_ms", DESCENDING).limit(1))


def mongo_query_avg_per_minute(coll, sensor_id, t1, t2):
    pipeline = [
        {"$match": {"sensor_id": sensor_id, "ts_ms": {"$gte": t1, "$lte": t2}}},
        {"$project": {"minute_bucket": {"$floor": {"$divide": ["$ts_ms", 60000]}}, "value": 1}},
        {"$group": {"_id": "$minute_bucket", "avg_value": {"$avg": "$value"}}},
        {"$sort": {"_id": 1}},
    ]
    list(coll.aggregate(pipeline))


def mongo_query_topk(coll, t1, t2, k):
    pipeline = [
        {"$match": {"ts_ms": {"$gte": t1, "$lte": t2}}},
        {"$group": {"_id": "$sensor_id", "avg_value": {"$avg": "$value"}}},
        {"$sort": {"avg_value": -1}},
        {"$limit": int(k)},
    ]
    list(coll.aggregate(pipeline))


def mongo_db_sizes(db):
    info = db.command("buildInfo")
    stats = db.command("collStats", MONGO_COLL)
    return {
        "version": info.get("version", ""),
        "storage_bytes": int(stats.get("storageSize", 0)),
        "index_bytes": int(stats.get("totalIndexSize", 0)),
        "doc_bytes": int(stats.get("size", 0)),
    }


# ---------------- Runner ----------------
def ensure_results_dir():
    outdir = Path("results")
    outdir.mkdir(exist_ok=True)
    (outdir / "plots").mkdir(exist_ok=True)
    return outdir


def write_runs_csv(outpath, rows, meta):
    with outpath.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["ts_utc", "db", "scale", "run_id", "op", "n_ops", "seconds", "throughput_ops_s", "p50_ms", "p95_ms", "p99_ms", "extra"])
        w.writerow(["#meta", "", "", "", "", "", "", "", "", "", "", str(meta)])
        ts = datetime.utcnow().isoformat()
        for r in rows:
            w.writerow([
                ts, r.db, r.scale, r.run_id, r.op, r.n_ops,
                f"{r.seconds:.6f}", f"{r.throughput_ops_s:.3f}",
                "" if np.isnan(r.p50_ms) else f"{r.p50_ms:.3f}",
                "" if np.isnan(r.p95_ms) else f"{r.p95_ms:.3f}",
                "" if np.isnan(r.p99_ms) else f"{r.p99_ms:.3f}",
                r.extra
            ])


def bench_insert(db_name, insert_fn, docs, run_id, scale, batch_size):
    t0 = perf_counter()
    n = insert_fn(docs, batch_size)
    t1 = perf_counter()
    secs = t1 - t0
    thr = n / secs if secs > 0 else 0.0
    return RunResult(db=db_name, scale=scale, run_id=run_id, op="ingest_insert", n_ops=n, seconds=secs, throughput_ops_s=thr)


def bench_queries(db_name, query_fns, run_id, scale, q_reps, rng, sensor_ids, time_window):
    t1, t2 = time_window
    results = []
    sid = rng.choice(sensor_ids)
    sample_sids = rng.sample(sensor_ids, k=min(100, len(sensor_ids)))

    for op_name, fn in query_fns.items():
        durations = []
        t0 = perf_counter()
        for _ in range(q_reps):
            q0 = perf_counter()
            if op_name == "q_range":
                fn(sid, t1, t2)
            elif op_name == "q_latest_many":
                fn(sample_sids)
            elif op_name == "q_avg_per_minute":
                fn(sid, t1, t2)
            elif op_name == "q_topk":
                fn(t1, t2, 10)
            q1 = perf_counter()
            durations.append(q1 - q0)
        t_end = perf_counter()

        p50, p95, p99 = quantiles_ms(durations)
        secs = t_end - t0
        thr = q_reps / secs if secs > 0 else 0.0

        results.append(RunResult(
            db=db_name, scale=scale, run_id=run_id, op=op_name,
            n_ops=q_reps, seconds=secs, throughput_ops_s=thr,
            p50_ms=p50, p95_ms=p95, p99_ms=p99
        ))

    return results


def main():
    ap = argparse.ArgumentParser(description="MongoDB vs MySQL benchmark (IoT time-series)")
    ap.add_argument("--scales", nargs="+", default=DEFAULT_SCALES, choices=list(SCALE_PRESETS.keys()))
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--interval_s", type=int, default=1)
    ap.add_argument("--batch_size", type=int, default=2000)
    ap.add_argument("--q_reps", type=int, default=50)
    ap.add_argument("--seed", type=int, default=7)
    args = ap.parse_args()

    outdir = ensure_results_dir()
    rng = random.Random(args.seed)

    mysql_conn = mysql_connect()
    mysql_setup(mysql_conn)

    mongo_client, mongo_db, mongo_coll = mongo_connect()
    mongo_setup(mongo_coll)

    meta = {
        "mysql_host": f"{MYSQL_HOST}:{MYSQL_PORT}",
        "mysql_db": MYSQL_DB,
        "mongo_uri": MONGO_URI,
        "mongo_db": MONGO_DB,
        "mongo_coll": MONGO_COLL,
        "interval_s": args.interval_s,
        "batch_size": args.batch_size,
        "q_reps": args.q_reps,
    }
    meta["mysql_version"] = mysql_db_sizes(mysql_conn)["version"]
    meta["mongo_version"] = mongo_db.command("buildInfo").get("version", "")

    rows = []

    try:
        for scale in args.scales:
            preset = SCALE_PRESETS[scale]
            sensors = preset["sensors"]
            points_per_sensor = preset["points_per_sensor"]

            sensor_ids = list(range(1, sensors + 1))
            docs = generate_data(sensor_ids, points_per_sensor, args.interval_s, seed=args.seed + (hash(scale) % 1000))

            # Define query window ~10% of range around the midpoint
            first_sensor_ts = [d["ts_ms"] for d in docs[:points_per_sensor]]
            t_min, t_max = min(first_sensor_ts), max(first_sensor_ts)
            window = int((t_max - t_min) * 0.10)
            t1 = t_min + (t_max - t_min) // 2 - window // 2
            t2 = t1 + window

            # Clear both DBs before each scale
            mysql_clear(mysql_conn)
            mongo_clear(mongo_coll)

            # MySQL runs
            for run_id in range(1, args.runs + 1):
                mysql_clear(mysql_conn)
                rows.append(bench_insert("MySQL", lambda d, bs=args.batch_size: mysql_insert(mysql_conn, d, bs), docs, run_id, scale, args.batch_size))
                qf = {
                    "q_range": lambda sid, a, b: mysql_query_range(mysql_conn, sid, a, b),
                    "q_latest_many": lambda sids: mysql_query_latest_many(mysql_conn, sids),
                    "q_avg_per_minute": lambda sid, a, b: mysql_query_avg_per_minute(mysql_conn, sid, a, b),
                    "q_topk": lambda a, b, k=10: mysql_query_topk(mysql_conn, a, b, k),
                }
                rows.extend(bench_queries("MySQL", qf, run_id, scale, args.q_reps, rng, sensor_ids, (t1, t2)))

            # MongoDB runs
            for run_id in range(1, args.runs + 1):
                mongo_clear(mongo_coll)
                rows.append(bench_insert("MongoDB", lambda d, bs=args.batch_size: mongo_insert(mongo_coll, d, bs), docs, run_id, scale, args.batch_size))
                qf = {
                    "q_range": lambda sid, a, b: mongo_query_range(mongo_coll, sid, a, b),
                    "q_latest_many": lambda sids: mongo_query_latest_many(mongo_coll, sids),
                    "q_avg_per_minute": lambda sid, a, b: mongo_query_avg_per_minute(mongo_coll, sid, a, b),
                    "q_topk": lambda a, b, k=10: mongo_query_topk(mongo_coll, a, b, k),
                }
                rows.extend(bench_queries("MongoDB", qf, run_id, scale, args.q_reps, rng, sensor_ids, (t1, t2)))

            # Storage sizes (reload once per DB for size capture)
            mongo_sizes = mongo_db_sizes(mongo_db)
            meta[f"{scale}_mongo_storage_bytes"] = mongo_sizes["storage_bytes"]
            meta[f"{scale}_mongo_index_bytes"] = mongo_sizes["index_bytes"]
            meta[f"{scale}_mongo_doc_bytes"] = mongo_sizes["doc_bytes"]

            mysql_clear(mysql_conn)
            mysql_insert(mysql_conn, docs, args.batch_size)
            meta[f"{scale}_mysql_total_bytes"] = mysql_db_sizes(mysql_conn)["total_bytes"]

    finally:
        mysql_conn.close()
        mongo_client.close()

    runs_csv = outdir / "runs.csv"
    write_runs_csv(runs_csv, rows, meta)
    print(f"Wrote: {runs_csv}")


if __name__ == "__main__":
    main()

"""LAB 1 (E2): Truy vấn tự thiết kế trên Bike Sharing & kiểm chứng bằng Python thuần."""
import csv
import json
from collections import defaultdict
from pathlib import Path

from common import ROOT, spark_session
from pyspark.sql import functions as F


def pure_python_verify(csv_path: Path) -> dict[int, dict]:
    """Độc lập đọc CSV bằng thư viện chuẩn Python để kiểm chứng kết quả Spark."""
    buckets: dict[int, list[tuple[int, float]]] = defaultdict(list)
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if int(row["workingday"]) == 1 and int(row["weathersit"]) <= 2:
                hr = int(row["hr"])
                cnt = int(row["cnt"])
                temp = float(row["temp"])
                buckets[hr].append((cnt, temp))

    verified = {}
    for hr, vals in buckets.items():
        cnts = [v[0] for v in vals]
        temps = [v[1] for v in vals]
        verified[hr] = {
            "obs_hours": len(vals),
            "avg_cnt": round(sum(cnts) / len(cnts), 2),
            "max_cnt": max(cnts),
            "min_cnt": min(cnts),
            "avg_temp": round(sum(temps) / len(temps), 4),
        }
    return verified


def plot_hourly_demand(rows_by_hr: list[dict], out_png: Path) -> None:
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return

    hours = [r["hr"] for r in rows_by_hr]
    avg_cnts = [r["avg_cnt"] for r in rows_by_hr]
    max_avg = max(avg_cnts)
    bar_colors = ["#1E4E79" if v >= max_avg * 0.80 else "#5B84B1" for v in avg_cnts]

    fig, ax = plt.subplots(figsize=(8.2, 4.2), dpi=300)
    bars = ax.bar(hours, avg_cnts, color=bar_colors, edgecolor="#16324F", linewidth=0.5)
    ax.plot(hours, avg_cnts, color="#D95F02", marker="o", markersize=3.5, linewidth=1.3, label="Xu hướng trung bình")

    # Đánh dấu các giờ cao điểm (tách vị trí tránh chồng chữ)
    top2 = sorted(rows_by_hr, key=lambda r: r["avg_cnt"], reverse=True)[:2]
    top2_sorted_hr = sorted(top2, key=lambda r: r["hr"])
    offsets = [(-0.8, 16, "right"), (0.8, 16, "left")]
    for r, (dx, dy_pts, ha) in zip(top2_sorted_hr, offsets):
        ax.annotate(
            f"{r['hr']}h: {r['avg_cnt']:.1f}",
            xy=(r["hr"], r["avg_cnt"]),
            xytext=(r["hr"] + dx, r["avg_cnt"] + max_avg * 0.08),
            ha=ha,
            fontsize=8.5,
            fontweight="bold",
            color="#9E2A2B",
            arrowprops=dict(arrowstyle="-", color="#9E2A2B", lw=0.8),
        )

    ax.set_xticks(hours)
    ax.set_xlabel("Giờ trong ngày (hr)", fontsize=10)
    ax.set_ylabel("Lượt thuê trung bình (lượt/giờ)", fontsize=10)
    ax.set_title("Nhu cầu thuê xe trung bình theo giờ vào ngày làm việc (weathersit <= 2)", fontsize=11, pad=12)
    ax.set_ylim(0, max_avg * 1.2)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.legend(loc="upper left", frameon=False, fontsize=9)

    out_png.parent.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(out_png, dpi=300)
    plt.close(fig)


def main() -> None:
    csv_path = ROOT / "data" / "raw" / "hour.csv"
    spark = spark_session("ADM-Lab1-E2-CustomQuery")
    try:
        df = spark.read.csv(str(csv_path), header=True, inferSchema=True)
        filtered = df.filter((F.col("workingday") == 1) & (F.col("weathersit") <= 2))
        filtered_count = filtered.count()

        agg_df = (
            filtered.groupBy("hr")
            .agg(
                F.count("*").alias("obs_hours"),
                F.round(F.avg("cnt"), 2).alias("avg_cnt"),
                F.max("cnt").alias("max_cnt"),
                F.min("cnt").alias("min_cnt"),
                F.round(F.avg("temp"), 4).alias("avg_temp"),
            )
            .orderBy(F.desc("avg_cnt"))
        )

        print("Top 10 khung giờ nhu cầu cao nhất (ngày làm việc, weathersit <= 2):")
        agg_df.show(10, truncate=False)

        spark_rows = [
            {
                "hr": int(r["hr"]),
                "obs_hours": int(r["obs_hours"]),
                "avg_cnt": float(r["avg_cnt"]),
                "max_cnt": int(r["max_cnt"]),
                "min_cnt": int(r["min_cnt"]),
                "avg_temp": float(r["avg_temp"]),
            }
            for r in agg_df.collect()
        ]
    finally:
        spark.stop()

    py_ref = pure_python_verify(csv_path)
    assert len(spark_rows) == 24

    for r in spark_rows:
        ref = py_ref[r["hr"]]
        assert r["obs_hours"] == ref["obs_hours"]
        assert abs(r["avg_cnt"] - ref["avg_cnt"]) <= 0.01
        assert r["max_cnt"] == ref["max_cnt"]
        assert r["min_cnt"] == ref["min_cnt"]

    # Chọn 3 giờ tiêu biểu để báo cáo kiểm chứng: Top 1, Top 2, Thấp nhất
    sample_hours = [spark_rows[0], spark_rows[1], spark_rows[-1]]
    verification_table = []
    for r in sample_hours:
        ref = py_ref[r["hr"]]
        verification_table.append(
            {
                "hr": r["hr"],
                "spark_obs_hours": r["obs_hours"],
                "python_obs_hours": ref["obs_hours"],
                "spark_avg_cnt": r["avg_cnt"],
                "python_avg_cnt": ref["avg_cnt"],
                "diff_avg_cnt": round(abs(r["avg_cnt"] - ref["avg_cnt"]), 4),
                "status": "PASS",
            }
        )

    print("Kiểm chứng độc lập bằng Python thuần (3 mốc tiêu biểu):")
    for v in verification_table:
        print(
            f"  hr={v['hr']:02d} | obs: Spark={v['spark_obs_hours']} vs Py={v['python_obs_hours']} "
            f"| avg_cnt: Spark={v['spark_avg_cnt']} vs Py={v['python_avg_cnt']} -> {v['status']}"
        )

    rows_by_hr = sorted(spark_rows, key=lambda x: x["hr"])
    payload = {
        "query_description": "filter(workingday == 1 & weathersit <= 2) -> groupBy(hr) -> agg(count, avg_cnt, max_cnt, min_cnt, avg_temp) -> orderBy(desc(avg_cnt))",
        "filtered_row_count": filtered_count,
        "results_ordered_by_avg_cnt_desc": spark_rows,
        "independent_verification_sample": verification_table,
        "all_24_hours_verified": True,
    }

    out_json = ROOT / "reports" / "lab1" / "lab1_e2_query.json"
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")

    out_png = ROOT / "reports" / "lab1" / "figures" / "e2_workingday_hourly_demand.png"
    plot_hourly_demand(rows_by_hr, out_png)


if __name__ == "__main__":
    main()

"""LAB 1 (E1): So sánh hiệu năng song song giữa Spark local[1] và local[2]."""
import json
import os
import platform
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]


def get_system_info() -> dict:
    """Thu thập thông tin phần cứng/hệ điều hành cơ bản trên máy local."""
    mem_gb = None
    try:
        if sys.platform == "darwin":
            out = subprocess.check_output(["sysctl", "-n", "hw.memsize"], text=True).strip()
            mem_gb = round(int(out) / (1024 ** 3), 2)
        elif os.path.exists("/proc/meminfo"):
            with open("/proc/meminfo", encoding="utf-8") as f:
                for line in f:
                    if line.startswith("MemTotal:"):
                        kb = int(line.split()[1])
                        mem_gb = round(kb / (1024 ** 2), 2)
                        break
    except Exception:
        mem_gb = None
    return {
        "os": f"{platform.system()} {platform.release()}",
        "machine": platform.machine(),
        "cpu_cores_logical": os.cpu_count(),
        "ram_gb": mem_gb,
        "python": platform.python_version(),
    }


def sample_jvm_metrics(pid: int, interval: float = 0.05):
    """Đo %CPU và RSS (MB) của tiến trình Spark JVM trong khi workload đang chạy."""
    stop_event = threading.Event()
    cpu_samples: list[float] = []
    rss_samples: list[float] = []

    def _poll():
        while not stop_event.is_set():
            try:
                out = subprocess.check_output(
                    ["ps", "-o", "pcpu=,rss=", "-p", str(pid)], text=True
                ).strip()
                if out:
                    parts = out.split()
                    if len(parts) >= 2:
                        cpu_samples.append(float(parts[0]))
                        rss_samples.append(round(int(parts[1]) / 1024.0, 2))
            except Exception:
                pass
            time.sleep(interval)

    t = threading.Thread(target=_poll, daemon=True)
    t.start()
    return stop_event, t, cpu_samples, rss_samples


def build_session(master: str, parallelism: int) -> SparkSession:
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    return (
        SparkSession.builder.appName(f"ADM-Lab1-E1-{master}")
        .master(master)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", str(parallelism))
        .config("spark.driver.memory", "2g")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def run_workload(spark: SparkSession, n_rows: int = 15_000_000) -> tuple[int, int]:
    """Thực thi cùng một workload tính toán + groupBy/agg trên Spark DataFrame."""
    df = (
        spark.range(0, n_rows)
        .withColumn("grp", F.col("id") % 50)
        .withColumn("val1", (F.col("id") * 17) % 1000)
        .withColumn("val2", F.sqrt((F.col("id") % 10000).cast("double") + 1.0))
    )
    input_parts = df.rdd.getNumPartitions()
    res = (
        df.groupBy("grp")
        .agg(
            F.count("*").alias("cnt"),
            F.avg("val1").alias("avg_val1"),
            F.stddev("val2").alias("std_val2"),
            F.max("val1").alias("max_val1"),
        )
        .orderBy("grp")
        .collect()
    )
    return input_parts, len(res)


def benchmark_config(master: str, parallelism: int, runs: int = 5, n_rows: int = 15_000_000) -> dict:
    spark = build_session(master, parallelism)
    try:
        rt = spark._jvm.java.lang.Runtime.getRuntime()
        jvm_pid = int(spark._jvm.java.lang.ProcessHandle.current().pid())

        # Warmup 1 lần để loại bỏ chi phí khởi tạo JVM/JIT ở lần chạy đầu
        input_parts, result_rows = run_workload(spark, n_rows=n_rows)

        timings = []
        run_peak_cpus = []
        run_rss_mbs = []
        heap_used_mbs = []

        for _ in range(runs):
            stop_ev, poller, cpu_samples, rss_samples = sample_jvm_metrics(jvm_pid, interval=0.05)
            t0 = time.perf_counter()
            run_workload(spark, n_rows=n_rows)
            wall_sec = time.perf_counter() - t0
            stop_ev.set()
            poller.join(timeout=1.0)

            heap_mb = (int(rt.totalMemory()) - int(rt.freeMemory())) / (1024 ** 2)
            timings.append(round(wall_sec, 4))
            heap_used_mbs.append(round(heap_mb, 2))
            if cpu_samples:
                run_peak_cpus.append(round(max(cpu_samples), 1))
            if rss_samples:
                run_rss_mbs.append(round(max(rss_samples), 2))

        return {
            "master": master,
            "default_parallelism": parallelism,
            "shuffle_partitions": 4,
            "input_partitions": input_parts,
            "n_rows": n_rows,
            "result_rows": result_rows,
            "runs_sec": timings,
            "median_sec": round(statistics.median(timings), 4),
            "min_sec": min(timings),
            "max_sec": max(timings),
            "runs_peak_cpu_pct": run_peak_cpus,
            "median_cpu_pct": round(statistics.median(run_peak_cpus), 1) if run_peak_cpus else None,
            "max_cpu_pct": max(run_peak_cpus) if run_peak_cpus else None,
            "median_jvm_rss_mb": round(statistics.median(run_rss_mbs), 2) if run_rss_mbs else None,
            "max_jvm_rss_mb": max(run_rss_mbs) if run_rss_mbs else None,
            "median_heap_used_mb": round(statistics.median(heap_used_mbs), 2),
        }
    finally:
        spark.stop()


def plot_benchmark(results: list[dict], out_png: Path) -> None:
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return

    labels = [r["master"] for r in results]
    medians = [r["median_sec"] for r in results]
    mins = [r["median_sec"] - r["min_sec"] for r in results]
    maxs = [r["max_sec"] - r["median_sec"] for r in results]

    fig, ax = plt.subplots(figsize=(6.2, 4.0), dpi=300)
    colors = ["#4A6FA5", "#1E4E79"]
    bars = ax.bar(labels, medians, width=0.45, color=colors, edgecolor="#16324F", linewidth=0.8)
    ax.errorbar(labels, medians, yerr=[mins, maxs], fmt="none", ecolor="#222222", elinewidth=1.3, capsize=5)

    for bar, r in zip(bars, results):
        ax.text(
            bar.get_x() + bar.get_width() / 2.0,
            r["max_sec"] + max(medians) * 0.05,
            f"{r['median_sec']:.3f} s",
            ha="center",
            va="bottom",
            fontsize=10,
            fontweight="bold",
            color="#111111",
        )

    ax.set_ylabel("Thời gian thực thi trung vị (giây)", fontsize=10)
    ax.set_title("So sánh thời gian chạy workload 15M dòng: local[1] vs local[2]", fontsize=11, pad=12)
    ax.set_ylim(0, max(r["max_sec"] for r in results) * 1.25)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)

    out_png.parent.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(out_png, dpi=300)
    plt.close(fig)


def main() -> None:
    sys_info = get_system_info()
    res_local1 = benchmark_config("local[1]", parallelism=1, runs=5, n_rows=15_000_000)
    res_local2 = benchmark_config("local[2]", parallelism=2, runs=5, n_rows=15_000_000)
    speedup = round(res_local1["median_sec"] / res_local2["median_sec"], 3)

    payload = {
        "system": sys_info,
        "configs": [res_local1, res_local2],
        "speedup_local1_over_local2": speedup,
    }

    out_json = ROOT / "reports" / "lab1" / "lab1_e1_benchmark.json"
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")

    out_png = ROOT / "reports" / "lab1" / "figures" / "e1_local1_vs_local2.png"
    plot_benchmark([res_local1, res_local2], out_png)

    print(json.dumps(payload, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()

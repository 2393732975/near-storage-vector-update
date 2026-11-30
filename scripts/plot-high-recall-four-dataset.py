#!/usr/bin/env python3
"""Plot the qualified four-dataset high-recall baseline and recall calibration.

Deep, GIST and SIFT use the M16 cohort. Text uses the M32 retune.
Only saved evidence is read. Matplotlib and a Chinese font are required.
"""

import argparse
from datetime import datetime
import importlib.util
import json
from pathlib import Path
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


REPO = Path(__file__).resolve().parents[1]
OLD = "high-recall-formal-auto-resume-20261126T113624.245041Z"
TEXT = "text2image10m-retune-20261127T044706Z/formal-paired-run"
DATASETS = ["deep100m", "gist1m", "sift100m", "text2image10m"]
LABELS = ["Deep100M", "GIST1M", "SIFT100M", "Text2Image10M"]
spec = importlib.util.spec_from_file_location("high_recall_plot", REPO / "scripts/plot-high-recall-baseline.py")
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)
COLORS = base.COLORS


def load(root):
    records = {}
    status_files = list(root.glob("high-recall-formal*/pilot/status.json"))
    status_files.append(root / TEXT / "pilot/status.json")
    steps = {}
    for status_path in status_files:
        for item in json.loads(status_path.read_text()).get("steps", []):
            if item.get("state") == "completed" and "started_utc" in item and "finished_utc" in item:
                steps[item["label"], item["started_utc"], item["finished_utc"]] = item
    for dataset in DATASETS:
        origin = root / (TEXT if dataset == "text2image10m" else OLD)
        for rep in range(1, 4):
            hashes = set()
            for route in ["compute", "osd"]:
                directory = origin / "pilot/cases" / dataset / f"rep-{rep}" / route
                row = {name: json.loads((directory / (name + ".json")).read_text())
                       for name in ["case", "update", "import", "query", "final-score", "checker"]}
                case, update = row["case"], row["update"]
                if (case["status"] != "completed" or update["failed_updates"] != 0
                        or not update["complete_stage_breakdown_valid"]
                        or row["checker"]["status"] != "pass"
                        or row["final-score"]["recall_at_k"] < 0.90
                        or update["distance_microbatch"] or update["frontier_window"] != 1):
                    raise ValueError(f"Unqualified baseline case: {directory}")
                hashes.add(case["frozen_graph"]["cache_sha256"])
                start, end = [datetime.fromisoformat(case[k]) for k in ["started_utc", "ended_utc"]]
                matched = [item for item in steps.values()
                           if item["label"].startswith(case["label"] + "-")
                           and datetime.fromisoformat(item["started_utc"]) >= start
                           and datetime.fromisoformat(item["finished_utc"]) <= end]
                row["launcher_steps"] = {item["label"][len(case["label"]) + 1:]: item for item in matched}
                required = {"import", "update", "active-gt", "query", "recall", "checker"}
                if set(row["launcher_steps"]) != required:
                    raise ValueError(f"Missing or ambiguous launcher timings: {directory}")
                records.setdefault((dataset, route), []).append(row)
            if len(hashes) != 1:
                raise ValueError("Paired routes must share a frozen graph")
    return records


def avg(records, key, part="update"):
    return statistics.mean(r[part][key] for r in records)


def stage(records, key, top=False):
    seconds = sum((r["update"] if top else r["update"]["stage_profile"])[key] for r in records)
    return seconds * 1000 / sum(r["update"]["vectors_processed"] for r in records)


def save(fig, output, name, note):
    fig.text(0.02, 0.02, note + "\n数据来自 11 月 26 日完成的 Deep、GIST、SIFT 正式配对和随后完成的 Text 重测。",
             fontsize=8.5, color="#526171", va="bottom")
    fig.savefig(output / (name + ".png"), dpi=180, bbox_inches="tight")
    plt.close(fig)


def recall(records, root, output):
    fig, ax = plt.subplots(figsize=(12, 6.7))
    fig.subplots_adjust(left=0.25, right=0.86, top=0.80, bottom=0.21)
    fig.suptitle("四数据集终态远端 Recall@10", fontsize=18, y=0.98)
    labels = ["Deep100M · M16", "GIST1M · M16", "SIFT100M · M16", "Text2Image10M · M32", "历史 Text · M16（低于门槛）"]
    for route, shift, marker, name in [("compute", -0.14, "o", "Compute"), ("osd", 0.14, "s", "OSD")]:
        samples = [[r["final-score"]["recall_at_k"] for r in records[d, route]] for d in DATASETS]
        samples.append([json.loads((root / OLD / "pilot/cases/text2image10m" / f"rep-{rep}" / route / "final-score.json").read_text())["recall_at_k"] for rep in range(1, 4)])
        for i, values in enumerate(samples):
            color = COLORS[route] if i < 4 else "#B77C37"
            y = i + shift
            ax.plot([min(values), max(values)], [y, y], color=color, linewidth=2)
            ax.scatter(values, [y] * 3, color=color, marker=marker, s=30, alpha=0.55)
            mean = statistics.mean(values)
            ax.scatter([mean], [y], color=color, marker=marker, s=65, label=name if i == 0 else None)
            ax.text(1.015, y, f"{mean:.4f}", va="center", fontsize=10)
    ax.axvline(0.90, color="#AC4C46", linewidth=1.2, linestyle="--")
    ax.text(0.895, -0.48, "门槛 0.90", ha="right", color="#AC4C46", fontsize=10)
    ax.axhline(3.5, color="#C5CCD2", linewidth=0.8)
    ax.set_xlim(0.50, 1.0)
    ax.set_ylim(4.55, -0.65)
    ax.set_yticks(range(5), labels)
    base.style(ax, "更新后有效标签 Recall@10（大点为三轮均值）")
    ax.legend(loc="lower left", bbox_to_anchor=(0, 1.02), frameon=False, ncol=2)
    save(fig, output, "01-recall",
         "根据更新后的远端查询和精确有效标签真值评分。横轴从 0.50 起，连线覆盖三轮结果的范围。\n"
         "新配置 Text 使用 M32 / efConstruction400 / efUpdate=efQuery2048。其余三组正式结果用 M16。")


def performance(records, output):
    fig, axes = plt.subplots(1, 3, figsize=(15.8, 6.1))
    fig.subplots_adjust(left=0.13, right=0.97, top=0.79, bottom=0.22, wspace=0.33)
    fig.suptitle("OSD 相对 Compute 的延迟与吞吐变化", fontsize=18, y=0.98)
    keys = ["avg_update_latency_ms", "p99_update_latency_ms", "throughput_updates_per_sec"]
    titles = ["平均延迟（负值更好）", "P99（负值更好）", "吞吐（正值更好）"]
    for ax, key, title in zip(axes, keys, titles):
        values = []
        for dataset in DATASETS:
            control, osd = [avg(records[dataset, route], key) for route in ["compute", "osd"]]
            values.append((osd / control - 1) * 100)
        ax.barh(range(4), values, 0.55, color=COLORS["osd"])
        for i, value in enumerate(values):
            ax.text(value + (-0.65 if value < 0 else 0.65), i, f"{value:+.2f}%", va="center",
                    ha="right" if value < 0 else "left", fontsize=11)
        ax.axvline(0, color="#647382", linewidth=0.8)
        ax.set_yticks(range(4), LABELS if ax is axes[0] else [""] * 4)
        ax.invert_yaxis()
        ax.set_xlim((-40, 0) if key != keys[-1] else (0, 53))
        ax.set_title(title, pad=17, fontsize=12)
        base.style(ax, "相对同数据集 Compute（%）")
    save(fig, output, "02-paired-performance",
         "变化率按两条路线各自的三轮均值计算。P99 均值由三轮各自的 P99 求得。\n"
         "每个数据集有三组配对。每对两条路线使用同一份冻结图和相同参数。")


def distance(records, output):
    fig, axes = plt.subplots(2, 1, figsize=(12.8, 8.4))
    fig.subplots_adjust(left=0.17, right=0.82, top=0.85, bottom=0.17, hspace=0.62)
    fig.suptitle("距离访问占 OSD 更新耗时九成以上", fontsize=17, y=0.98)
    names = ["距离访问", "图搜索控制", "邻接 patch", "其他"]
    colors = [COLORS[k] for k in ["osd", "search", "patch", "other"]]
    dkeys = ["distance_roundtrip_queue_seconds", "distance_payload_read_seconds", "distance_vector_ref_seconds", "distance_compute_seconds", "distance_cls_unaccounted_seconds"]
    dnames = ["系统往返 / 排队残差", "payload 读取", "VectorRef 读取", "OSD 算距", "CLS 未细分"]
    dcolors = [COLORS[k] for k in ["rtt", "payload", "ref", "math", "other"]]
    for i, dataset in enumerate(DATASETS):
        data = records[dataset, "osd"]
        total = stage(data, "complete_update_seconds", True)
        dist = stage(data, "remote_distance_seconds")
        vals = [dist, stage(data, "full_graph_search_exclusive_seconds"), stage(data, "adjacency_patch_exclusive_seconds")]
        vals.append(total - sum(vals))
        left = 0
        for j, (value, color) in enumerate(zip(vals, colors)):
            pct = value / total * 100
            axes[0].barh(i, pct, 0.53, left=left, color=color, label=names[j] if i == 0 else None)
            if j == 0:
                axes[0].text(pct / 2, i, f"距离 {pct:.1f}%", ha="center", va="center", color="white", fontsize=10)
            left += pct
        axes[0].text(102, i, f"完整更新 {total / 1000:.2f} s", va="center", fontsize=9)
        left = 0
        for j, (key, color) in enumerate(zip(dkeys, dcolors)):
            pct = stage(data, key) / dist * 100
            axes[1].barh(i, pct, 0.53, left=left, color=color, label=dnames[j] if i == 0 else None)
            if j < 2:
                axes[1].text(left + pct / 2, i, f"{pct:.1f}%", ha="center", va="center", color="white", fontsize=10)
            left += pct
        pure = stage(data, "distance_compute_seconds")
        axes[1].text(102, i, f"算距 {pure:.2f} ms\n占距离 {pure / dist * 100:.2f}%", va="center", fontsize=9)
    for ax in axes:
        ax.set_yticks(range(4), LABELS)
        ax.invert_yaxis()
        ax.set_xlim(0, 100)
        ax.legend(loc="lower left", bbox_to_anchor=(0, 1.02), ncol=3, frameon=False, fontsize=9)
    base.style(axes[0], "占完整更新耗时（%）")
    base.style(axes[1], "占 OSD 距离阶段（%）")
    save(fig, output, "03-distance-breakdown",
         "阶段耗时按成功更新数归一化。完整更新取 complete_update_seconds，其他包含写入、标签操作与计时残差。\n"
         "CLS 外残差包含网络、队列和客户端调用等开销。向量读取计时涵盖缓存和设备路径。")


def case_wall(records, output):
    fig, ax = plt.subplots(figsize=(13, 7.8))
    fig.subplots_adjust(left=0.21, right=0.94, top=0.83, bottom=0.22)
    fig.suptitle("各数据集导入、更新与验收耗时", fontsize=17, y=0.98)
    names = ["导入", "在线更新", "终态远端查询", "active GT 与评分", "索引检查", "步骤间等待 / 编排"]
    colors = ["#8395A6", COLORS["osd"], "#7E78B5", "#8CB4A2", "#D2923F", "#CBBEB0"]
    rows = [(d, route) for d in DATASETS for route in ["compute", "osd"]]
    for i, (dataset, route) in enumerate(rows):
        cases = records[dataset, route]
        walls = [(datetime.fromisoformat(r["case"]["ended_utc"]) - datetime.fromisoformat(r["case"]["started_utc"])).total_seconds() for r in cases]
        total = statistics.mean(walls) / 3600
        values = [statistics.mean(r["launcher_steps"][part]["seconds"] for r in cases) / 3600
                  for part in ["import", "update", "query"]]
        values.append(statistics.mean(sum(r["launcher_steps"][part]["seconds"] for part in ["active-gt", "recall"])
                                      for r in cases) / 3600)
        values.append(statistics.mean(r["launcher_steps"]["checker"]["seconds"] for r in cases) / 3600)
        values.append(total - sum(values))
        if values[-1] < 0:
            raise ValueError("Launcher step time exceeds measured case wall time")
        left = 0
        for j, (value, color) in enumerate(zip(values, colors)):
            ax.barh(i, value, 0.62, left=left, color=color, label=names[j] if i == 0 else None)
            if value > 0.45:
                ax.text(left + value / 2, i, f"{value:.2f}", ha="center", va="center", color="white" if j < 3 else "#384754", fontsize=9)
            left += value
        ax.text(total + 0.07, i, f"{total:.2f} h", va="center", fontsize=10)
    ax.set_yticks(range(8), [LABELS[DATASETS.index(d)] + "  " + ("Compute" if route == "compute" else "OSD") for d, route in rows])
    ax.invert_yaxis()
    ax.set_xlim(0, 10)
    base.style(ax, "每 case 的三轮平均实际墙钟（小时）")
    ax.legend(loc="lower left", bbox_to_anchor=(0, 1.02), ncol=3, frameon=False, fontsize=10)
    first_deep = records["deep100m", "compute"][0]
    gap = (datetime.fromisoformat(first_deep["launcher_steps"]["update"]["started_utc"]) -
           datetime.fromisoformat(first_deep["launcher_steps"]["import"]["finished_utc"])).total_seconds()
    save(fig, output, "04-case-wall-time",
         "每条柱为 case.json 起止墙钟的三轮平均值。各段来自同一 case 的 START 与 DONE。\n"
         "各步骤之外的时间包含后台构图等待和运行器开销。\n"
         f"Deep Compute 第 1 轮约 7.65 h，导入后到更新前等待 {gap:.3f} s（{gap / 3600:.2f} h）。三轮均值计入这段等待。")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--results-dir", type=Path, default=REPO / "results")
    p.add_argument("--output-dir", type=Path, default=REPO / "docs/figures/high-recall-four-dataset-baseline")
    p.add_argument("--font", type=Path)
    args = p.parse_args()
    base.configure_font(args.font)
    records = load(args.results_dir)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    recall(records, args.results_dir, args.output_dir)
    performance(records, args.output_dir)
    distance(records, args.output_dir)
    case_wall(records, args.output_dir)
    print("Rendered four PNG figures from 24 qualified cases; old Text is recall context only.")


if __name__ == "__main__":
    main()

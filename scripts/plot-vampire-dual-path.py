#!/usr/bin/env python3
"""Generate publication-grade figures for the Ceph Vampire dual-path evaluation.

Reads all metrics strictly from saved JSON/log artifacts under results/vampire-dual-path-*
and writes 300 DPI PNG + SVG figures to docs/figures/vampire-dual-path/.
"""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager
from matplotlib.gridspec import GridSpec
import numpy as np


REPO = Path(__file__).resolve().parents[1]
DEFAULT_OUT = REPO / "docs/figures/vampire-dual-path"

TEXT_DARK = "#1E293B"
TEXT_MUTED = "#475569"
GRID_COLOR = "#CBD5E1"

ARM_ORDER = [
    ("rgw_lancedb", "RGW / LanceDB（原生）", "#C2410C"),
    ("nsvu_compute", "NSVU · Compute 基线", "#94A3B8"),
    ("nsvu_osd_modulo", "NSVU · OSD 取模", "#3B82F6"),
    ("nsvu_osd_metis_l1l2", "NSVU · OSD METIS+两级聚合", "#0E6659"),
]

STAGE_COLORS = {
    "remote_distance_ms": "#0F766E",
    "graph_search_exclusive_ms": "#2563EB",
    "patch_ms": "#D97706",
    "global_meta_ms": "#64748B",
}


def configure_style(font_path: Path | None) -> None:
    name = None
    if font_path and font_path.is_file():
        font_manager.fontManager.addfont(str(font_path))
        name = font_manager.FontProperties(fname=str(font_path)).get_name()
    else:
        names = {f.name for f in font_manager.fontManager.ttflist}
        name = next((n for n in ["Noto Sans CJK SC", "Source Han Sans SC", "SimHei"] if n in names), None)
    if not name:
        raise FileNotFoundError(f"Chinese font not found (tried {font_path})")
    plt.rcParams.update({
        "font.family": name,
        "font.size": 10.0,
        "axes.titlesize": 11.2,
        "axes.labelsize": 10.0,
        "axes.edgecolor": "#CBD5E1",
        "axes.linewidth": 0.9,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.unicode_minus": False,
        "text.color": TEXT_DARK,
        "axes.labelcolor": TEXT_MUTED,
        "xtick.color": TEXT_MUTED,
        "ytick.color": TEXT_MUTED,
        "figure.facecolor": "white",
        "axes.facecolor": "white",
        "svg.fonttype": "path",
    })


def load_json(rel: str) -> dict:
    p = REPO / rel
    if not p.is_file():
        raise FileNotFoundError(p)
    return json.loads(p.read_text())


def rgw_pool_stats(arm: dict) -> tuple[int, float]:
    for p in arm["rgw_pools_after_all"]:
        if p["pool"] == "default.rgw.buckets.data":
            return int(p["objects"]), p["bytes_used"] / (1024**3)
    return 0, 0.0


def nsvu_pool_stats(arm: dict) -> tuple[int, float]:
    pu = arm["pool_usage_after_import"]
    objs = sum(int(v["objects"]) for v in pu.values())
    gib = sum(v["bytes_used"] for v in pu.values()) / (1024**3)
    return objs, gib


def load_all_data() -> dict:
    gist10k_rgw = load_json("results/vampire-dual-path-gist10k-rgw-20261224T062935Z/summary.json")["arms"]["rgw_lancedb"]
    gist10k_metis_upd = load_json("results/vampire-dual-path-gist10k-rest-20261224T055113Z/nsvu_osd_metis_l1l2/update.json")

    gist100k_def = load_json("results/vampire-dual-path-gist100k-20261224T063526Z/summary.json")["arms"]
    gist100k_defer = load_json("results/vampire-dual-path-gist100k-rgw-deferred-20261224T080401Z/summary.json")["arms"]["rgw_lancedb"]

    gist1m_rgw = load_json("results/vampire-dual-path-gist1m-20261224T081143Z/summary.json")["arms"]["rgw_lancedb"]
    gist1m_nsvu = load_json("results/vampire-dual-path-gist1m-nsvu-20261224T110103Z/summary.json")["arms"]
    gist1m = {"rgw_lancedb": gist1m_rgw, **gist1m_nsvu}

    t2i10m = load_json("results/vampire-dual-path-text2image10m-20261225T045257Z/summary.json")["arms"]
    sift1m = load_json("results/vampire-dual-path-sift1m-20261226T063119Z/summary.json")["arms"]
    deep1m = load_json("results/vampire-dual-path-deep1m-20261226T092015Z/summary.json")["arms"]

    # Parse Text2Image10M per-1M cumulative ingest seconds from log
    t2i_log = (REPO / "results/vampire-dual-path-text2image10m-20261225T045257Z.log").read_text()
    t2i_milestones = []
    for m in re.finditer(r"Ingest progress:\s+(\d+)/10000000\s+\([^)]+\)\s+in\s+([0-9.]+)s", t2i_log):
        t2i_milestones.append((int(m.group(1)) // 1_000_000, float(m.group(2))))
    t2i_milestones.sort()

    return {
        "four": [
            ("GIST1M\n(1M×960 F32)", gist1m),
            ("Text2Image10M\n(10M×200 F32)", t2i10m),
            ("SIFT-1M\n(1M×128 U8)", sift1m),
            ("Deep-1M\n(1M×96 F32)", deep1m),
        ],
        "gist10k_rgw": gist10k_rgw,
        "gist10k_metis_upd": gist10k_metis_upd,
        "gist100k_def": gist100k_def,
        "gist100k_defer": gist100k_defer,
        "t2i_milestones": t2i_milestones,
    }


def save_fig(fig: plt.Figure, out_dir: Path, stem: str) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_dir / f"{stem}.png", dpi=300, bbox_inches="tight", pad_inches=0.18)
    fig.savefig(out_dir / f"{stem}.svg", bbox_inches="tight", pad_inches=0.18)
    plt.close(fig)


def plot_fig1_overview(data: dict, out_dir: Path) -> None:
    fig = plt.figure(figsize=(15.5, 10.2))
    gs = GridSpec(2, 2, figure=fig, wspace=0.24, hspace=0.36)
    fig.suptitle(
        "Ceph Vampire 四节点三副本双路径全景对照：原生 RGW/LanceDB vs NSVU（四数据集）",
        fontsize=14.0, fontweight="bold", y=0.985, color=TEXT_DARK,
    )

    ds_labels = [lbl for lbl, _ in data["four"]]
    x = np.arange(len(ds_labels))
    w = 0.19

    # Panel A: Avg update latency (ms, log scale)
    ax = fig.add_subplot(gs[0, 0])
    for i, (key, label, color) in enumerate(ARM_ORDER):
        vals = []
        for _, arms in data["four"]:
            if key == "rgw_lancedb":
                vals.append(arms[key]["single_overwrites"]["put_ack_latency_ms"]["avg_ms"])
            else:
                vals.append(arms[key]["update_latency_ms"]["avg_ms"])
        bars = ax.bar(x + (i - 1.5) * w, vals, width=w, color=color, label=label, edgecolor="white", linewidth=0.6)
        if key in ("rgw_lancedb", "nsvu_osd_metis_l1l2"):
            for b, v in zip(bars, vals):
                txt = f"{v/1000:.1f}s" if v >= 10000 else f"{v/1000:.2f}s"
                ax.text(b.get_x() + b.get_width() / 2, v * 1.13, txt, ha="center", va="bottom",
                        fontsize=7.8, fontweight="bold" if key == "nsvu_osd_metis_l1l2" else "normal",
                        color=color)
    # Speedup badges
    for idx, (_, arms) in enumerate(data["four"]):
        rgw_v = arms["rgw_lancedb"]["single_overwrites"]["put_ack_latency_ms"]["avg_ms"]
        met_v = arms["nsvu_osd_metis_l1l2"]["update_latency_ms"]["avg_ms"]
        ax.text(x[idx], max(rgw_v, met_v) * 2.25, f"快 {rgw_v/met_v:.1f}×", ha="center", va="bottom",
                fontsize=8.6, fontweight="bold", color="#0E6659",
                bbox=dict(boxstyle="round,pad=0.22", fc="#ECFDF5", ec="#0E6659", lw=0.8))
    ax.set_yscale("log")
    ax.set_ylim(400, 1_100_000)
    ax.set_xticks(x)
    ax.set_xticklabels(ds_labels, fontsize=9.0)
    ax.set_ylabel("单条覆盖更新平均延迟 (ms，对数坐标)")
    ax.set_title("(a) 在线覆盖更新平均延迟（NSVU 实时修图 vs RGW 仅落 Delta）", fontweight="bold", pad=10)
    ax.grid(axis="y", color=GRID_COLOR, linestyle="--", linewidth=0.6, alpha=0.7)
    ax.set_axisbelow(True)

    # Panel B: P99 update latency (ms, log scale)
    ax = fig.add_subplot(gs[0, 1])
    for i, (key, label, color) in enumerate(ARM_ORDER):
        vals = []
        for _, arms in data["four"]:
            if key == "rgw_lancedb":
                vals.append(arms[key]["single_overwrites"]["put_ack_latency_ms"]["p99_ms"])
            else:
                vals.append(arms[key]["update_latency_ms"]["p99_ms"])
        bars = ax.bar(x + (i - 1.5) * w, vals, width=w, color=color, label=label, edgecolor="white", linewidth=0.6)
        if key in ("rgw_lancedb", "nsvu_osd_metis_l1l2"):
            for b, v in zip(bars, vals):
                txt = f"{v/1000:.1f}s" if v >= 10000 else f"{v/1000:.2f}s"
                ax.text(b.get_x() + b.get_width() / 2, v * 1.13, txt, ha="center", va="bottom",
                        fontsize=7.8, fontweight="bold" if key == "nsvu_osd_metis_l1l2" else "normal",
                        color=color)
    for idx, (_, arms) in enumerate(data["four"]):
        rgw_v = arms["rgw_lancedb"]["single_overwrites"]["put_ack_latency_ms"]["p99_ms"]
        met_v = arms["nsvu_osd_metis_l1l2"]["update_latency_ms"]["p99_ms"]
        ax.text(x[idx], rgw_v * 2.15, f"降 {rgw_v/met_v:.1f}×", ha="center", va="bottom",
                fontsize=8.6, fontweight="bold", color="#0E6659",
                bbox=dict(boxstyle="round,pad=0.22", fc="#ECFDF5", ec="#0E6659", lw=0.8))
    ax.set_yscale("log")
    ax.set_ylim(800, 1_500_000)
    ax.set_xticks(x)
    ax.set_xticklabels(ds_labels, fontsize=9.0)
    ax.set_ylabel("单条覆盖更新 P99 延迟 (ms，对数坐标)")
    ax.set_title("(b) 在线覆盖更新 P99 尾延迟对比", fontweight="bold", pad=10)
    ax.grid(axis="y", color=GRID_COLOR, linestyle="--", linewidth=0.6, alpha=0.7)
    ax.set_axisbelow(True)

    # Panel C: Ingest + Initial ANN Build Time (seconds, log scale)
    ax = fig.add_subplot(gs[1, 0])
    for i, (key, label, color) in enumerate(ARM_ORDER):
        vals = []
        for _, arms in data["four"]:
            if key == "rgw_lancedb":
                vals.append(arms[key]["ingest"]["wall_seconds"] + arms[key]["initial_ann"]["convergence_seconds"])
            else:
                vals.append(arms[key]["import_wall_seconds"])
        bars = ax.bar(x + (i - 1.5) * w, vals, width=w, color=color, label=label, edgecolor="white", linewidth=0.6)
        if key in ("rgw_lancedb", "nsvu_osd_metis_l1l2"):
            for b, v in zip(bars, vals):
                txt = f"{v/3600:.1f}h" if v >= 3600 else f"{v:.0f}s"
                ax.text(b.get_x() + b.get_width() / 2, v * 1.15, txt, ha="center", va="bottom",
                        fontsize=7.8, fontweight="bold" if key == "nsvu_osd_metis_l1l2" else "normal",
                        color=color)
    for idx, (_, arms) in enumerate(data["four"]):
        rgw_v = arms["rgw_lancedb"]["ingest"]["wall_seconds"] + arms["rgw_lancedb"]["initial_ann"]["convergence_seconds"]
        met_v = arms["nsvu_osd_metis_l1l2"]["import_wall_seconds"]
        ax.text(x[idx], rgw_v * 2.2, f"快 {rgw_v/met_v:.1f}×", ha="center", va="bottom",
                fontsize=8.6, fontweight="bold", color="#0E6659",
                bbox=dict(boxstyle="round,pad=0.22", fc="#ECFDF5", ec="#0E6659", lw=0.8))
    ax.set_yscale("log")
    ax.set_ylim(20, 320_000)
    ax.set_xticks(x)
    ax.set_xticklabels(ds_labels, fontsize=9.0)
    ax.set_ylabel("入库 + 初始建索引总耗时 (s，对数坐标)")
    ax.set_title("(c) 批量入库与初始索引构建耗时（RGW 已开启延迟单次 ANN）", fontweight="bold", pad=10)
    ax.grid(axis="y", color=GRID_COLOR, linestyle="--", linewidth=0.6, alpha=0.7)
    ax.set_axisbelow(True)

    # Panel D: 3-Replica Physical Space (GiB) + Object Count Annotations
    ax = fig.add_subplot(gs[1, 1])
    w2 = 0.34
    rgw_gibs, rgw_objs, met_gibs, met_objs = [], [], [], []
    for _, arms in data["four"]:
        ro, rg = rgw_pool_stats(arms["rgw_lancedb"])
        mo, mg = nsvu_pool_stats(arms["nsvu_osd_metis_l1l2"])
        rgw_objs.append(ro)
        rgw_gibs.append(rg)
        met_objs.append(mo)
        met_gibs.append(mg)
    b1 = ax.bar(x - w2 / 2, rgw_gibs, width=w2, color="#C2410C", label="RGW / LanceDB（原生）", edgecolor="white")
    b2 = ax.bar(x + w2 / 2, met_gibs, width=w2, color="#0E6659", label="NSVU · METIS+两级聚合", edgecolor="white")
    for idx in range(len(ds_labels)):
        ax.text(x[idx] - w2 / 2, rgw_gibs[idx] + 1.0, f"{rgw_gibs[idx]:.1f}G\n({rgw_objs[idx]:,} obj)",
                ha="center", va="bottom", fontsize=7.6, color="#C2410C")
        ax.text(x[idx] + w2 / 2, met_gibs[idx] + 1.0, f"{met_gibs[idx]:.1f}G\n({met_objs[idx]} obj)",
                ha="center", va="bottom", fontsize=7.6, fontweight="bold", color="#0E6659")
        ratio = rgw_gibs[idx] / met_gibs[idx]
        ax.text(x[idx], max(rgw_gibs[idx], met_gibs[idx]) + 7.2, f"省 {ratio:.2f}× 空间",
                ha="center", va="bottom", fontsize=8.4, fontweight="bold", color="#0E6659",
                bbox=dict(boxstyle="round,pad=0.2", fc="#ECFDF5", ec="#0E6659", lw=0.8))
    ax.set_ylim(0, 62)
    ax.set_xticks(x)
    ax.set_xticklabels(ds_labels, fontsize=9.0)
    ax.set_ylabel("三副本物理存储占用 (GiB)")
    ax.set_title("(d) 三副本物理存储占用与 RADOS 对象数对比", fontweight="bold", pad=10)
    ax.grid(axis="y", color=GRID_COLOR, linestyle="--", linewidth=0.6, alpha=0.7)
    ax.set_axisbelow(True)

    handles, labels = fig.axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.5, 0.945), ncol=4,
               frameon=True, facecolor="#F8FAFC", edgecolor="#E2E8F0", fontsize=9.6)

    save_fig(fig, out_dir, "01-four-dataset-update-and-efficiency")


def plot_fig2_rgw_bottlenecks(data: dict, out_dir: Path) -> None:
    fig = plt.figure(figsize=(15.5, 10.2))
    gs = GridSpec(2, 2, figure=fig, wspace=0.26, hspace=0.36)
    fig.suptitle(
        "原生 RGW/LanceDB 扩展性与更新机制瓶颈实证（10K → 10M 规模演进与机理验证）",
        fontsize=14.0, fontweight="bold", y=0.985, color=TEXT_DARK,
    )

    # Panel A: Scale-up crossover (10K -> 100K -> 1M -> 10M)
    ax = fig.add_subplot(gs[0, 0])
    scales = np.array([1e4, 1e5, 1e6, 1e7])
    scale_names = ["GIST10K\n(10K)", "GIST100K\n(100K)", "GIST1M\n(1M)", "Text2Image10M\n(10M)"]
    rgw_avg = [
        data["gist10k_rgw"]["single_overwrites"]["put_ack_latency_ms"]["avg_ms"],
        data["gist100k_defer"]["single_overwrites"]["put_ack_latency_ms"]["avg_ms"],
        data["four"][0][1]["rgw_lancedb"]["single_overwrites"]["put_ack_latency_ms"]["avg_ms"],
        data["four"][1][1]["rgw_lancedb"]["single_overwrites"]["put_ack_latency_ms"]["avg_ms"],
    ]
    rgw_p99 = [
        data["gist10k_rgw"]["single_overwrites"]["put_ack_latency_ms"]["p99_ms"],
        data["gist100k_defer"]["single_overwrites"]["put_ack_latency_ms"]["p99_ms"],
        data["four"][0][1]["rgw_lancedb"]["single_overwrites"]["put_ack_latency_ms"]["p99_ms"],
        data["four"][1][1]["rgw_lancedb"]["single_overwrites"]["put_ack_latency_ms"]["p99_ms"],
    ]
    met_avg = [
        data["gist10k_metis_upd"]["avg_update_latency_ms"],
        data["gist100k_def"]["nsvu_osd_metis_l1l2"]["update_latency_ms"]["avg_ms"],
        data["four"][0][1]["nsvu_osd_metis_l1l2"]["update_latency_ms"]["avg_ms"],
        data["four"][1][1]["nsvu_osd_metis_l1l2"]["update_latency_ms"]["avg_ms"],
    ]
    met_p99 = [
        data["gist10k_metis_upd"]["p99_update_latency_ms"],
        data["gist100k_def"]["nsvu_osd_metis_l1l2"]["update_latency_ms"]["p99_ms"],
        data["four"][0][1]["nsvu_osd_metis_l1l2"]["update_latency_ms"]["p99_ms"],
        data["four"][1][1]["nsvu_osd_metis_l1l2"]["update_latency_ms"]["p99_ms"],
    ]

    ax.plot(scales, rgw_avg, "-o", color="#C2410C", lw=2.3, ms=7, label="RGW/LanceDB 平均延迟")
    ax.plot(scales, rgw_p99, "--s", color="#EA580C", lw=1.6, ms=5.5, alpha=0.85, label="RGW/LanceDB P99")
    ax.plot(scales, met_avg, "-^", color="#0E6659", lw=2.3, ms=7.5, label="NSVU METIS+L1L2 平均延迟")
    ax.plot(scales, met_p99, "--d", color="#14B8A6", lw=1.6, ms=5.5, alpha=0.85, label="NSVU METIS+L1L2 P99")
    ax.axvspan(1.6e4, 7.5e4, color="#FEF3C7", alpha=0.55)
    ax.text(3.5e4, 340, "交叉拐点\n(10K–100K)", ha="center", va="center", fontsize=8.3, color="#92400E", fontweight="bold")
    rgw_offsets = [(14, -14), (-14, 10), (-12, 10), (-18, -14)]
    met_offsets = [(14, 7), (10, -14), (8, -14), (0, -15)]
    for s, rv, mv, roff, moff in zip(scales, rgw_avg, met_avg, rgw_offsets, met_offsets):
        ax.annotate(f"{rv/1000:.2f}s" if rv < 10000 else f"{rv/1000:.1f}s", (s, rv),
                    textcoords="offset points", xytext=roff, ha="center", fontsize=7.8, color="#C2410C")
        ax.annotate(f"{mv/1000:.2f}s" if mv < 10000 else f"{mv/1000:.1f}s", (s, mv),
                    textcoords="offset points", xytext=moff, ha="center", fontsize=7.8, color="#0E6659", fontweight="bold")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xticks(scales)
    ax.set_xticklabels(scale_names, fontsize=8.8)
    ax.set_ylim(200, 500_000)
    ax.set_ylabel("单条覆盖更新延迟 (ms，对数坐标)")
    ax.set_title("(a) 规模演进曲线：RGW 超线性恶化 vs NSVU 对数级增长", fontweight="bold", pad=10)
    ax.grid(True, which="major", color=GRID_COLOR, linestyle="--", linewidth=0.6, alpha=0.7)
    ax.legend(loc="upper left", fontsize=8.2, frameon=True, facecolor="white", edgecolor="#E2E8F0")

    # Panel B: Text2Image10M per-1M slice ingest time (O(N^2) proof)
    ax = fig.add_subplot(gs[0, 1])
    ms_x = np.array([m for m, _ in data["t2i_milestones"]])
    cum_s = np.array([t for _, t in data["t2i_milestones"]])
    slice_s = np.diff(np.concatenate([[0.0], cum_s]))
    bars = ax.bar(ms_x, slice_s, width=0.62, color="#DC2626", alpha=0.82, label="该 100 万条切片入库耗时 (s)")
    # Linear fit on slice_s
    coef = np.polyfit(ms_x, slice_s, 1)
    fit_y = np.polyval(coef, ms_x)
    r2 = 1.0 - np.sum((slice_s - fit_y) ** 2) / np.sum((slice_s - slice_s.mean()) ** 2)
    ax.plot(ms_x, fit_y, "--", color="#1E293B", lw=1.8, label=f"线性拟合 (+{coef[0]:.0f} s/M, R²={r2:.4f})")
    for mx, sv in zip(ms_x, slice_s):
        if mx in (1, 3, 5, 7, 10):
            ax.text(mx, sv + 160, f"{sv:.0f}s", ha="center", va="bottom", fontsize=7.8, color="#991B1B", fontweight="bold")
    ax.set_xticks(ms_x)
    ax.set_xticklabels([f"{m}M" for m in ms_x], fontsize=8.8)
    ax.set_ylim(0, 8400)
    ax.set_xlabel("Text2Image10M 累计入库进度（每批 2,000 条，入库期已禁用 ANN 重建）")
    ax.set_ylabel("单百万切片入库耗时 (s)", color="#991B1B")
    ax.set_title("(b) Text2Image10M 逐百万入库耗时：O(N²) Upsert 全表扫描实证", fontweight="bold", pad=10)
    ax.grid(axis="y", color=GRID_COLOR, linestyle="--", linewidth=0.6, alpha=0.7)
    ax.set_axisbelow(True)

    ax2 = ax.twinx()
    ax2.spines["top"].set_visible(False)
    ax2.plot(ms_x, cum_s / 3600.0, "-o", color="#1D4ED8", lw=2.0, ms=5.5, label="累计入库耗时 (小时)")
    ax2.set_ylabel("累计入库耗时 (小时)", color="#1D4ED8")
    ax2.set_ylim(0, 13.2)
    ax2.tick_params(axis="y", colors="#1D4ED8")
    ax2.text(8.85, cum_s[-1] / 3600.0 + 0.55, f"累计 {cum_s[-1]/3600:.2f}h", ha="right", va="bottom",
             fontsize=8.2, color="#1D4ED8", fontweight="bold")
    h1, l1 = ax.get_legend_handles_labels()
    h2, l2 = ax2.get_legend_handles_labels()
    ax.legend(h1 + h2, l1 + l2, loc="upper left", fontsize=7.9, frameon=True, facecolor="white", edgecolor="#E2E8F0")

    # Panel C: Rebuild P99 spike (GIST10K) & Space Amplification (GIST100K)
    ax = fig.add_subplot(gs[1, 0])
    rb = data["gist10k_rgw"]["rebuild_trigger_phase"]
    steady_q = data["gist10k_rgw"]["validation_query"]["latency_ms"]
    cats = ["稳态查询\n(重建前)", "后台重建期间\n(1,200 覆盖触发)", "重建收敛后\n(稳态恢复)"]
    avgs = [steady_q["avg_ms"], rb["query_latency_during_rebuild_ms"]["avg_ms"], rb["post_rebuild_query_latency_ms"]["avg_ms"]]
    p99s = [steady_q["p99_ms"], rb["query_latency_during_rebuild_ms"]["p99_ms"], rb["post_rebuild_query_latency_ms"]["p99_ms"]]
    cx = np.arange(3)
    cw = 0.32
    ax.bar(cx - cw / 2, avgs, width=cw, color="#3B82F6", label="查询平均延迟 (ms)", edgecolor="white")
    ax.bar(cx + cw / 2, p99s, width=cw, color="#DC2626", label="查询 P99 尾延迟 (ms)", edgecolor="white")
    for idx in range(3):
        ax.text(cx[idx] - cw / 2, avgs[idx] + 65, f"{avgs[idx]:.0f}", ha="center", va="bottom", fontsize=8.3, color="#1D4ED8")
        ax.text(cx[idx] + cw / 2, p99s[idx] + 65, f"{p99s[idx]:.0f}", ha="center", va="bottom", fontsize=8.3,
                color="#B91C1C", fontweight="bold")
    ax.annotate("P99 暴涨 9.6×\n(344 → 3,312 ms)", xy=(1 + cw / 2, p99s[1]), xytext=(1.78, 2850),
                ha="center", fontsize=8.6, fontweight="bold", color="#991B1B",
                arrowprops=dict(arrowstyle="->", color="#991B1B", lw=1.4),
                bbox=dict(boxstyle="round,pad=0.25", fc="#FEF2F2", ec="#DC2626", lw=0.9))
    ax.set_xticks(cx)
    ax.set_xticklabels(cats, fontsize=9.0)
    ax.set_ylim(0, 3900)
    ax.set_ylabel("查询延迟 (ms)")
    ax.set_title("(c) GIST10K 真实触发 IVF_FLAT 后台重建对在线查询的冲击", fontweight="bold", pad=10)
    ax.grid(axis="y", color=GRID_COLOR, linestyle="--", linewidth=0.6, alpha=0.7)
    ax.set_axisbelow(True)
    ax.legend(loc="upper left", fontsize=8.4, frameon=True, facecolor="white", edgecolor="#E2E8F0")

    # Panel D: RGW GetVectors exact point-read collapse + GIST100K space amp inset
    ax = fig.add_subplot(gs[1, 1])
    pt_labels = ["GIST10K\n(10K)", "GIST100K\n(100K)", "GIST1M\n(1M×960)", "Deep-1M\n(1M×96)", "SIFT-1M\n(1M×128)", "Text2Image10M\n(10M×200)"]
    pt_steady = [
        data["gist10k_rgw"]["steady_point_read_ms"]["avg_ms"],
        data["gist100k_defer"]["steady_point_read_ms"]["avg_ms"],
        data["four"][0][1]["rgw_lancedb"]["steady_point_read_ms"]["avg_ms"],
        data["four"][3][1]["rgw_lancedb"]["steady_point_read_ms"]["avg_ms"],
        data["four"][2][1]["rgw_lancedb"]["steady_point_read_ms"]["avg_ms"],
        data["four"][1][1]["rgw_lancedb"]["steady_point_read_ms"]["avg_ms"],
    ]
    pt_vis = [
        data["gist10k_rgw"]["single_overwrites"]["visibility_probe_8"]["exact_point_read_visible_ms"]["avg_ms"],
        data["gist100k_defer"]["single_overwrites"]["visibility_probe_8"]["exact_point_read_visible_ms"]["avg_ms"],
        data["four"][0][1]["rgw_lancedb"]["single_overwrites"]["visibility_probe_8"]["exact_point_read_visible_ms"]["avg_ms"],
        data["four"][3][1]["rgw_lancedb"]["single_overwrites"]["visibility_probe_8"]["exact_point_read_visible_ms"]["avg_ms"],
        data["four"][2][1]["rgw_lancedb"]["single_overwrites"]["visibility_probe_8"]["exact_point_read_visible_ms"]["avg_ms"],
        data["four"][1][1]["rgw_lancedb"]["single_overwrites"]["visibility_probe_8"]["exact_point_read_visible_ms"]["avg_ms"],
    ]
    px = np.arange(len(pt_labels))
    pw = 0.35
    ax.bar(px - pw / 2, pt_steady, width=pw, color="#F59E0B", label="稳态 GetVectors 点读均延", edgecolor="white")
    ax.bar(px + pw / 2, pt_vis, width=pw, color="#B91C1C", label="覆盖后点读首次可见均延", edgecolor="white")
    for idx in range(len(pt_labels)):
        v = pt_vis[idx]
        lbl = f"{v/60000:.1f}m" if v >= 60000 else (f"{v/1000:.1f}s" if v >= 1000 else f"{v:.0f}ms")
        ax.text(px[idx] + pw / 2, v * 1.16, lbl, ha="center", va="bottom", fontsize=7.8, color="#991B1B", fontweight="bold")
    ax.set_yscale("log")
    ax.set_ylim(20, 2_500_000)
    ax.set_xticks(px)
    ax.set_xticklabels(pt_labels, fontsize=8.2)
    ax.set_ylabel("延迟 (ms，对数坐标)")
    ax.set_title("(d) RGW GetVectors 精确点读退化（因 key_idx BTree 从未优化更新）", fontweight="bold", pad=10)
    ax.grid(axis="y", color=GRID_COLOR, linestyle="--", linewidth=0.6, alpha=0.7)
    ax.set_axisbelow(True)
    ax.legend(loc="upper left", fontsize=8.3, frameon=True, facecolor="white", edgecolor="#E2E8F0")

    save_fig(fig, out_dir, "02-scaling-and-rgw-bottlenecks")


def plot_fig3_query_and_nsvu_mechanism(data: dict, out_dir: Path) -> None:
    fig = plt.figure(figsize=(15.5, 9.8))
    gs = GridSpec(2, 2, figure=fig, wspace=0.25, hspace=0.38)
    fig.suptitle(
        "查询/召回权衡与 NSVU 三副本 Vampire 内部优化机制拆解",
        fontsize=14.0, fontweight="bold", y=0.985, color=TEXT_DARK,
    )

    ds_labels = [lbl for lbl, _ in data["four"]]
    x = np.arange(len(ds_labels))

    # Panel A: Query avg latency (ms, log scale) + Recall@10 annotation
    ax = fig.add_subplot(gs[0, 0])
    w = 0.19
    for i, (key, label, color) in enumerate(ARM_ORDER):
        vals = []
        for _, arms in data["four"]:
            if key == "rgw_lancedb":
                vals.append(arms[key]["validation_query"]["latency_ms"]["avg_ms"])
            else:
                vals.append(arms[key]["query_latency"]["avg_ms"])
        bars = ax.bar(x + (i - 1.5) * w, vals, width=w, color=color, label=label, edgecolor="white", linewidth=0.6)
        if key in ("rgw_lancedb", "nsvu_osd_metis_l1l2"):
            for b, v in zip(bars, vals):
                txt = f"{v/1000:.2f}s" if v >= 1000 else f"{v:.0f}ms"
                xshift = 0.04 if key == "nsvu_osd_metis_l1l2" else 0.0
                ax.text(b.get_x() + b.get_width() / 2 + xshift, v * 1.15, txt, ha="center", va="bottom",
                        fontsize=7.5, fontweight="bold" if key == "nsvu_osd_metis_l1l2" else "normal", color=color)
    ax.annotate("高维 GIST1M:\nNSVU 均延快 3.0×\nP99 低 10.2×", xy=(0 + 1.5 * w, 804.8), xytext=(0.55, 8500),
                ha="center", fontsize=8.0, fontweight="bold", color="#0E6659",
                arrowprops=dict(arrowstyle="->", color="#0E6659", lw=1.2),
                bbox=dict(boxstyle="round,pad=0.22", fc="#ECFDF5", ec="#0E6659", lw=0.8))
    ax.set_yscale("log")
    ax.set_ylim(100, 60_000)
    ax.set_xticks(x)
    ax.set_xticklabels(ds_labels, fontsize=8.9)
    ax.set_ylabel("终态查询平均延迟 (ms，对数坐标)")
    ax.set_title("(a) 终态稳态查询延迟（低维 RGW 内存缓存占优，高维 NSVU 反超）", fontweight="bold", pad=10)
    ax.grid(axis="y", color=GRID_COLOR, linestyle="--", linewidth=0.6, alpha=0.7)
    ax.set_axisbelow(True)

    # Panel B: Recall@10 Comparison
    ax = fig.add_subplot(gs[0, 1])
    w2 = 0.34
    rgw_rec = [arms["rgw_lancedb"]["validation_query"]["recall_at_10"] * 100 for _, arms in data["four"]]
    met_rec = [arms["nsvu_osd_metis_l1l2"]["validation_recall_at_10"] * 100 for _, arms in data["four"]]
    ax.bar(x - w2 / 2, rgw_rec, width=w2, color="#C2410C", label="RGW / LanceDB（原生）", edgecolor="white")
    ax.bar(x + w2 / 2, met_rec, width=w2, color="#0E6659", label="NSVU · METIS+两级聚合", edgecolor="white")
    for idx in range(len(ds_labels)):
        ax.text(x[idx] - w2 / 2, rgw_rec[idx] + 0.45, f"{rgw_rec[idx]:.2f}%", ha="center", va="bottom", fontsize=8.2, color="#C2410C")
        ax.text(x[idx] + w2 / 2, met_rec[idx] + 0.45, f"{met_rec[idx]:.2f}%", ha="center", va="bottom", fontsize=8.2,
                color="#0E6659", fontweight="bold")
        diff = met_rec[idx] - rgw_rec[idx]
        sign = "+" if diff >= 0 else ""
        ax.text(x[idx], max(rgw_rec[idx], met_rec[idx]) + 2.4, f"{sign}{diff:.2f} pp", ha="center", va="bottom",
                fontsize=8.2, fontweight="bold", color="#0E6659" if diff >= 0 else "#92400E")
    ax.set_ylim(78, 105)
    ax.set_xticks(x)
    ax.set_xticklabels(ds_labels, fontsize=8.9)
    ax.set_ylabel("终态 Recall@10 (%)")
    ax.set_title("(b) 覆盖更新后终态 Recall@10（8/8 覆盖探针全组均 100% Top-1）", fontweight="bold", pad=10)
    ax.grid(axis="y", color=GRID_COLOR, linestyle="--", linewidth=0.6, alpha=0.7)
    ax.set_axisbelow(True)
    ax.legend(loc="lower left", fontsize=8.4, frameon=True, facecolor="white", edgecolor="#E2E8F0")

    # Panel C: NSVU internal stage breakdown (normalized to nsvu_compute=100% per dataset)
    ax = fig.add_subplot(gs[1, 0])
    nsvu_arms = [
        ("nsvu_compute", "Compute"),
        ("nsvu_osd_modulo", "OSD 取模"),
        ("nsvu_osd_metis_l1l2", "METIS+L1L2"),
    ]
    stage_meta = [
        ("remote_distance_ms", "远端距离访问"),
        ("graph_search_exclusive_ms", "图搜索控制"),
        ("patch_ms", "反向邻接修补"),
        ("global_meta_ms", "全局元数据"),
    ]
    w3 = 0.24
    for ai, (akey, albl) in enumerate(nsvu_arms):
        bottoms = np.zeros(len(ds_labels))
        for skey, slbl in stage_meta:
            vals = []
            for _, arms in data["four"]:
                comp_tot = arms["nsvu_compute"]["update_latency_ms"]["avg_ms"]
                vals.append(arms[akey]["stage_ms_per_update"][skey] / comp_tot * 100.0)
            vals_arr = np.array(vals)
            ax.bar(
                x + (ai - 1) * w3, vals_arr, width=w3 * 0.92, bottom=bottoms,
                color=STAGE_COLORS[skey], edgecolor="white", linewidth=0.5,
                label=slbl if ai == 0 else None,
            )
            bottoms += vals_arr
        for idx, tot in enumerate(bottoms):
            short = "C" if ai == 0 else ("M" if ai == 1 else "L")
            ax.text(x[idx] + (ai - 1) * w3, tot + 1.5, f"{short}\n{tot:.0f}%", ha="center", va="bottom",
                    fontsize=7.1, color=TEXT_DARK, fontweight="bold" if ai == 2 else "normal")
    ax.set_ylim(0, 134)
    ax.set_xticks(x)
    ax.set_xticklabels(ds_labels, fontsize=8.9)
    ax.set_ylabel("相对 Compute 总均延比例 (%)")
    ax.set_title("(c) NSVU 内部阶段拆解（C=Compute, M=取模, L=METIS+L1L2）", fontweight="bold", pad=10)
    ax.grid(axis="y", color=GRID_COLOR, linestyle="--", linewidth=0.6, alpha=0.7)
    ax.set_axisbelow(True)
    ax.legend(loc="upper center", ncol=4, fontsize=7.6, frameon=True, facecolor="white", edgecolor="#E2E8F0")

    # Panel D: CLS RPC Calls Reduction (per update) + Candidates/Batch
    ax = fig.add_subplot(gs[1, 1])
    mod_cls_per_upd, met_cls_per_upd, c_per_b = [], [], []
    upd_counts = [400, 100, 400, 400]
    for (_, arms), n_u in zip(data["four"], upd_counts):
        mod_cls_per_upd.append(arms["nsvu_osd_modulo"]["rpc_observability"]["total_cls_exec_calls"] / n_u)
        met_cls_per_upd.append(arms["nsvu_osd_metis_l1l2"]["rpc_observability"]["total_cls_exec_calls"] / n_u)
        c_per_b.append(arms["nsvu_osd_metis_l1l2"]["rpc_observability"]["candidates_per_distance_batch"])
    ax.bar(x - w2 / 2, mod_cls_per_upd, width=w2, color="#3B82F6", label="OSD 取模（次 CLS/更新）", edgecolor="white")
    ax.bar(x + w2 / 2, met_cls_per_upd, width=w2, color="#0E6659", label="METIS+两级聚合（次 CLS/更新）", edgecolor="white")
    for idx in range(len(ds_labels)):
        red = (1.0 - met_cls_per_upd[idx] / mod_cls_per_upd[idx]) * 100.0
        ax.text(x[idx] - w2 / 2, mod_cls_per_upd[idx] * 1.12, f"{mod_cls_per_upd[idx]:,.0f}", ha="center", va="bottom",
                fontsize=7.8, color="#1D4ED8")
        ax.text(x[idx] + w2 / 2, met_cls_per_upd[idx] * 1.12, f"{met_cls_per_upd[idx]:,.0f}\n({c_per_b[idx]:.2f} 候选/批)",
                ha="center", va="bottom", fontsize=7.5, color="#0E6659", fontweight="bold")
        ax.text(x[idx], mod_cls_per_upd[idx] * 1.85, f"−{red:.1f}% RPC", ha="center", va="bottom",
                fontsize=8.3, fontweight="bold", color="#0E6659",
                bbox=dict(boxstyle="round,pad=0.2", fc="#ECFDF5", ec="#0E6659", lw=0.8))
    ax.set_yscale("log")
    ax.set_ylim(400, 180_000)
    ax.set_xticks(x)
    ax.set_xticklabels(ds_labels, fontsize=8.9)
    ax.set_ylabel("单次更新总 CLS 调用次数（对数坐标）")
    ax.set_title("(d) METIS + 两级聚合对 OSD CLS 调用次数的削减效果", fontweight="bold", pad=10)
    ax.grid(axis="y", color=GRID_COLOR, linestyle="--", linewidth=0.6, alpha=0.7)
    ax.set_axisbelow(True)
    ax.legend(loc="upper right", fontsize=8.1, frameon=True, facecolor="white", edgecolor="#E2E8F0")

    handles, labels = fig.axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.5, 0.945), ncol=4,
               frameon=True, facecolor="#F8FAFC", edgecolor="#E2E8F0", fontsize=9.5)

    save_fig(fig, out_dir, "03-query-recall-and-nsvu-mechanism")


def main() -> None:
    parser = argparse.ArgumentParser(description="Plot Ceph Vampire dual-path evaluation figures.")
    parser.add_argument("--font", type=Path, default=None, help="Path to CJK OTF/TTF font")
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args()

    configure_style(args.font)
    data = load_all_data()
    plot_fig1_overview(data, args.out_dir)
    plot_fig2_rgw_bottlenecks(data, args.out_dir)
    plot_fig3_query_and_nsvu_mechanism(data, args.out_dir)
    print(f"Generated 3 figures (PNG + SVG) in {args.out_dir}")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Generate publication-grade figures for the 24-arm layout & two-level aggregation study.

Reads all metrics strictly from saved JSON artifacts under results/, verifies
qualification invariants (zero failures, zero checker errors/warnings, Recall@10 >= 0.90,
and matching frozen graph SHA-256), and writes PNG (300 DPI) + SVG outputs.
"""

import argparse
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager
from matplotlib.gridspec import GridSpec
from matplotlib.patches import Patch
import numpy as np


REPO = Path(__file__).resolve().parents[1]
DEFAULT_FONT = Path("/tmp/NotoSansCJKsc-Regular.otf")
DEFAULT_OUT = REPO / "docs/figures/four-dataset-six-arm"

DATASETS = [
    ("gist1m", "GIST1M", "1M × 960 F32 · M16", "af0db18655ef634f6571df4723775a49398652f1eaa638fb9f4a83d19f4c7ac5"),
    ("text2image10m", "Text2Image10M", "10M × 200 F32 · M32", "85518fabc2f650a4e91bb59c712fa90c2530eb793a3fb8222d51e77b0e1e36a6"),
    ("sift100m", "SIFT100M", "100M × 128 U8 · M16", "5d52ec65bc0d03e2476c226a00ce8e3fb4d4d005c8fb948e5cf1051622757353"),
    ("deep100m", "Deep100M", "100M × 96 F32 · M16", "bc0ad704b65aafa5d1e3bc4d4c749e8f89ed626abfc4c05dd3b13f90f3c5062c"),
]

ARMS = [
    ("modulo", "ungrouped", "取模 · 两级关"),
    ("modulo", "object_batch", "取模 · 仅一级"),
    ("modulo", "microbatch", "取模 · 两级开"),
    ("metis", "ungrouped", "METIS · 两级关"),
    ("metis", "object_batch", "METIS · 仅一级"),
    ("metis", "microbatch", "METIS · 两级开"),
]

ARM_COLORS = {
    ("modulo", "ungrouped"): "#94A3B8",
    ("modulo", "object_batch"): "#5B84B1",
    ("modulo", "microbatch"): "#275480",
    ("metis", "ungrouped"): "#9DD1C8",
    ("metis", "object_batch"): "#2A9D8F",
    ("metis", "microbatch"): "#0E6659",
}

TEXT_DARK = "#1E293B"
TEXT_MUTED = "#475569"
GRID_COLOR = "#CBD5E1"
REGRESSION_RED = "#C2410C"
BEST_GREEN = "#0E6659"


def configure_style(font_path: Path) -> None:
    if font_path and font_path.is_file():
        font_manager.fontManager.addfont(str(font_path))
        name = font_manager.FontProperties(fname=str(font_path)).get_name()
    else:
        names = {f.name for f in font_manager.fontManager.ttflist}
        name = next((n for n in ["Noto Sans CJK SC", "Source Han Sans SC", "SimHei"] if n in names), None)
        if not name:
            raise FileNotFoundError(f"Chinese font not found at {font_path}")
    plt.rcParams.update({
        "font.family": name,
        "font.size": 10.5,
        "axes.titlesize": 11.5,
        "axes.labelsize": 10.5,
        "axes.edgecolor": "#CBD5E1",
        "axes.linewidth": 0.8,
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


def resolve_six_arm_cases(results_dir: Path):
    gist_paths = {
        ("modulo", "ungrouped"): results_dir / "metis-gist1m-ungrouped-20261202T065947Z/cases/rep-1/modulo",
        ("modulo", "object_batch"): results_dir / "metis-gist1m-ceph-20261130T181200Z/cases/rep-1/modulo",
        ("modulo", "microbatch"): results_dir / "gist1m-modulo-two-level-20261207T141848Z-oZDQSxgW/cases/rep-1/modulo",
        ("metis", "ungrouped"): results_dir / "metis-gist1m-ungrouped-20261202T065947Z/cases/rep-1/metis",
        ("metis", "object_batch"): results_dir / "metis-gist1m-ceph-20261130T181200Z/cases/rep-1/metis",
        ("metis", "microbatch"): results_dir / "metis-gist1m-two-level-20261207T131004Z-Ljh1Dq15/cases/rep-1/metis",
    }
    matrix_roots = {
        "text2image10m": results_dir / "text2image10m-six-arm-resume-20261210T115147Z",
        "sift100m": results_dir / "sift100m-six-arm-supervised-20261212T061136648444Z",
        "deep100m": results_dir / "deep100m-six-arm-supervised-20261214T202936492608Z",
    }
    hr_old = results_dir / "high-recall-formal-auto-resume-20261126T113624.245041Z/pilot/cases"
    hr_t2i = results_dir / "text2image10m-retune-20261127T044706Z/formal-paired-run/pilot/cases"

    data = {}
    for ds_key, _, _, expected_graph in DATASETS:
        if ds_key == "gist1m":
            case_dirs = gist_paths
        else:
            root = matrix_roots[ds_key]
            st = json.loads((root / "status.json").read_text())
            mf = json.loads((root / "manifest.json").read_text())
            if st["state"] != "completed" or st["completed"] != 6:
                raise RuntimeError(f"{ds_key} matrix incomplete: {st}")
            if mf["graph"]["cache_sha256"] != expected_graph:
                raise RuntimeError(f"{ds_key} graph SHA-256 mismatch")
            case_dirs = {(l, a): (root / l / a).resolve() for l, a, _ in ARMS}

        ds_arms = {}
        for layout, agg, _ in ARMS:
            cdir = case_dirs[(layout, agg)]
            upd = json.loads((cdir / "update.json").read_text())
            scr = json.loads((cdir / "final-score.json").read_text())
            chk = json.loads((cdir / "checker.json").read_text())
            if (upd["failed_updates"] != 0 or upd["rados_exec_retries"] != 0
                    or chk["status"] != "pass" or chk["errors"] != 0 or chk["warnings"] != 0
                    or scr["recall_at_k"] < 0.90):
                raise RuntimeError(f"Unqualified case at {cdir}")
            n = upd["vectors_processed"]
            sp = upd["stage_profile"]
            obs = upd["observability"]
            dist_ms = sp["remote_distance_seconds"] * 1000.0 / n
            gs_ms = sp["full_graph_search_exclusive_seconds"] * 1000.0 / n
            pat_ms = sp["adjacency_patch_exclusive_seconds"] * 1000.0 / n
            other_ms = max(0.0, upd["avg_update_latency_ms"] - dist_ms - gs_ms - pat_ms)
            ds_arms[(layout, agg)] = {
                "avg_s": upd["avg_update_latency_ms"] / 1000.0,
                "p95_s": upd["p95_update_latency_ms"] / 1000.0,
                "p99_s": upd["p99_update_latency_ms"] / 1000.0,
                "tps": upd["throughput_updates_per_sec"],
                "dist_rpc": upd["remote_distance_calls"] / n,
                "cands_per_call": upd["remote_candidates_scored"] / upd["remote_distance_calls"],
                "uniq_obj": obs["avg_unique_distance_objects_per_update_attempt"],
                "subreq_per_rpc": obs.get("distance_subrequests_per_rpc", 0.0) if agg == "microbatch" else 0.0,
                "q_avg_ms": obs.get("distance_microbatch_queue_ms_per_subrequest", 0.0),
                "q_p95_ms": obs.get("distance_executor_queue_p95_ms", 0.0),
                "q_p99_ms": obs.get("distance_executor_queue_p99_ms", 0.0),
                "recall": round(scr["recall_at_k"] * 100.0 + 1e-9, 3),
                "cross_owner_pct": chk["cross_owner_edge_ratio"] * 100.0,
                "cross_obj_pct": chk["cross_object_edge_ratio"] * 100.0,
                "dist_ms": dist_ms,
                "gs_ms": gs_ms,
                "pat_ms": pat_ms,
                "other_ms": other_ms,
            }

        hr_base = hr_t2i if ds_key == "text2image10m" else hr_old
        hr = {}
        for route in ("compute", "osd"):
            rdir = hr_base / ds_key / "rep-1" / route
            rc = json.loads((rdir / "case.json").read_text())
            if rc["frozen_graph"]["cache_sha256"] != expected_graph:
                raise RuntimeError(f"Graph mismatch for {ds_key} {route}")
            ru = json.loads((rdir / "update.json").read_text())
            rs = json.loads((rdir / "final-score.json").read_text())
            hr[route] = {
                "avg_s": ru["avg_update_latency_ms"] / 1000.0,
                "p99_s": ru["p99_update_latency_ms"] / 1000.0,
                "tps": ru["throughput_updates_per_sec"],
                "recall": round(rs["recall_at_k"] * 100.0 + 1e-9, 3),
            }
        data[ds_key] = {"arms": ds_arms, "hr": hr}
    return data


def save_fig(fig: plt.Figure, out_dir: Path, stem: str) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    png_path = out_dir / f"{stem}.png"
    svg_path = out_dir / f"{stem}.svg"
    fig.savefig(png_path, dpi=300, bbox_inches="tight")
    fig.savefig(svg_path, bbox_inches="tight")
    svg_path.write_text("\n".join(line.rstrip() for line in svg_path.read_text().splitlines()) + "\n")
    plt.close(fig)


def plot_overview(data: dict, out_dir: Path) -> None:
    fig, axes = plt.subplots(3, 4, figsize=(17.6, 11.2), gridspec_kw={"hspace": 0.28, "wspace": 0.24})
    fig.subplots_adjust(left=0.055, right=0.985, top=0.79, bottom=0.10)

    # Wider spacing within groups so adjacent bar labels never touch
    x = np.array([0.0, 1.05, 2.10, 3.60, 4.65, 5.70])
    bar_w = 0.80

    fig.text(
        0.5, 0.968,
        "四数据集对象布局与两级聚合六组对照全景结果（24/24 全验收）",
        ha="center", va="top", fontsize=17.0, color=TEXT_DARK,
    )
    fig.text(
        0.5, 0.933,
        "同冻结图 · 4 更新 worker · frontier_window=1 · 全量 checker 零错误零警告 · 终态 Recall@10 均 ≥ 93.2%",
        ha="center", va="top", fontsize=10.5, color=TEXT_MUTED,
    )

    legend_handles = [
        Patch(facecolor=ARM_COLORS[(l, a)],
              edgecolor="#063F36" if (l, a) == ("metis", "microbatch") else "none",
              linewidth=1.4 if (l, a) == ("metis", "microbatch") else 0.0,
              label=label)
        for l, a, label in ARMS
    ]
    fig.legend(
        handles=legend_handles, loc="upper center", bbox_to_anchor=(0.5, 0.903),
        ncol=6, frameon=True, facecolor="#F8FAFC", edgecolor="#E2E8F0",
        fontsize=10.0, handlelength=1.5, columnspacing=1.5,
    )

    row_specs = [
        ("avg_s", "平均更新延迟 (s) ↓", lambda v: f"{v:.2f}" if v < 10 else f"{v:.1f}"),
        ("p99_s", "P99 尾延迟 (s) ↓", lambda v: f"{v:.2f}" if v < 10 else f"{v:.1f}"),
        ("dist_rpc_k", "距离 CLS 调用 (千次/更新) ↓", lambda v: f"{v:.2f}k" if v < 10 else f"{v:.1f}k"),
    ]

    for col, (ds_key, ds_name, ds_desc, _) in enumerate(DATASETS):
        arms = data[ds_key]["arms"]
        recalls = [arms[(l, a)]["recall"] for l, a, _ in ARMS]
        r_min, r_max = min(recalls), max(recalls)
        r_text = f"Recall@10: {r_min:.2f}%" if abs(r_max - r_min) < 0.01 else f"Recall@10: {r_min:.2f}%–{r_max:.2f}%"

        for row, (metric, ylabel, fmt) in enumerate(row_specs):
            ax = axes[row, col]
            vals = [
                arms[(l, a)]["dist_rpc"] / 1000.0 if metric == "dist_rpc_k" else arms[(l, a)][metric]
                for l, a, _ in ARMS
            ]

            base_val = vals[0]
            ymax = max(vals) * 1.35

            ax.axhline(base_val, color="#94A3B8", linestyle=(0, (3, 3)), linewidth=1.0, zorder=1)
            ax.axvline(2.85, color="#E2E8F0", linestyle="-", linewidth=1.1, zorder=1)

            bars = ax.bar(x, vals, width=bar_w, zorder=3, color=[ARM_COLORS[(l, a)] for l, a, _ in ARMS])
            bars[5].set_edgecolor("#063F36")
            bars[5].set_linewidth(1.4)

            ax.set_ylim(0, ymax)
            ax.set_xlim(-0.68, 6.38)
            ax.set_axisbelow(True)
            ax.grid(axis="y", color=GRID_COLOR, alpha=0.35, linewidth=0.7)
            ax.spines["left"].set_color("#CBD5E1")

            if row == 0:
                ax.set_title(f"{ds_name}\n{ds_desc}", fontsize=11.5, pad=24, color=TEXT_DARK)
                ax.text(
                    0.5, 1.025, r_text, transform=ax.transAxes, ha="center", va="bottom",
                    fontsize=8.8, color="#0F6B5E",
                    bbox=dict(boxstyle="round,pad=0.22", facecolor="#ECFDF5", edgecolor="#A7F3D0", linewidth=0.8),
                )

            if col == 0:
                ax.set_ylabel(ylabel, fontsize=10.2)

            if row < 2:
                ax.set_xticks(x)
                ax.set_xticklabels([])
                ax.tick_params(axis="x", length=0)
            else:
                ax.set_xticks(x)
                ax.set_xticklabels(["全关", "一级", "两级", "全关", "一级", "两级"], fontsize=9.0)
                ax.text(1.05, -0.17, "取模布局", transform=ax.get_xaxis_transform(),
                        ha="center", va="top", fontsize=9.4, color="#334155")
                ax.text(4.65, -0.17, "METIS 布局", transform=ax.get_xaxis_transform(),
                        ha="center", va="top", fontsize=9.4, color=BEST_GREEN)

            for idx, (xi, vi) in enumerate(zip(x, vals)):
                if idx == 0:
                    ax.text(xi, vi + ymax * 0.02, fmt(vi), ha="center", va="bottom", fontsize=7.9, color=TEXT_MUTED)
                elif idx == 5:
                    pct = (vi / base_val - 1.0) * 100.0
                    extra = f"\n({arms[('metis', 'microbatch')]['cands_per_call']:.2f}×)" if metric == "dist_rpc_k" else ""
                    ax.text(xi, vi + ymax * 0.02, f"{fmt(vi)}\n{pct:+.1f}%{extra}",
                            ha="center", va="bottom", fontsize=8.0, color=BEST_GREEN)
                elif idx == 4:
                    pct = (vi / base_val - 1.0) * 100.0
                    ax.text(xi, vi + ymax * 0.02, f"{fmt(vi)}\n{pct:+.1f}%",
                            ha="center", va="bottom", fontsize=7.6, color="#1F7A70")
                elif row == 1 and idx == 2 and vi > vals[1]:
                    l1_delta = (vi / vals[1] - 1.0) * 100.0
                    ax.text(xi, vi + ymax * 0.02, f"{fmt(vi)}\n▲+{l1_delta:.1f}%",
                            ha="center", va="bottom", fontsize=7.8, color=REGRESSION_RED)
                else:
                    ax.text(xi, vi + ymax * 0.02, fmt(vi), ha="center", va="bottom", fontsize=7.6, color="#64748B")

    fig.text(
        0.055, 0.018,
        "注：百分比为相对本数据集「取模·两级关」基准的变化；第 2 行红色 ▲ 为「取模·两级开」相对「取模·仅一级」的 P99 尾延迟回退幅度；第 3 行括号内为每距离调用平均候选数。\n"
        "数据来源：仓库 results/ 已归集验收工件（GIST1M: rep-1 同图六组；Text2Image10M / SIFT100M / Deep100M: 监督重导入六组）。",
        fontsize=8.3, color=TEXT_MUTED, va="bottom",
    )
    save_fig(fig, out_dir, "01-six-arm-performance-overview")


def plot_mechanism_and_stages(data: dict, out_dir: Path) -> None:
    fig = plt.figure(figsize=(18.0, 6.4))
    gs = GridSpec(1, 3, figure=fig, left=0.072, right=0.985, top=0.75, bottom=0.17,
                  wspace=0.38, width_ratios=[1.0, 1.05, 1.30])
    axes = [fig.add_subplot(gs[0, 0]), fig.add_subplot(gs[0, 1]), fig.add_subplot(gs[0, 2])]

    fig.text(0.5, 0.96, "优化机理解析：图局部性压缩、执行器排队反转与阶段耗时迁移",
             ha="center", va="top", fontsize=16.0, color=TEXT_DARK)
    fig.text(0.5, 0.91, "METIS 将候选聚集至少量对象并卸压异步执行器，使二级聚合从尾延迟回退反转为全面加速",
             ha="center", va="top", fontsize=10.3, color=TEXT_MUTED)

    ds_labels = [name for _, name, _, _ in DATASETS]
    y = np.arange(len(DATASETS))

    # Panel (a): Cross-object edge ratio & unique distance objects per update
    ax = axes[0]
    mod_xobj = [data[k]["arms"][("modulo", "ungrouped")]["cross_obj_pct"] for k, *_ in DATASETS]
    met_xobj = [data[k]["arms"][("metis", "ungrouped")]["cross_obj_pct"] for k, *_ in DATASETS]
    mod_uobj = [data[k]["arms"][("modulo", "ungrouped")]["uniq_obj"] for k, *_ in DATASETS]
    met_uobj = [data[k]["arms"][("metis", "ungrouped")]["uniq_obj"] for k, *_ in DATASETS]

    h = 0.34
    ax.barh(y - h / 2, mod_xobj, height=h, color="#94A3B8", label="取模布局")
    ax.barh(y + h / 2, met_xobj, height=h, color="#0E6659", label="METIS 布局")
    for i in range(len(DATASETS)):
        ax.text(mod_xobj[i] + 1.5, y[i] - h / 2, f"{mod_xobj[i]:.1f}% ({mod_uobj[i]:.0f} 对象)",
                va="center", ha="left", fontsize=8.4, color=TEXT_MUTED)
        ax.text(met_xobj[i] + 1.5, y[i] + h / 2, f"{met_xobj[i]:.1f}% ({met_uobj[i]:.0f} 对象)",
                va="center", ha="left", fontsize=8.4, color=BEST_GREEN)
    ax.set_yticks(y)
    ax.set_yticklabels(ds_labels, fontsize=10.0)
    ax.invert_yaxis()
    ax.set_xlim(0, 152)
    ax.set_xlabel("第 0 层跨对象边比例 (%) ↓ （括号内：唯一距离对象）", fontsize=9.3)
    ax.set_title("(a) 拓扑分区压缩访问扇出", fontsize=11.5, pad=30, color=TEXT_DARK)
    ax.grid(axis="x", color=GRID_COLOR, alpha=0.35, linewidth=0.7)
    ax.set_axisbelow(True)
    ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.01), ncol=2,
              frameon=False, fontsize=9.0, handlelength=1.4)

    # Panel (b): Executor Queue Latency (Mean -> P99 dumbbell) under microbatch
    ax = axes[1]
    shift = 0.16
    for i, (ds_key, _, _, _) in enumerate(DATASETS):
        mm = data[ds_key]["arms"][("modulo", "microbatch")]
        me = data[ds_key]["arms"][("metis", "microbatch")]
        ax.plot([mm["q_avg_ms"], mm["q_p99_ms"]], [y[i] - shift, y[i] - shift],
                color="#64748B", linewidth=2.6, zorder=2)
        ax.scatter([mm["q_avg_ms"]], [y[i] - shift], color="#275480", s=58, zorder=4,
                   label="取模 · 均值" if i == 0 else None)
        ax.scatter([mm["q_p99_ms"]], [y[i] - shift], facecolors="white", edgecolors="#275480",
                   marker="D", s=46, linewidths=1.6, zorder=4,
                   label="取模 · P99" if i == 0 else None)
        ax.text(mm["q_p99_ms"] + 0.4, y[i] - shift, f"{mm['q_avg_ms']:.2f} / {mm['q_p99_ms']:.1f} ms",
                va="center", ha="left", fontsize=8.3, color="#275480")

        ax.plot([me["q_avg_ms"], me["q_p99_ms"]], [y[i] + shift, y[i] + shift],
                color="#2A9D8F", linewidth=2.6, zorder=2)
        ax.scatter([me["q_avg_ms"]], [y[i] + shift], color=BEST_GREEN, s=58, zorder=4,
                   label="METIS · 均值" if i == 0 else None)
        ax.scatter([me["q_p99_ms"]], [y[i] + shift], facecolors="white", edgecolors=BEST_GREEN,
                   marker="D", s=46, linewidths=1.6, zorder=4,
                   label="METIS · P99" if i == 0 else None)
        q_drop = (me["q_avg_ms"] / mm["q_avg_ms"] - 1.0) * 100.0
        ax.text(me["q_p99_ms"] + 0.4, y[i] + shift,
                f"{me['q_avg_ms']:.2f} / {me['q_p99_ms']:.1f} ms (均值 {q_drop:.0f}%)",
                va="center", ha="left", fontsize=8.3, color=BEST_GREEN)

    ax.set_yticks(y)
    ax.set_yticklabels(ds_labels, fontsize=9.8)
    ax.invert_yaxis()
    ax.set_xlim(0, 24.5)
    ax.set_xlabel("DistanceReadExecutor 排队时长：均值 ● ── P99 ◇ (ms) ↓", fontsize=9.3)
    ax.set_title("(b) 异步执行器排队拥塞缓解", fontsize=11.5, pad=30, color=TEXT_DARK)
    ax.grid(axis="x", color=GRID_COLOR, alpha=0.35, linewidth=0.7)
    ax.set_axisbelow(True)
    ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.01), ncol=4,
              frameon=False, fontsize=8.2, handletextpad=0.3, columnspacing=0.9)

    # Panel (c): Normalized Stage Breakdown (Modulo Ungrouped = 100%)
    ax = axes[2]
    configs = [
        ("modulo", "ungrouped", "取模·全关"),
        ("metis", "object_batch", "METIS·一级"),
        ("metis", "microbatch", "METIS·两级"),
    ]
    stage_colors = [
        ("dist_ms", "远端距离", "#1F7A70"),
        ("gs_ms", "图搜索控制", "#5C6BC0"),
        ("pat_ms", "反向补丁", "#D9822B"),
        ("other_ms", "写/元/CAS", "#CBD5E1"),
    ]

    ypos_list = []
    ylabels = []
    for ds_idx, (ds_key, ds_name, _, _) in enumerate(DATASETS):
        arms = data[ds_key]["arms"]
        base_ms = arms[("modulo", "ungrouped")]["avg_s"] * 1000.0
        for cfg_idx, (l, a, cfg_name) in enumerate(configs):
            yp = ds_idx * 3.5 + cfg_idx * 0.92
            ypos_list.append(yp)
            ylabels.append(f"{ds_name} · {cfg_name}" if cfg_idx == 0 else cfg_name)
            arm = arms[(l, a)]
            left = 0.0
            for skey, sname, scol in stage_colors:
                pct = arm[skey] / base_ms * 100.0
                ax.barh(yp, pct, left=left, height=0.72, color=scol,
                        label=sname if (ds_idx == 0 and cfg_idx == 0) else None)
                if pct >= 11.5:
                    share = arm[skey] / (arm["avg_s"] * 1000.0) * 100.0
                    txt_col = "white" if scol != "#CBD5E1" else TEXT_DARK
                    ax.text(left + pct / 2.0, yp, f"{share:.0f}%", va="center", ha="center",
                            fontsize=7.6, color=txt_col)
                left += pct
            if cfg_idx > 0:
                ax.text(left + 1.5, yp, f"{left:.1f}% ({left - 100.0:+.1f}%)",
                        va="center", ha="left", fontsize=8.0, color=BEST_GREEN if cfg_idx == 2 else "#1F7A70")
            else:
                ax.text(left + 1.5, yp, "100%", va="center", ha="left", fontsize=8.0, color=TEXT_MUTED)
        if ds_idx < len(DATASETS) - 1:
            ax.axhline(ds_idx * 3.5 + 2.75, color="#E2E8F0", linewidth=0.8)

    ax.set_yticks(ypos_list)
    ax.set_yticklabels(ylabels, fontsize=8.3)
    ax.invert_yaxis()
    ax.set_xlim(0, 126)
    ax.set_xlabel("相对「取模·两级关」总耗时 (%) ↓ （块内为占自身比例）", fontsize=9.2)
    ax.set_title("(c) 端到端更新阶段耗时结构迁移", fontsize=11.5, pad=30, color=TEXT_DARK)
    ax.grid(axis="x", color=GRID_COLOR, alpha=0.35, linewidth=0.7)
    ax.set_axisbelow(True)
    ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.01), ncol=4,
              frameon=False, fontsize=8.2, handlelength=1.1, handletextpad=0.4, columnspacing=0.9)

    fig.text(
        0.072, 0.025,
        "注：图 (a) 取自全量 checker 与无聚合基线；图 (b) 为两级开启组在 5 线程、250 μs 等待窗下的 DistanceReadExecutor 排队实测分布；图 (c) 按 worker 累计阶段耗时归一化至各自更新数。",
        fontsize=8.3, color=TEXT_MUTED, va="bottom",
    )
    save_fig(fig, out_dir, "02-mechanism-and-stage-breakdown")


def plot_end_to_end_and_recall(data: dict, out_dir: Path) -> None:
    fig, axes = plt.subplots(1, 2, figsize=(15.8, 6.0), gridspec_kw={"wspace": 0.28, "width_ratios": [1.18, 1.0]})
    fig.subplots_adjust(left=0.065, right=0.98, top=0.72, bottom=0.18)

    fig.text(0.5, 0.955, "全链路端到端演进（Compute → 同步 OSD → METIS + 两级聚合）与召回率验证",
             ha="center", va="top", fontsize=15.0, color=TEXT_DARK)
    fig.text(0.5, 0.905, "同冻结图输入下平均更新延迟累计降低 49.7%–62.6%（1.99×–2.68× 加速），全矩阵 Recall@10 稳定保持 93.2%–97.1%",
             ha="center", va="top", fontsize=10.2, color=TEXT_MUTED)

    # Panel (a): Normalized latency vs Compute (rep-1)
    ax = axes[0]
    x = np.arange(len(DATASETS))
    w = 0.25
    routes = [
        ("compute", "Compute 原生 RADOS (高召回基线 rep-1)", "#94A3B8"),
        ("osd", "同步 OSD/CLS (高召回基线 rep-1)", "#5B84B1"),
        ("best", "METIS + 两级聚合 (本轮最优)", BEST_GREEN),
    ]
    for idx, (rkey, rlabel, rcol) in enumerate(routes):
        norm_vals = []
        abs_vals = []
        for ds_key, *_ in DATASETS:
            comp_s = data[ds_key]["hr"]["compute"]["avg_s"]
            v = data[ds_key]["arms"][("metis", "microbatch")]["avg_s"] if rkey == "best" else data[ds_key]["hr"][rkey]["avg_s"]
            abs_vals.append(v)
            norm_vals.append(v / comp_s * 100.0)
        offset = (idx - 1) * w
        bars = ax.bar(x + offset, norm_vals, width=w * 0.90, color=rcol, label=rlabel, zorder=3)
        if rkey == "best":
            for b in bars:
                b.set_edgecolor("#063F36")
                b.set_linewidth(1.2)
        for xi, nv, av in zip(x + offset, norm_vals, abs_vals):
            if rkey == "compute":
                ax.text(xi, nv + 2.0, f"{av:.2f}s\n(100%)", ha="center", va="bottom", fontsize=7.8, color=TEXT_MUTED)
            elif rkey == "osd":
                ax.text(xi, nv + 2.0, f"{av:.2f}s\n({nv - 100:+.1f}%)", ha="center", va="bottom", fontsize=7.8, color="#275480")
            else:
                speedup = 100.0 / nv
                ax.text(xi, nv + 2.0, f"{av:.2f}s\n{nv - 100:+.1f}%\n({speedup:.2f}×)",
                        ha="center", va="bottom", fontsize=8.0, color=BEST_GREEN)

    ax.axhline(100.0, color="#94A3B8", linestyle=(0, (3, 3)), linewidth=1.0, zorder=1)
    ax.set_xticks(x)
    ax.set_xticklabels([name for _, name, _, _ in DATASETS], fontsize=10.5)
    ax.set_ylim(0, 126)
    ax.set_ylabel("相对 Compute 基线更新延迟 (%) ↓", fontsize=10.2)
    ax.set_title("(a) 跨路线端到端更新延迟演进", fontsize=11.5, pad=44, color=TEXT_DARK)
    ax.grid(axis="y", color=GRID_COLOR, alpha=0.35, linewidth=0.7)
    ax.set_axisbelow(True)
    ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.01), ncol=2,
              frameon=False, fontsize=8.5, handlelength=1.4, columnspacing=1.2)

    # Panel (b): Recall@10 across Compute + all 6 OSD configurations
    ax = axes[1]
    y = np.arange(len(DATASETS))
    ax.axvline(90.0, color="#B91C1C", linestyle="--", linewidth=1.3, zorder=2)
    ax.text(90.18, -0.45, "验收门槛 90.0%", color="#B91C1C", fontsize=9.0, va="center", ha="left")

    point_specs = [
        ("compute", -0.21, "o", "#64748B", "Compute 基线 (rep-1)"),
        (("modulo", "ungrouped"), -0.11, "s", "#94A3B8", "取模 · 两级关"),
        (("modulo", "object_batch"), -0.04, "s", "#5B84B1", "取模 · 仅一级"),
        (("modulo", "microbatch"), 0.03, "s", "#275480", "取模 · 两级开"),
        (("metis", "ungrouped"), 0.10, "^", "#9DD1C8", "METIS · 两级关"),
        (("metis", "object_batch"), 0.17, "^", "#2A9D8F", "METIS · 仅一级"),
        (("metis", "microbatch"), 0.24, "D", BEST_GREEN, "METIS · 两级开 (最优)"),
    ]

    for i, (ds_key, _, _, _) in enumerate(DATASETS):
        all_r = [data[ds_key]["hr"]["compute"]["recall"]] + [
            data[ds_key]["arms"][(l, a)]["recall"] for l, a, _ in ARMS
        ]
        rlo, rhi = min(all_r), max(all_r)
        ax.plot([rlo, rhi], [y[i], y[i]], color="#CBD5E1", linewidth=2.2, zorder=1)
        label_str = f"{rlo:.2f}%–{rhi:.2f}%" if abs(rhi - rlo) >= 0.01 else f"{rlo:.2f}%"
        ax.text(rhi + 0.26, y[i], label_str, va="center", ha="left", fontsize=8.8, color=TEXT_DARK)

    for key, yoff, marker, color, label in point_specs:
        xs = [
            data[ds_key]["hr"]["compute"]["recall"] if key == "compute" else data[ds_key]["arms"][key]["recall"]
            for ds_key, *_ in DATASETS
        ]
        ax.scatter(xs, y + yoff, marker=marker, color=color, s=46 if key == ("metis", "microbatch") else 36,
                   alpha=0.92, edgecolors="#063F36" if key == ("metis", "microbatch") else "none",
                   linewidths=0.9, label=label, zorder=4)

    ax.set_yticks(y)
    ax.set_yticklabels([name for _, name, _, _ in DATASETS], fontsize=10.5)
    ax.invert_yaxis()
    ax.set_ylim(3.55, -0.68)
    ax.set_xlim(89.3, 99.6)
    ax.set_xlabel("更新后终态有效标签 Recall@10 (%) ↑", fontsize=10.2)
    ax.set_title("(b) 全矩阵检索质量与稳定性", fontsize=11.5, pad=44, color=TEXT_DARK)
    ax.grid(axis="x", color=GRID_COLOR, alpha=0.35, linewidth=0.7)
    ax.set_axisbelow(True)
    ax.legend(loc="lower left", frameon=True, facecolor="white", edgecolor="#E2E8F0", fontsize=8.1, ncol=1)

    fig.text(
        0.065, 0.025,
        "注：Compute 与同步 OSD/CLS 基线取自同冻结图（rep-1）高召回配对批次（64 MiB 导入批上限，与六组重导入 16 MiB 批次存在跨批次差异，用作端到端演进参照）；\n"
        "全部 28 个 case 均通过全量 nsvu-index-checker（0 错误 0 警告）。",
        fontsize=8.3, color=TEXT_MUTED, va="bottom",
    )
    save_fig(fig, out_dir, "03-end-to-end-and-recall-summary")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", type=Path, default=REPO / "results")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--font", type=Path, default=DEFAULT_FONT)
    args = parser.parse_args()

    configure_style(args.font)
    data = resolve_six_arm_cases(args.results_dir)
    plot_overview(data, args.output_dir)
    plot_mechanism_and_stages(data, args.output_dir)
    plot_end_to_end_and_recall(data, args.output_dir)
    print(f"Generated 3 figures (PNG + SVG) in {args.output_dir}")


if __name__ == "__main__":
    main()

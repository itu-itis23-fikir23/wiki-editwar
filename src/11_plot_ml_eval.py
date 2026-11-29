"""ml_eval.csv (08b çıktısı) -> güven aralıklı grafikler.

Her mod için bir PNG: solda AP, sağda lift@200. Nokta = tahmin, çizgi = %95 bootstrap aralığı.
Mavi: öğrenilen modeller, gri: baseline'lar. Kesikli çizgi (varsa): rastgele tahminin AP değeri (= taban oran).

Kullanım:
  python src/11_plot_ml_eval.py                 # results/ml_eval.csv okur
  python src/11_plot_ml_eval.py --base-all 0.0078 --base-onset 0.0057
Çıktı: results/ml_eval_all.png, results/ml_eval_onset.png
"""
import argparse
import csv
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

LEARNED = ("logreg", "random_forest")
LEARNED_COLOR = "#2a6fbb"
BASELINE_COLOR = "#6b7280"
INK = "#1f2933"
GRID = "#e5e7eb"

LABELS = {
    "logreg": "Lojistik regresyon",
    "random_forest": "Random forest",
    "logreg+user": "Lojistik regresyon + kullanıcı geçmişi",
    "random_forest+user": "Random forest + kullanıcı geçmişi",
    "reverts3": "Baseline: son 3 gün revert sayısı",
    "rule_>3_reverts_in_3d": "Baseline: 3 günde >3 revert kuralı",
    "persist(conflict_today)": "Baseline: bugün savaş varsa yarın da",
}


def read(path):
    out = {}
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            if " - " in r["model"] or r["metric"].startswith(("diff_", "hits@")):
                continue
            try:
                lo = float(r["lo"]) if r["lo"] != "" else None
                hi = float(r["hi"]) if r["hi"] != "" else None
                out[(r["mode"], r["model"], r["metric"])] = (float(r["point"]), lo, hi)
            except ValueError:
                continue
    return out


def model_order(data, mode):
    """İki panel için ORTAK sıra: önce öğrenilen modeller, sonra baseline'lar; her grup AP'ye göre azalan."""
    ms = {m for (md, m, mt) in data if md == mode and mt == "ap"}
    return sorted(ms, key=lambda m: (not m.startswith(LEARNED), -data[(mode, m, "ap")][0]))


def panel(ax, data, mode, metric, title, models, base=None, xfmt="{:.3f}"):
    models = [m for m in models if (mode, m, metric) in data]
    ys = list(range(len(models)))[::-1]
    for y, m in zip(ys, models):
        p, lo, hi = data[(mode, m, metric)]
        color = LEARNED_COLOR if m.startswith(LEARNED) else BASELINE_COLOR
        if lo is not None and hi is not None:
            ax.plot([lo, hi], [y, y], color=color, lw=2, solid_capstyle="round", zorder=2)
        ax.plot([p], [y], "o", color=color, ms=8, mec="white", mew=2, zorder=3)
        ax.text(p, y + 0.28, xfmt.format(p), ha="center", va="bottom", fontsize=8.5, color=INK)
    ax.set_yticks(ys)
    ax.set_yticklabels([LABELS.get(m, m) for m in models], fontsize=9.5, color=INK)
    if base is not None:
        ax.axvline(base, color=INK, lw=1, ls=(0, (4, 3)), zorder=1)
        ax.text(base, len(models) - 0.35, " rastgele", fontsize=8.5, color=INK, va="bottom")
    ax.set_title(title, fontsize=11, color=INK, loc="left", pad=10)
    ax.grid(axis="x", color=GRID, lw=1, zorder=0)
    ax.set_axisbelow(True)
    for s in ("top", "right", "left"):
        ax.spines[s].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(axis="x", colors=INK, labelsize=9)
    ax.tick_params(axis="y", length=0)
    ax.set_xlim(left=0)
    ax.set_ylim(-0.6, len(models) - 0.1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", default=os.path.join(os.environ.get("RESULTS_DIR", "results"), "ml_eval.csv"))
    ap.add_argument("--base-all", type=float, default=None, help="all modunda taban oran (rastgele AP)")
    ap.add_argument("--base-onset", type=float, default=None, help="onset modunda taban oran")
    a = ap.parse_args()
    data = read(a.csv)
    outdir = os.path.dirname(a.csv) or "."
    for mode, base in (("all", a.base_all), ("onset", a.base_onset)):
        if not any(md == mode for (md, _, _) in data):
            continue
        fig, axes = plt.subplots(1, 2, figsize=(12.5, 4.6), gridspec_kw={"width_ratios": [1.15, 1]})
        order = model_order(data, mode)
        panel(axes[0], data, mode, "ap", "Average precision (yüksek daha iyi)", order, base=base, xfmt="{:.4f}")
        panel(axes[1], data, mode, "lift@200", "lift@200: ilk 200 tahminde taban orana göre kat", order, xfmt="{:.1f}")
        axes[1].set_yticklabels([])
        title = ("Yarınki edit war tahmini, tüm aday sayfalar" if mode == "all"
                 else "Yeni edit war başlangıcı tahmini (son 14 gün sakin sayfalar)")
        fig.suptitle(title, fontsize=13, color=INK, x=0.01, ha="left", y=0.99)
        fig.text(0.01, 0.0, "Nokta: tahmin. Çizgi: sayfa bazlı bootstrap %95 aralığı. Mavi: öğrenilen model, gri: baseline. "
                 "Ocak-Mart 2026, 3 kesimli rolling-origin test.", fontsize=8.5, color=BASELINE_COLOR, va="bottom")
        fig.tight_layout(rect=(0, 0.04, 1, 0.96))
        p = os.path.join(outdir, f"ml_eval_{mode}.png")
        fig.savefig(p, dpi=200, facecolor="white")
        plt.close(fig)
        print("yazıldı:", p)


if __name__ == "__main__":
    main()

"""results/*.csv -> results/*.png (rapor için grafikler)."""
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

R = os.environ.get("RESULTS_DIR", "results")


def bench():
    p = os.path.join(R, "benchmarks.csv")
    if not os.path.exists(p):
        print("benchmarks.csv yok"); return
    df = pd.read_csv(p)
    for step, g in df.groupby("step"):
        g = g.groupby(["size", "mode"], as_index=False).seconds.last()
        pv = g.pivot(index="mode", columns="size", values="seconds")
        ax = pv.plot(kind="bar", figsize=(7, 4))
        ax.set_ylabel("saniye"); ax.set_title(f"{step}: mod karşılaştırması")
        plt.xticks(rotation=30, ha="right"); plt.tight_layout()
        out = os.path.join(R, f"bench_{step}.png"); plt.savefig(out, dpi=150); plt.close()
        print("yazıldı:", out)


def ml():
    p = os.path.join(R, "ml_results.csv")
    if not os.path.exists(p):
        print("ml_results.csv yok"); return
    df = pd.read_csv(p)
    for mode, g in df.groupby("mode"):
        g = g.drop_duplicates("model", keep="last").set_index("model")
        ax = g["pr_auc"].plot(kind="barh", figsize=(7, 3.5))
        ax.set_xlabel("PR-AUC"); ax.set_title(f"Tahmin modeli vs baseline ({mode})")
        plt.tight_layout(); out = os.path.join(R, f"ml_{mode}.png"); plt.savefig(out, dpi=150); plt.close()
        print("yazıldı:", out)


if __name__ == "__main__":
    bench(); ml()

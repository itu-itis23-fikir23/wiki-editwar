"""reports/1year/ altındaki CSV'lerden rapor grafikleri (PNG)."""
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

S1, S2, S3, GRID, TXT2 = "#257de0", "#f47230", "#00b894", "#e6e6e6", "#666666"
plt.rcParams.update({"font.size": 9, "axes.edgecolor": "#bbbbbb", "axes.labelcolor": "#191919",
                     "xtick.color": TXT2, "ytick.color": TXT2, "axes.spines.top": False, "axes.spines.right": False})

loc = pd.read_csv("benchmarks_local.csv")
dp = pd.read_csv("benchmarks_dataproc.csv")


def mean(df, step, mode):
    return df[(df.step == step) & (df["mode"] == mode)].seconds.mean()


fig, ax = plt.subplots(1, 2, figsize=(7.2, 2.8))
cores = [1, 2, 4, 8, 16]
j = [mean(loc, "revert_selfjoin", f"local-{c}core") for c in cores]
p = [mean(loc, "to_parquet", f"local-{c}core") for c in cores]
ax[0].plot(cores, cores, color="#bbbbbb", lw=1, ls="--", label="ideal")
ax[0].plot(cores, [j[0] / x for x in j], color=S1, lw=2, marker="o", ms=4, label="revert join (1 yıl)")
ax[0].plot(cores, [p[0] / x for x in p], color=S2, lw=2, marker="o", ms=4, label="TSV→Parquet (3 ay)")
ax[0].set_xscale("log", base=2); ax[0].set_yscale("log", base=2)
ax[0].set_xticks(cores); ax[0].set_xticklabels(cores); ax[0].set_yticks([1, 2, 4, 8, 16]); ax[0].set_yticklabels([1, 2, 4, 8, 16])
ax[0].set_xlabel("çekirdek (Spark local[n])"); ax[0].set_ylabel("hızlanma T1/Tn"); ax[0].set_title("Tek makine (16 çekirdek)", fontsize=9)
ex = [1, 2, 4]
pq = [mean(dp, "to_parquet", f"dataproc-{e}exec") for e in ex]
jn = [dp[(dp.step == "revert_selfjoin") & (dp["mode"] == f"dataproc-{e}exec") & (dp.seconds > 0)].seconds.iloc[-3:].mean() for e in ex]
jb = [mean(dp, "revert_selfjoin", f"dataproc-{e}exec-bucketed") for e in ex]
ax[1].plot(ex, ex, color="#bbbbbb", lw=1, ls="--", label="ideal")
ax[1].plot(ex, [pq[0] / x for x in pq], color=S2, lw=2, marker="o", ms=4, label="TSV→Parquet (1 yıl)")
ax[1].plot(ex, [jn[0] / x for x in jn], color=S1, lw=2, marker="o", ms=4, label="revert join")
ax[1].plot(ex, [jb[0] / x for x in jb], color=S3, lw=2, marker="o", ms=4, label="revert join, bucketed")
ax[1].set_xticks(ex); ax[1].set_xlabel("executor (2 çekirdek)"); ax[1].set_title("GCP Dataproc (2 worker, 8 çekirdek)", fontsize=9)
for a in ax:
    a.grid(True, color=GRID, lw=0.6); a.legend(frameon=False, fontsize=7.5)
fig.tight_layout(); fig.savefig("fig_scaling.png", dpi=200)

st = pd.read_csv("stream_latency.csv")
fig, ax = plt.subplots(figsize=(3.6, 2.6))
for alert, col, name in (("WAR", S1, "WAR (ilan)"), ("ESC", S2, "ESC (erken uyarı, model dahil)")):
    d = st[st.alert == alert]
    ax.plot(d.rate_eps, d.lat_p50_ms / 1000, color=col, lw=2, marker="o", ms=4, label=f"{name} p50")
    ax.plot(d.rate_eps, d.lat_p95_ms / 1000, color=col, lw=1.2, ls="--", marker="o", ms=3, label=f"{name} p95")
ax.set_xscale("log"); ax.set_xticks([100, 1000, 10000]); ax.set_xticklabels(["100", "1.000", "10.000"])
ax.set_ylim(0, 4); ax.set_xlabel("gönderim hızı (olay/sn)"); ax.set_ylabel("gecikme (sn)")
ax.grid(True, color=GRID, lw=0.6); ax.legend(frameon=False, fontsize=7)
fig.tight_layout(); fig.savefig("fig_stream_latency.png", dpi=200)
print("ok", [round(x, 1) for x in j], [round(x, 1) for x in p], [round(x, 1) for x in jn], [round(x, 1) for x in jb])

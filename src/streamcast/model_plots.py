"""Development diagnostics use validation; test plots require a frozen run."""

import os
from pathlib import Path


def diagnostics(directory, rows, methods, results, models, representative_zones):
    os.environ.setdefault("MPLCONFIGDIR", str(Path("artifacts/.matplotlib").resolve()))
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    def save(fig, name):
        fig.tight_layout()
        fig.savefig(directory/name, dpi=140)
        plt.close(fig)

    names = list(methods)
    fig, ax = plt.subplots(figsize=(10, 4))
    ax.bar(names, [results[n]["overall"]["mae"] for n in names])
    ax.set(ylabel="MAE (pickups per zone-hour)", title="Forecast comparison / temporal–spatial ablation")
    ax.tick_params(axis="x", rotation=20)
    save(fig, "comparison.png")
    for kind, title in [("zone", "Zone"), ("hour", "New York hour")]:
        fig, ax = plt.subplots(figsize=(11, 4))
        for name in names:
            pairs = sorted(results[name]["slices"][kind].items(), key=lambda p: int(p[0]))
            ax.plot([p[0] for p in pairs], [p[1]["mae"] for p in pairs], label=name)
        ax.set(xlabel=title, ylabel="MAE", title=f"Error by {title.lower()}")
        ax.legend(fontsize=7)
        save(fig, f"error-{kind}.png")
    for zone in representative_zones:
        indices = [i for i,r in enumerate(rows) if r["zone_id"] == zone]
        fig, ax = plt.subplots(figsize=(12, 4))
        hours = [rows[i]["hour_start"] for i in indices]
        ax.plot(hours, [rows[i]["pickup_count"] for i in indices], color="black", label="observed", linewidth=1)
        for name, values in methods.items():
            if name.startswith("lightgbm"):
                ax.plot(hours, [values[i] for i in indices], label=name, alpha=.75, linewidth=.8)
        ax.set(xlabel="Forecast hour (UTC)", ylabel="Pickups", title=f"Training-selected representative zone {zone}")
        ax.legend(fontsize=7)
        fig.autofmt_xdate()
        save(fig, f"timeseries-zone-{zone}.png")
    for name, metadata in models.items():
        pairs = sorted(metadata["importance_gain"].items(), key=lambda p: p[1])
        fig, ax = plt.subplots(figsize=(9, 6))
        ax.barh([p[0] for p in pairs], [p[1] for p in pairs])
        ax.set(xlabel="Native LightGBM gain importance (association)", title=name)
        save(fig, f"importance-{name}.png")

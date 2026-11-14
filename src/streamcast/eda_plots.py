"""Headless Matplotlib charts and escaped, self-contained local report pages."""

from collections import defaultdict
from datetime import timezone
from html import escape
import math
import os
from pathlib import Path
from zoneinfo import ZoneInfo

from streamcast.eda import WEEKDAYS
from streamcast.ingestion import write_json

CHARTS = [
    ("01-hourly-demand.png", "Hourly pickup totals across selected zones"),
    ("02-calendar-patterns.png", "Hour-of-day, weekday and weekend profiles"),
    ("03-zone-volumes.png", "Training pickup volumes by zone"),
    ("04-count-distribution.png", "Zone/hour pickup distributions"),
    ("05-weekday-hour-heatmap.png", "Weekday × local hour profile"),
    ("06-daily-coverage.png", "Daily mean demand and observed-hour exposure"),
    ("07-zone-hour-heatmap.png", "Zone × local hour demand profile"),
]


def render_charts(directory: Path, analysis: dict) -> list[tuple]:
    directory.mkdir(parents=True, exist_ok=True)
    os.environ["MPLCONFIGDIR"] = str(directory.parent.parent / ".matplotlib")
    try:
        import matplotlib as mpl
        from matplotlib.backends.backend_agg import FigureCanvasAgg
        from matplotlib.dates import AutoDateLocator, DateFormatter
        from matplotlib.figure import Figure
        from matplotlib.ticker import StrMethodFormatter
    except ModuleNotFoundError as exc:
        raise ValueError("EDA charts need Matplotlib. Install requirements-eda.txt into the project .venv; no dataset download is needed.") from exc
    tables = analysis["tables"]
    blue, gold = "#156D85", "#E5A441"
    chart_index = 0

    def figure(size, title):
        result = Figure(figsize=size, layout="constrained")
        FigureCanvasAgg(result)
        result.suptitle(f"StreamCast · {title}\nTraining data only", fontsize=14, fontweight="bold")
        return result

    def save(fig):
        nonlocal chart_index
        fig.savefig(directory / CHARTS[chart_index][0], dpi=140, metadata={"Software": "StreamCast"})
        fig.clear()
        chart_index += 1

    with mpl.rc_context({"font.family": "DejaVu Sans", "font.size": 10, "axes.spines.top": False,
                         "axes.spines.right": False, "axes.grid": True, "grid.alpha": .17,
                         "figure.facecolor": "white", "axes.facecolor": "white"}):
        fig = figure((13, 4.8), "Hourly pickups across selected zones")
        ax = fig.subplots()
        hourly = tables["hourly_totals"]
        times = [row["pickup_hour_utc"].replace(tzinfo=timezone.utc) for row in hourly]
        ax.plot(times, [r["total_pickups"] for r in hourly], color=blue, linewidth=1.2)
        flagged = {row["pickup_hour_utc"] for row in tables["unusual_zone_hours"]}
        flagged_hours = [row for row in hourly if row["pickup_hour_utc"] in flagged]
        if flagged_hours:
            ax.scatter([row["pickup_hour_utc"].replace(tzinfo=timezone.utc) for row in flagged_hours],
                       [r["total_pickups"] for r in flagged_hours], s=15, color="#B94343", label="Contains a flagged zone peak", zorder=3)
            ax.legend(loc="upper right", fontsize=9)
        ax.xaxis.set_major_locator(AutoDateLocator(minticks=5, maxticks=9, tz=ZoneInfo(analysis["summary"]["timezone"])))
        ax.xaxis.set_major_formatter(DateFormatter("%b %d\n%H:%M", tz=ZoneInfo(analysis["summary"]["timezone"])))
        ax.set(xlabel="New York local time", ylabel="Pickups/hour, summed across selected zones", ylim=(0, None), xlim=(times[0], times[-1]))
        save(fig)

        fig = figure((18, 5), "Calendar profiles normalised by observed hours")
        left, right, weekend_ax = fig.subplots(1, 3)
        hours = tables["hour_of_day"]
        left.bar([r["hour"] for r in hours], [r["mean_total_pickups"] for r in hours], color=blue)
        left.set(xlabel="New York local hour", ylabel="Mean selected-zone pickups/hour", xticks=range(0, 24, 2))
        weekdays = tables["weekday"]
        bars = right.bar([r["weekday"] for r in weekdays], [r["mean_total_pickups"] for r in weekdays], color=gold)
        right.set_xticks([r["weekday"] for r in weekdays], [WEEKDAYS[r["weekday"]-1][:3] for r in weekdays])
        right.bar_label(bars, labels=[f"n={r['observed_hours']}h" for r in weekdays], fontsize=8, padding=3)
        right.margins(y=.18)
        right.set(xlabel="Local weekday; n = observed training hours", ylabel="Mean selected-zone pickups/hour")
        weekend = tables["weekend"]
        bars = weekend_ax.bar(range(len(weekend)), [r["mean_total_pickups"] for r in weekend], color=[blue, gold][:len(weekend)])
        weekend_ax.set_xticks(range(len(weekend)), ["Weekend" if r["is_weekend"] else "Weekday" for r in weekend])
        weekend_ax.bar_label(bars, labels=[f"n={r['observed_hours']}h" for r in weekend], fontsize=8, padding=3)
        weekend_ax.margins(y=.18)
        weekend_ax.set(xlabel="Observed training hours", ylabel="Mean selected-zone pickups/hour")
        save(fig)

        fig = figure((13, 9), "Selected-zone training volumes")
        ax = fig.subplots()
        zones = tables["zones"]
        bars = ax.barh(range(len(zones)), [r["total_pickups"] for r in zones], color=blue)
        ax.set_yticks(range(len(zones)), [f"{r['zone_id']} · {r['zone']}" for r in zones])
        ax.invert_yaxis()
        ax.bar_label(bars, labels=[f"{r['total_pickups']:,}" for r in zones], fontsize=9, padding=4)
        ax.set_xlim(0, max(1, max(r["total_pickups"] for r in zones)) * 1.18)
        ax.xaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))
        ax.set_xlabel("Training pickups; selection uses this period only")
        save(fig)

        fig = figure((16, 9), "Pickup-count distribution; zeros and peaks retained")
        left, right = fig.subplots(1, 2, gridspec_kw={"width_ratios": [1, 1.8]})
        freq = tables["count_frequencies"]
        left.hist([r["pickup_count"] for r in freq], weights=[r["zone_hours"] for r in freq], bins=40, color=blue, edgecolor="white")
        left.set(xlabel="Pickups in one zone/hour", ylabel="Number of training zone/hours")
        values = defaultdict(list)
        for row in tables["zone_count_frequencies"]:
            values[row["zone_id"]].extend([row["pickup_count"]] * row["zone_hours"])
        right.boxplot([values[r["zone_id"]] for r in zones], orientation="horizontal",
                      tick_labels=[f"{r['zone_id']} · {r['zone']}" for r in zones],
                      flierprops={"markersize": 2, "alpha": .4})
        right.invert_yaxis()
        right.set_xlabel("Pickups per zone/hour; standard 1.5×IQR whiskers")
        save(fig)

        fig = figure((13, 5), "Weekday × hour: mean selected-zone pickups/hour")
        ax = fig.subplots()
        matrix = [[math.nan] * 24 for _ in range(7)]
        for row in tables["weekday_hour"]:
            matrix[row["weekday"]-1][row["hour"]] = row["mean_total_pickups"]
        cmap = mpl.colormaps["YlGnBu"].with_extremes(bad="#E5E7EB")
        image = ax.imshow(matrix, aspect="auto", cmap=cmap)
        ax.grid(False)
        ax.set(xticks=range(0, 24, 2), yticks=range(7), yticklabels=WEEKDAYS,
               xlabel="New York local hour; unobserved cells are grey", ylabel="Local weekday")
        fig.colorbar(image, ax=ax, label="Mean pickups/hour across selected zones")
        save(fig)

        fig = figure((13, 6), "Daily means and observed training coverage")
        upper, lower = fig.subplots(2, 1, sharex=True, gridspec_kw={"height_ratios": [2, 1]})
        daily = tables["daily"]
        x = list(range(len(daily)))
        upper.plot(x, [r["mean_pickups_per_observed_hour"] for r in daily], marker="o", color=blue)
        upper.set_ylabel("Mean selected-zone pickups/hour")
        lower.bar(x, [r["observed_hours"] for r in daily], color=[gold if r["partial_day"] else blue for r in daily])
        lower.set(ylabel="Observed hours", xlabel="New York date; gold indicates a partial training day")
        ticks = sorted(set(list(range(0, len(daily), max(1, len(daily)//8))) + [len(daily)-1]))
        lower.set_xticks(ticks, [daily[i]["date"].strftime("%b %d") for i in ticks])
        save(fig)
        fig = figure((14, 9), "Zone × hour: mean pickups per zone/hour")
        ax = fig.subplots()
        index = {row["zone_id"]: i for i, row in enumerate(zones)}
        matrix = [[math.nan]*24 for _ in zones]
        for row in tables["zone_hour"]:
            matrix[index[row["zone_id"]]][row["hour"]] = row["mean_pickups"]
        image = ax.imshow(matrix, aspect="auto", cmap=mpl.colormaps["YlGnBu"].with_extremes(bad="#E5E7EB"))
        ax.grid(False)
        ax.set_xticks(range(0,24,2))
        ax.set_yticks(range(len(zones)), [f"{r['zone_id']} · {r['zone']}" for r in zones])
        ax.set_xlabel("New York local hour; unobserved cells are grey")
        fig.colorbar(image, ax=ax, label="Mean pickups per zone/hour")
        save(fig)
    return CHARTS


def write_report(directory: Path, analysis: dict, charts: list[tuple]) -> None:
    summary, tables = analysis["summary"], analysis["tables"]
    overall, interval = summary["overall"], summary["training_interval"]
    peak, weekday = summary["peak_mean_local_hour"], summary["highest_mean_weekday"]
    findings = [
        f"The mean hour-of-day profile peaks at {peak['hour']:02}:00 New York time: {peak['mean_total_pickups']:,.1f} pickups/hour across selected zones, based on {peak['observed_hours']} observed hours.",
        f"{weekday['weekday_name']} has the largest mean hourly total in this training sample ({weekday['mean_total_pickups']:,.1f}, from {weekday['observed_hours']} hours). This is descriptive, not a general weekday forecast.",
        f"{tables['zones'][0]['zone']} has the largest training pickup total ({tables['zones'][0]['total_pickups']:,}). These zones were selected for high training volume; the sample is not citywide.",
        f"There are {overall['zero_rows']:,} zero-count zone/hours out of {overall['rows']:,} ({overall['zero_fraction']:.2%}). Zeros remain in all distributions.",
        f"The per-zone upper-IQR rule flags {summary['unusual_zone_hours']['count']:,} zone/hours for review. Peaks can be legitimate; no records are removed.",
    ]
    findings += [f"{r['date']} contributes {r['observed_hours']} of {r['expected_calendar_hours']} local calendar hours. Compare daily means, not incomplete-day totals." for r in summary["partial_local_days"]]
    findings += [f"{'Weekend' if r['is_weekend'] else 'Weekday'} mean: {r['mean_total_pickups']:,.1f} pickups/hour across selected zones from {r['observed_hours']} observed hours." for r in tables["weekend"]]
    title = "StreamCast training-only exploratory analysis"
    window = f"New York interval [{interval['start_local_inclusive']}, {interval['end_local_exclusive']}); end excluded."
    scope = f"{overall['zones']} selected zones · {overall['hours']} hours · {overall['rows']:,} zone/hour rows · {overall['pickups']:,} observed pickups"
    markdown = [f"# {title}", "", window, "", scope, "", "## Findings", ""]
    markdown += [f"- {item}" for item in findings]
    markdown += ["", "## Integrity and interpretation", ""] + [f"- {item}" for item in summary["notes"]]
    markdown += ["", "## Charts", ""]
    for filename, label in charts:
        markdown += [f"### {label}", "", f"![{label}](charts/{filename})", ""]
    markdown += ["## Data tables", "", "CSV summaries are in tables/. The manifest records training source fingerprints and output hashes.", ""]
    (directory / "report.md").write_text("\n".join(markdown))
    write_json(directory / "summary.json", summary)
    sections = "".join(f'<section><h2>{escape(label)}</h2><img src="charts/{escape(filename)}" alt="{escape(label)}"></section>' for filename, label in charts)
    findings_html = "".join(f"<li>{escape(item)}</li>" for item in findings)
    notes_html = "".join(f"<li>{escape(item)}</li>" for item in summary["notes"])
    (directory / "report.html").write_text(f'''<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{escape(title)}</title><style>body{{font:16px/1.6 system-ui,sans-serif;max-width:1200px;margin:36px auto;padding:0 24px;color:#16313b;background:#f7fafb}}h1,h2{{line-height:1.2}}section{{background:white;padding:20px;margin:24px 0;border:1px solid #dce5e9;border-radius:10px}}img{{width:100%;height:auto}}li{{margin:8px 0}}</style>
<h1>{escape(title)}</h1><p>{escape(window)}</p><p><strong>{escape(scope)}</strong></p><h2>Findings</h2><ul>{findings_html}</ul>
<h2>Integrity and interpretation</h2><ul>{notes_html}</ul>{sections}<p>Local CSV summaries: tables/. Source fingerprints and output hashes: manifest.json.</p></html>''')

"""
Builder for the Kaggle notebook. Run:  python kaggle/_build_notebook.py
Produces: kaggle/industrial-iot-lakehouse.ipynb
This keeps the notebook JSON valid and easy to regenerate.
"""
import json
import os

cells = []


def md(*lines):
    text = "\n".join(lines)
    cells.append({"cell_type": "markdown", "id": f"cell-{len(cells):02d}",
                  "metadata": {}, "source": text})


def code(*lines):
    src = "\n".join(lines)
    cells.append({
        "cell_type": "code",
        "id": f"cell-{len(cells):02d}",
        "metadata": {},
        "execution_count": None,
        "outputs": [],
        "source": src,
    })


# ---------------------------------------------------------------- Banner (animated GIF hero)
md(
    '<div style="background:linear-gradient(135deg,#0f2027,#203a43,#2c5364);'
    'padding:30px;border-radius:14px;text-align:center;color:#ffffff;'
    'font-family:Segoe UI,Arial,sans-serif;">'
    '<img src="https://upload.wikimedia.org/wikipedia/commons/6/6d/Industrial_robots-transparent.gif" '
    'width="160" alt="Industrial robot arm" style="margin-bottom:8px;" />'
    '<h1 style="margin:0;font-size:34px;letter-spacing:1px;">⚙️ Industrial IoT Data Lakehouse</h1>'
    '<h3 style="margin:8px 0 0 0;font-weight:400;color:#9fd3c7;">Real-Time OEE &amp; Anomaly Detection on Machine Telemetry</h3>'
    '<p style="margin-top:14px;color:#cfe8e2;">Building a manufacturing lakehouse from scratch &nbsp;|&nbsp; '
    'DuckDB &nbsp;•&nbsp; Isolation Forest &nbsp;•&nbsp; ISO 22400 OEE</p>'
    '<p style="margin-top:10px;color:#9fd3c7;font-size:14px;">'
    '🙏 If you find this notebook useful, an <b>upvote</b> is much appreciated!</p>'
    '</div>'
)

md(
    '<div style="background:#eef6f5;border-left:6px solid #2c5364;padding:16px 20px;'
    'border-radius:6px;font-family:Segoe UI,Arial;color:#22333b;">'
    '<b>📌 Industrial IoT Data Lakehouse.</b> Manufacturing plants generate millions of sensor events per day from '
    'CNC machines, conveyors and HVAC units &mdash; but the data is trapped in proprietary SCADA/PLC systems. '
    'This notebook builds an <b>open lakehouse</b> that ingests that telemetry, organises it into a '
    '<b>Bronze → Silver → Gold</b> medallion, computes <b>real-time OEE</b> '
    '(Overall Equipment Effectiveness), and flags failing machines with an <b>Isolation Forest</b> &mdash; '
    'the early-warning signal that prevents costly unplanned downtime.</div>'
)

# ---------------------------------------------------------------- TOC
md(
    '<div style="background:#203a43;padding:8px 18px;border-radius:8px;color:#fff;font-family:Segoe UI,Arial;">'
    '<h2 style="margin:8px 0;">🧭 Table of Contents</h2></div>',
    "",
    "1. [Setup &amp; Imports](#sec1)",
    "2. [Simulating the Factory Floor (MQTT Telemetry)](#sec2)",
    "3. [Exploratory Data Analysis](#sec3)",
    "4. [Bronze → Silver → Gold (Medallion Pipeline)](#sec4)",
    "5. [Real-Time OEE Engine (ISO 22400)](#sec5)",
    "6. [Anomaly Detection with Isolation Forest](#sec6)",
    "7. [OEE Analytics &amp; Insights](#sec7)",
    "8. [Conclusion](#sec8)",
)


def header(anchor, num, title, subtitle):
    md(
        f'<a id="{anchor}"></a>',
        '<div style="background:linear-gradient(90deg,#2c5364,#203a43);padding:14px 22px;'
        'border-radius:8px;color:#fff;font-family:Segoe UI,Arial;">'
        f'<h2 style="margin:0;">{num} &nbsp;{title}</h2>'
        f'<p style="margin:6px 0 0 0;color:#9fd3c7;">{subtitle}</p></div>'
    )


# ---------------------------------------------------------------- 1. Setup
header("sec1", "1️⃣", "Setup &amp; Imports",
       "Everything is self-contained &mdash; no external dataset required.")
code(
    "import numpy as np",
    "import pandas as pd",
    "import matplotlib.pyplot as plt",
    "import matplotlib.ticker as mtick",
    "from sklearn.ensemble import IsolationForest",
    "",
    "plt.rcParams['figure.figsize'] = (11, 5)",
    "plt.rcParams['axes.grid'] = True",
    "plt.rcParams['grid.alpha'] = 0.25",
    "plt.rcParams['font.size'] = 11",
    "PALETTE = ['#2c5364', '#e07a5f', '#81b29a', '#f2cc8f', '#3d5a80']",
    "np.random.seed(42)",
    "print('Environment ready ✓')",
)

# ---------------------------------------------------------------- 2. Simulate
header("sec2", "2️⃣", "Simulating the Factory Floor",
       "12 machines across CNC / HVAC / Conveyor lines publishing 30-second telemetry windows.")
md(
    "Each machine reports four physical sensor channels (**temperature, vibration, spindle RPM, power draw**) "
    "plus production counters. We inject occasional **fault signatures** (overheating + heavy vibration + "
    "downtime) so the anomaly detector has something real to catch.")
code(
    "MACHINE_TYPES = ['CNC', 'HVAC', 'Conveyor']",
    "NOMINAL = {",
    "    'CNC':      {'temp': (35, 75),  'vib': (0.5, 4.5), 'rpm': (4000, 12000), 'pwr': (3, 15)},",
    "    'HVAC':     {'temp': (15, 40),  'vib': (0.2, 2.0), 'rpm': (800, 2400),   'pwr': (1, 8)},",
    "    'Conveyor': {'temp': (20, 55),  'vib': (0.3, 3.0), 'rpm': (200, 1500),   'pwr': (0.5, 6)},",
    "}",
    "FLEET = [f'{t}-{i:02d}' for t in MACHINE_TYPES for i in range(1, 5)]",
    "WINDOWS = 120          # 120 x 30s ≈ 1 hour of operation",
    "ANOMALY_RATE = 0.04",
    "",
    "def shift_for(hour):",
    "    return 'A' if 6 <= hour < 14 else ('B' if 14 <= hour < 22 else 'C')",
    "",
    "rows = []",
    "base = pd.Timestamp('2026-06-04 06:00:00')",
    "for w in range(WINDOWS):",
    "    ts = base + pd.Timedelta(seconds=30 * w)",
    "    for mid in FLEET:",
    "        mtype = mid.split('-')[0]",
    "        rng = NOMINAL[mtype]",
    "        fault = np.random.random() < ANOMALY_RATE",
    "        produced = np.random.randint(8, 16)",
    "        defective = np.random.choice([0, 1, 2], p=[0.88, 0.09, 0.03])",
    "        actual = np.random.choice([28, 29, 30, 30, 30])",
    "        temp = np.random.uniform(*rng['temp'])",
    "        vib  = np.random.uniform(*rng['vib'])",
    "        pwr  = np.random.uniform(*rng['pwr'])",
    "        rpm  = np.random.uniform(*rng['rpm'])",
    "        if fault:",
    "            temp, vib, pwr = rng['temp'][1]*1.4, rng['vib'][1]*2.2, rng['pwr'][1]*1.6",
    "            defective = np.random.randint(3, 7)",
    "            actual = np.random.randint(10, 20)",
    "        rows.append({",
    "            'machine_id': mid, 'machine_type': mtype, 'shift': shift_for(ts.hour),",
    "            'event_ts': ts, 'event_date': ts.date(),",
    "            'temperature_c': round(temp, 2), 'vibration_mm_s': round(vib, 2),",
    "            'spindle_rpm': int(rpm), 'power_kw': round(pwr, 2),",
    "            'units_produced': produced, 'units_defective': defective,",
    "            'planned_runtime_s': 30, 'actual_runtime_s': actual,",
    "        })",
    "",
    "bronze = pd.DataFrame(rows)",
    "print(f'Bronze (raw telemetry): {bronze.shape[0]:,} readings  x  {bronze.shape[1]} columns')",
    "bronze.head()",
)

# ---------------------------------------------------------------- 3. EDA
header("sec3", "3️⃣", "Exploratory Data Analysis",
       "Understand the sensor distributions and how the fleet behaves.")
code(
    "fig, axes = plt.subplots(2, 2, figsize=(13, 8))",
    "channels = [('temperature_c','Temperature (°C)'), ('vibration_mm_s','Vibration (mm/s)'),",
    "            ('spindle_rpm','Spindle RPM'), ('power_kw','Power (kW)')]",
    "for ax, (col, label) in zip(axes.ravel(), channels):",
    "    ax.hist(bronze[col], bins=40, color='#2c5364', alpha=0.85)",
    "    ax.set_title(label, fontweight='bold')",
    "fig.suptitle('Sensor Channel Distributions', fontsize=15, fontweight='bold')",
    "plt.tight_layout(); plt.show()",
)
code(
    "readings_by_type = bronze['machine_type'].value_counts()",
    "fig, ax = plt.subplots(1, 2, figsize=(13, 4.5))",
    "ax[0].bar(readings_by_type.index, readings_by_type.values, color=PALETTE)",
    "ax[0].set_title('Readings per Line', fontweight='bold')",
    "avg_temp = bronze.groupby('machine_type')['temperature_c'].mean()",
    "ax[1].bar(avg_temp.index, avg_temp.values, color=PALETTE)",
    "ax[1].set_title('Average Temperature by Line', fontweight='bold'); ax[1].set_ylabel('°C')",
    "plt.tight_layout(); plt.show()",
)
md(
    "A correlation heatmap reveals how the sensor channels move together &mdash; fault windows push "
    "temperature, vibration and power up at the same time, which is exactly the joint signal the "
    "Isolation Forest will key on.")
code(
    "corr = bronze[['temperature_c','vibration_mm_s','spindle_rpm','power_kw',",
    "               'units_defective','actual_runtime_s']].corr()",
    "fig, ax = plt.subplots(figsize=(7.5, 6))",
    "im = ax.imshow(corr, cmap='YlGnBu', vmin=-1, vmax=1)",
    "ax.set_xticks(range(len(corr))); ax.set_xticklabels(corr.columns, rotation=45, ha='right')",
    "ax.set_yticks(range(len(corr))); ax.set_yticklabels(corr.columns)",
    "for i in range(len(corr)):",
    "    for j in range(len(corr)):",
    "        ax.text(j, i, f'{corr.iloc[i,j]:.2f}', ha='center', va='center', fontsize=9)",
    "fig.colorbar(im, fraction=0.046, pad=0.04)",
    "ax.set_title('Sensor Correlation Heatmap', fontweight='bold'); plt.tight_layout(); plt.show()",
)

# ---------------------------------------------------------------- 4. Medallion
header("sec4", "4️⃣", "Bronze → Silver → Gold",
       "The medallion architecture: raw → validated/enriched → business-level aggregates.")
md(
    '<table style="font-family:Segoe UI,Arial;border-collapse:collapse;">'
    '<tr style="background:#2c5364;color:#fff;"><th style="padding:8px 16px;">Layer</th>'
    '<th style="padding:8px 16px;">Contents</th></tr>'
    '<tr><td style="padding:8px 16px;"><b>🥉 Bronze</b></td>'
    '<td style="padding:8px 16px;">Raw MQTT telemetry exactly as received (audit / replay)</td></tr>'
    '<tr style="background:#eef6f5;"><td style="padding:8px 16px;"><b>🥈 Silver</b></td>'
    '<td style="padding:8px 16px;">Validated + enriched with anomaly score &amp; flag</td></tr>'
    '<tr><td style="padding:8px 16px;"><b>🥇 Gold</b></td>'
    '<td style="padding:8px 16px;">Aggregated OEE per machine / shift / date</td></tr></table>'
)
code(
    "# --- Schema validation: drop physically-impossible rows to a dead-letter queue ---",
    "def physical_max(row):",
    "    return NOMINAL[row['machine_type']]['temp'][1] * 3",
    "",
    "valid_mask = bronze.apply(lambda r: r['temperature_c'] <= physical_max(r), axis=1)",
    "silver = bronze[valid_mask].copy()",
    "dead_letter = bronze[~valid_mask]",
    "print(f'Silver rows: {len(silver):,}   |   Dead-letter rows: {len(dead_letter)}')",
)

# ---------------------------------------------------------------- 5. OEE
header("sec5", "5️⃣", "Real-Time OEE Engine",
       "OEE = Availability × Performance × Quality  (ISO 22400)")
md(
    "- **Availability** = actual runtime ÷ planned runtime  \n"
    "- **Performance**  = units produced ÷ ideal units  \n"
    "- **Quality**      = good units ÷ total units  \n\n"
    "World-class OEE is ~85%. Anything that drags a factor down points at a specific loss "
    "(downtime, slow cycles, or scrap).")
code(
    "IDEAL_UNITS = 15  # theoretical max units per 30s window",
    "silver['availability'] = silver['actual_runtime_s'] / silver['planned_runtime_s']",
    "silver['performance']  = (silver['units_produced'] / IDEAL_UNITS).clip(upper=1.0)",
    "silver['quality']      = (silver['units_produced'] - silver['units_defective']) / silver['units_produced']",
    "silver['oee']          = silver['availability'] * silver['performance'] * silver['quality']",
    "",
    "print('Plant-wide OEE factors')",
    "silver[['availability','performance','quality','oee']].mean().round(3)",
)
code(
    "factors = silver[['availability','performance','quality','oee']].mean()",
    "fig, ax = plt.subplots(figsize=(9, 4.8))",
    "bars = ax.bar(factors.index, factors.values, color=['#81b29a','#f2cc8f','#3d5a80','#e07a5f'])",
    "ax.axhline(0.85, color='red', ls='--', lw=1.3, label='World-class (85%)')",
    "ax.yaxis.set_major_formatter(mtick.PercentFormatter(1.0))",
    "ax.set_ylim(0, 1); ax.set_title('Plant-Wide OEE Breakdown', fontweight='bold'); ax.legend()",
    "for b, v in zip(bars, factors.values):",
    "    ax.text(b.get_x()+b.get_width()/2, v+0.01, f'{v:.1%}', ha='center', fontweight='bold')",
    "plt.tight_layout(); plt.show()",
)

# ---------------------------------------------------------------- 6. Anomaly
header("sec6", "6️⃣", "Anomaly Detection — Isolation Forest",
       "Unsupervised early-warning on the four sensor channels.")
md(
    "An **Isolation Forest** isolates outliers by randomly partitioning the feature space &mdash; "
    "anomalous points get isolated in fewer splits. It needs no labels, which is perfect for "
    "predictive maintenance where failures are rare and rarely tagged.")
code(
    "FEATURES = ['temperature_c','vibration_mm_s','spindle_rpm','power_kw']",
    "iso = IsolationForest(n_estimators=120, contamination=0.05, random_state=42)",
    "iso.fit(silver[FEATURES])",
    "silver['anomaly_score'] = iso.decision_function(silver[FEATURES]).round(4)",
    "silver['is_anomaly'] = iso.predict(silver[FEATURES]) == -1",
    "n_anom = int(silver['is_anomaly'].sum())",
    "print(f'Flagged {n_anom} anomalies out of {len(silver):,} readings ({n_anom/len(silver):.1%})')",
)
code(
    "fig, ax = plt.subplots(figsize=(11, 5.5))",
    "ok = silver[~silver['is_anomaly']]",
    "bad = silver[silver['is_anomaly']]",
    "ax.scatter(ok['temperature_c'], ok['vibration_mm_s'], s=14, alpha=0.5,",
    "           color='#2c5364', label='Normal')",
    "ax.scatter(bad['temperature_c'], bad['vibration_mm_s'], s=55, alpha=0.9,",
    "           color='#e07a5f', edgecolor='k', label='Anomaly')",
    "ax.set_xlabel('Temperature (°C)'); ax.set_ylabel('Vibration (mm/s)')",
    "ax.set_title('Isolation Forest — Temperature vs Vibration', fontweight='bold'); ax.legend()",
    "plt.tight_layout(); plt.show()",
)
code(
    "# Anomaly score distribution: the left tail is where failures live",
    "fig, ax = plt.subplots(figsize=(11, 4.5))",
    "ax.hist(silver['anomaly_score'], bins=50, color='#3d5a80', alpha=0.85)",
    "ax.axvline(0, color='red', ls='--', label='Decision boundary')",
    "ax.set_title('Anomaly Score Distribution', fontweight='bold')",
    "ax.set_xlabel('decision_function (higher = more normal)'); ax.legend()",
    "plt.tight_layout(); plt.show()",
)

# ---------------------------------------------------------------- 7. Analytics
header("sec7", "7️⃣", "OEE Analytics &amp; Insights",
       "Roll up to the Gold layer and find the machines that need attention.")
code(
    "gold = silver.groupby(['machine_id','machine_type','shift','event_date']).agg(",
    "    availability=('availability','mean'),",
    "    performance=('performance','mean'),",
    "    quality=('quality','mean'),",
    "    oee=('oee','mean'),",
    "    total_units=('units_produced','sum'),",
    "    defective_units=('units_defective','sum'),",
    "    anomaly_count=('is_anomaly','sum'),",
    ").reset_index().round(4)",
    "gold.sort_values('oee').head(12)",
)
code(
    "machine_oee = gold.groupby('machine_id')['oee'].mean().sort_values()",
    "colors = ['#e07a5f' if v < machine_oee.median() else '#81b29a' for v in machine_oee.values]",
    "fig, ax = plt.subplots(figsize=(11, 6))",
    "ax.barh(machine_oee.index, machine_oee.values, color=colors)",
    "ax.xaxis.set_major_formatter(mtick.PercentFormatter(1.0))",
    "ax.set_title('OEE Leaderboard — lowest performers in orange', fontweight='bold')",
    "ax.set_xlabel('OEE'); plt.tight_layout(); plt.show()",
)
code(
    "line_summary = gold.groupby('machine_type').agg(",
    "    avg_oee=('oee','mean'), units=('total_units','sum'),",
    "    defects=('defective_units','sum'), anomalies=('anomaly_count','sum')).round(3)",
    "print('Production line summary'); line_summary",
)

# ---------------------------------------------------------------- 8. Conclusion
header("sec8", "8️⃣", "Conclusion",
       "From raw sensor noise to an actionable maintenance signal.")
md(
    '<div style="background:#eef6f5;border-left:6px solid #81b29a;padding:18px 22px;'
    'border-radius:6px;font-family:Segoe UI,Arial;color:#22333b;">'
    "<b>✅ What we built:</b>"
    "<ul>"
    "<li>A self-contained <b>IIoT lakehouse</b> with a Bronze → Silver → Gold medallion.</li>"
    "<li>A <b>real-time OEE engine</b> (Availability × Performance × Quality, ISO 22400).</li>"
    "<li>An <b>Isolation Forest</b> that flags failing machines with no labels required.</li>"
    "<li>Gold-layer analytics that rank machines and lines by OEE to target maintenance.</li>"
    "</ul>"
    "<b>🚀 Next steps:</b> stream from a real Mosquitto broker, persist Gold to DuckDB/Iceberg, "
    "and serve the metrics through the project's FastAPI dashboard endpoints."
    "</div>"
)
# ---------------------------------------------------------------- Thank-you (animated GIF)
md(
    '<div style="text-align:center;font-family:Segoe UI,Arial;margin-top:24px;">'
    '<img src="https://media.giphy.com/media/3o6Zt6KHxJTbXCnSvu/giphy.gif" '
    'width="360" alt="Thank you" style="border-radius:12px;" />'
    '<div style="background:linear-gradient(90deg,#2c5364,#203a43);padding:18px 22px;'
    'border-radius:10px;color:#fff;margin-top:14px;">'
    '<h2 style="margin:0;">🙏 Thank You for Reading!</h2>'
    '<p style="margin:8px 0 0 0;color:#9fd3c7;">If you found this notebook useful, an '
    '<b>upvote</b> is much appreciated &mdash; happy learning! ⚙️</p>'
    '</div></div>'
)

# ---------------------------------------------------------------- write
notebook = {
    "cells": cells,
    "metadata": {
        "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
        "language_info": {"name": "python", "version": "3.11"},
    },
    "nbformat": 4,
    "nbformat_minor": 5,
}

out = os.path.join(os.path.dirname(__file__), "industrial-iot-lakehouse.ipynb")
with open(out, "w", encoding="utf-8") as f:
    json.dump(notebook, f, indent=1, ensure_ascii=False)
print(f"Wrote {out} with {len(cells)} cells")

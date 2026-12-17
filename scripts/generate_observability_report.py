"""Tạo báo cáo Data Observability & dbt Test Health dạng HTML tĩnh (Zero-Lock-in, GitHub Pages ready)."""

from __future__ import annotations

import argparse
import html
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parent.parent
EXTRACTOR_DIR = PROJECT_ROOT / "extractor"
if str(EXTRACTOR_DIR) not in sys.path:
    sys.path.insert(0, str(EXTRACTOR_DIR))

from warehouse_loader import get_duckdb_path  # noqa: E402


def _load_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def _fetch_health_row(duckdb_path: Path) -> dict[str, Any]:
    if not duckdb_path.exists():
        return {}
    with duckdb.connect(str(duckdb_path), read_only=True) as con:
        con.execute("SET TimeZone = 'UTC'")
        try:
            rel = con.execute("SELECT * FROM TRANSFORMED.mart_pipeline_health LIMIT 1")
            cols = [desc[0].lower() for desc in rel.description]
            row = rel.fetchone()
            return dict(zip(cols, row)) if row else {}
        except Exception:
            return {}


def _fetch_ml_metrics(duckdb_path: Path) -> list[dict[str, Any]]:
    if not duckdb_path.exists():
        return []
    with duckdb.connect(str(duckdb_path), read_only=True) as con:
        con.execute("SET TimeZone = 'UTC'")
        try:
            rel = con.execute(
                """
                SELECT
                    model_name, is_selected, train_rows, val_rows,
                    val_mae_kmh, val_rmse_kmh, val_r2, data_source
                FROM TRANSFORMED.ML_MODEL_METRICS
                ORDER BY val_mae_kmh
                """
            )
            cols = [desc[0].lower() for desc in rel.description]
            return [dict(zip(cols, r)) for r in rel.fetchall()]
        except Exception:
            return []


def _load_freshness_results(dbt_target: Path) -> list[dict[str, Any]]:
    payload = _load_json(dbt_target / "sources.json")
    rows: list[dict[str, Any]] = []
    for item in payload.get("results", []):
        uid = str(item.get("unique_id", ""))
        status = str(item.get("status", "unknown")).upper()
        max_loaded = str(item.get("max_loaded_at") or "N/A")
        snap_s = item.get("max_loaded_at_time_ago_in_s")
        age_str = f"{float(snap_s) / 60.0:.1f} min" if snap_s is not None else "N/A"
        rows.append(
            {
                "source": uid.replace("source.flight_tracker_dbt.", ""),
                "status": status,
                "max_loaded": max_loaded[:19].replace("T", " "),
                "age": age_str,
            }
        )
    return rows


def generate_observability_report(
    out_dir: Path,
    target_dir: Path | None = None,
    duckdb_path: Path | None = None,
    repo_url: str = "https://github.com/longieoo/flight-tracker-pipeline",
) -> Path:
    dbt_target = target_dir or (PROJECT_ROOT / "flight_dbt" / "target")
    db_file = duckdb_path or get_duckdb_path()
    out_dir.mkdir(parents=True, exist_ok=True)

    manifest = _load_json(dbt_target / "manifest.json")
    run_results = _load_json(dbt_target / "run_results.json")
    health = _fetch_health_row(db_file)
    ml_rows = _fetch_ml_metrics(db_file)
    freshness_rows = _load_freshness_results(dbt_target)

    nodes: dict[str, Any] = manifest.get("nodes", {})
    models = [n for n in nodes.values() if n.get("resource_type") == "model"]
    tests = [n for n in nodes.values() if n.get("resource_type") == "test"]
    snapshots = [n for n in nodes.values() if n.get("resource_type") == "snapshot"]
    contracted_models = [
        m.get("name", "")
        for m in models
        if (m.get("config") or {}).get("contract", {}).get("enforced") is True
    ]

    results = run_results.get("results", [])
    passed_cnt = sum(1 for r in results if r.get("status") in {"pass", "success"})
    failed_cnt = sum(1 for r in results if r.get("status") in {"fail", "error"})
    warn_cnt = sum(1 for r in results if r.get("status") == "warn")
    total_results = len(results)

    rows_html = []
    for res in sorted(results, key=lambda x: float(x.get("execution_time") or 0.0), reverse=True)[:40]:
        uid = str(res.get("unique_id", ""))
        node_meta = nodes.get(uid, {})
        name = html.escape(str(node_meta.get("name") or uid.split(".")[-1]))
        rtype = html.escape(str(node_meta.get("resource_type") or "node"))
        status = html.escape(str(res.get("status", "unknown")).upper())
        exec_s = f"{float(res.get('execution_time') or 0.0):.3f}s"
        badge_cls = "ok" if res.get("status") in {"pass", "success"} else ("warn" if res.get("status") == "warn" else "err")
        rows_html.append(
            f"<tr><td>{name}</td><td><code>{rtype}</code></td>"
            f"<td><span class='badge {badge_cls}'>{status}</span></td><td>{exec_s}</td></tr>"
        )

    health_status = str(health.get("health_status", "HEALTHY" if failed_cnt == 0 else "DEGRADED"))
    status_cls = "ok" if health_status == "HEALTHY" else ("warn" if health_status == "WARN" else "err")
    generated_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    cards = [
        ("Pipeline Health", health_status),
        ("dbt Models", f"{len(models)}"),
        ("Enforced Contracts", f"{len(contracted_models)}"),
        ("SCD2 Snapshots", f"{len(snapshots)}"),
        ("Configured Tests", f"{len(tests)}"),
        ("Last Run Results", f"{passed_cnt}/{total_results} PASS ({failed_cnt} fail, {warn_cnt} warn)"),
        ("Flights Enriched", f"{health.get('total_flights', 0):,}"),
        ("Verified Routes %", f"{health.get('verified_route_pct', 0)}%"),
        ("Fact States", f"{health.get('total_fact_states', 0):,}"),
        ("3D SIGMET Alerts", f"{health.get('total_weather_alerts', 0):,}"),
    ]

    ml_section_html = ""
    if ml_rows:
        total_segments = int(ml_rows[0].get("train_rows") or 0) + int(ml_rows[0].get("val_rows") or 0)
        best_mae = min(float(r.get("val_mae_kmh") or 0.0) for r in ml_rows)
        r2_vals = [float(r["val_r2"]) for r in ml_rows if r.get("val_r2") is not None]
        best_r2 = max(r2_vals) if r2_vals else 0.0
        cards.extend(
            [
                ("ML Trajectory Segments", f"{total_segments:,}"),
                ("Best ML Val MAE / R²", f"{best_mae:.2f} km/h | R² {best_r2:.4f}"),
            ]
        )
        ml_tr_list = []
        for r in ml_rows:
            sel_badge = "<span class='badge ok'>SELECTED</span>" if r.get("is_selected") else "<span class='badge'>BENCHMARK</span>"
            segs = f"{int(r.get('train_rows') or 0):,} / {int(r.get('val_rows') or 0):,}"
            mae_str = f"{float(r['val_mae_kmh']):.3f}" if r.get("val_mae_kmh") is not None else "N/A"
            rmse_str = f"{float(r['val_rmse_kmh']):.3f}" if r.get("val_rmse_kmh") is not None else "N/A"
            r2_str = f"{float(r['val_r2']):.4f}" if r.get("val_r2") is not None else "N/A"
            ml_tr_list.append(
                f"<tr><td><code>{html.escape(str(r.get('model_name', '')))}</code></td>"
                f"<td>{sel_badge}</td><td>{segs}</td><td>{mae_str}</td><td>{rmse_str}</td>"
                f"<td>{r2_str}</td><td><code>{html.escape(str(r.get('data_source', '')))}</code></td></tr>"
            )
        ml_section_html = f"""
    <section class="panel">
      <h2>Aviation AI/ML Model Comparison (ML_MODEL_METRICS)</h2>
      <table>
        <thead><tr><th>Model</th><th>Status</th><th>Train / Val Segments</th><th>Val MAE (km/h)</th><th>Val RMSE (km/h)</th><th>Val R²</th><th>Data Source</th></tr></thead>
        <tbody>{"".join(ml_tr_list)}</tbody>
      </table>
    </section>"""

    freshness_section_html = ""
    if freshness_rows:
        fresh_pass = sum(1 for r in freshness_rows if r["status"] == "PASS")
        cards.append(("Source Freshness", f"{fresh_pass}/{len(freshness_rows)} PASS"))
        f_trs = []
        for r in freshness_rows:
            st_cls = "ok" if r["status"] == "PASS" else ("warn" if r["status"] == "WARN" else "err")
            f_trs.append(
                f"<tr><td><code>{html.escape(r['source'])}</code></td>"
                f"<td><span class='badge {st_cls}'>{html.escape(r['status'])}</span></td>"
                f"<td>{html.escape(r['max_loaded'])}</td><td>{html.escape(r['age'])}</td></tr>"
            )
        freshness_section_html = f"""
    <section class="panel">
      <h2>Source Freshness (sources.json)</h2>
      <table>
        <thead><tr><th>Source</th><th>Status</th><th>Max Loaded UTC</th><th>Age</th></tr></thead>
        <tbody>{"".join(f_trs)}</tbody>
      </table>
    </section>"""

    cards_html = "\n".join(
        f"<div class='card'><div class='label'>{html.escape(k)}</div><div class='val'>{html.escape(v)}</div></div>"
        for k, v in cards
    )
    contracts_pills = " ".join(f"<span class='pill'>{html.escape(name)}</span>" for name in sorted(contracted_models))

    page = f"""<!DOCTYPE html>
<html lang="vi">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Flight Tracker - Data Observability Report</title>
  <style>
    :root {{
      --bg: #0b1020; --panel: #131b31; --border: #233154; --text: #e6ecf8;
      --muted: #93a4c8; --accent: #38bdf8; --ok: #22c55e; --warn: #f59e0b; --err: #ef4444;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0; font-family: Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
      background: var(--bg); color: var(--text); line-height: 1.5; padding: 28px;
    }}
    .wrap {{ max-width: 1120px; margin: 0 auto; }}
    header {{ display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 16px; margin-bottom: 24px; }}
    h1 {{ margin: 0; font-size: 1.65rem; }}
    .sub {{ color: var(--muted); font-size: 0.92rem; margin-top: 4px; }}
    .nav a {{
      display: inline-block; padding: 8px 14px; border-radius: 8px; text-decoration: none;
      color: var(--text); background: var(--panel); border: 1px solid var(--border); margin-left: 8px; font-size: 0.9rem;
    }}
    .nav a:hover {{ border-color: var(--accent); color: var(--accent); }}
    .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(195px, 1fr)); gap: 14px; margin-bottom: 24px; }}
    .card {{ background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 14px 16px; }}
    .label {{ color: var(--muted); font-size: 0.8rem; text-transform: uppercase; letter-spacing: .04em; }}
    .val {{ font-size: 1.3rem; font-weight: 700; margin-top: 4px; }}
    .panel {{ background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 18px; margin-bottom: 20px; }}
    h2 {{ margin: 0 0 12px 0; font-size: 1.1rem; }}
    .pill {{ display: inline-block; padding: 4px 10px; border-radius: 999px; background: rgba(56, 189, 248, .15); color: var(--accent); font-size: 0.85rem; margin: 2px 6px 2px 0; border: 1px solid rgba(56, 189, 248, .35); }}
    .badge {{ padding: 2px 8px; border-radius: 6px; font-size: 0.78rem; font-weight: 600; }}
    .badge.ok {{ background: rgba(34, 197, 94, .18); color: var(--ok); }}
    .badge.warn {{ background: rgba(245, 158, 11, .18); color: var(--warn); }}
    .badge.err {{ background: rgba(239, 68, 68, .18); color: var(--err); }}
    table {{ width: 100%; border-collapse: collapse; font-size: 0.9rem; }}
    th, td {{ text-align: left; padding: 9px 10px; border-bottom: 1px solid var(--border); }}
    th {{ color: var(--muted); font-weight: 600; }}
    code {{ color: var(--accent); }}
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div>
        <h1>Flight Tracker - Data Observability Report <span class="badge {status_cls}">{html.escape(health_status)}</span></h1>
        <div class="sub">Generated: {html.escape(generated_utc)} | Snapshot UTC: {html.escape(str(health.get("checked_at_utc", "N/A")))}</div>
      </div>
      <div class="nav">
        <a href="./index.html">dbt Docs &amp; Lineage Graph</a>
        <a href="{html.escape(repo_url)}" target="_blank" rel="noopener">GitHub Repository</a>
      </div>
    </header>

    <section class="grid">{cards_html}</section>
    {ml_section_html}
    {freshness_section_html}
    <section class="panel">
      <h2>Enforced dbt Model Contracts ({len(contracted_models)})</h2>
      <div>{contracts_pills or "<span class='sub'>No contracts detected</span>"}</div>
    </section>

    <section class="panel">
      <h2>Top Execution Breakdown (run_results.json)</h2>
      <table>
        <thead><tr><th>Node</th><th>Type</th><th>Status</th><th>Duration</th></tr></thead>
        <tbody>
          {"".join(rows_html) if rows_html else "<tr><td colspan='4'>Chưa có run_results.json</td></tr>"}
        </tbody>
      </table>
    </section>
  </div>
</body>
</html>
"""
    out_file = out_dir / "observability.html"
    out_file.write_text(page, encoding="utf-8")
    return out_file


def main() -> None:
    parser = argparse.ArgumentParser(description="Tạo báo cáo Data Observability HTML tĩnh.")
    parser.add_argument("--out-dir", type=Path, default=PROJECT_ROOT / "_site")
    parser.add_argument("--target-dir", type=Path, default=PROJECT_ROOT / "flight_dbt" / "target")
    parser.add_argument("--duckdb-path", type=Path, default=None)
    args = parser.parse_args()

    out_file = generate_observability_report(
        out_dir=args.out_dir,
        target_dir=args.target_dir,
        duckdb_path=args.duckdb_path,
    )
    print(f"Đã tạo báo cáo Observability tại: {out_file}")


if __name__ == "__main__":
    main()

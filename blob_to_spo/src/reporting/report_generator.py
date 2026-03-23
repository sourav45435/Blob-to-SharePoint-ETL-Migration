"""
report_generator.py
-------------------
Generates three report artefacts after each pipeline run:

  1. output/run_<run_id>_manifest.json  – Full machine-readable run manifest
  2. output/run_<run_id>_failures.csv   – CSV of every failed / skipped document
  3. output/run_<run_id>_report.html    – Human-readable HTML summary report
"""

import csv
import json
import os
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

try:
    import humanize
    _HAS_HUMANIZE = True
except ImportError:
    _HAS_HUMANIZE = False

from jinja2 import Environment, BaseLoader

from config.logging_config import get_logger
from src.connector.blob_connector import BlobDocument
from src.importer.migration_api import JobResult, JobState
from src.packager.package_assembler import MigrationPackage, AssemblyResult

logger = get_logger(__name__)


# ---------------------------------------------------------------------------
# HTML template (inline Jinja2 — no external file dependency)
# ---------------------------------------------------------------------------
_HTML_TEMPLATE = """
<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8"/>
  <meta name="viewport" content="width=device-width, initial-scale=1.0"/>
  <title>Migration Report — {{ run_id }}</title>
  <style>
    /* ── Reset & base ───────────────────────────────────────────────── */
    *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
    body {
      font-family: 'Segoe UI', system-ui, -apple-system, sans-serif;
      font-size: 14px; line-height: 1.6;
      background: #f0f2f5; color: #1a1a2e;
    }
    a { color: #0078d4; text-decoration: none; }
    a:hover { text-decoration: underline; }

    /* ── Layout ─────────────────────────────────────────────────────── */
    .page-wrapper { max-width: 1200px; margin: 0 auto; padding: 32px 24px; }

    /* ── Header ─────────────────────────────────────────────────────── */
    .header {
      background: linear-gradient(135deg, #0078d4 0%, #004e8c 100%);
      color: #fff; border-radius: 12px; padding: 32px 40px; margin-bottom: 28px;
    }
    .header h1 { font-size: 26px; font-weight: 700; letter-spacing: -0.5px; }
    .header .meta { margin-top: 8px; font-size: 13px; opacity: 0.85; }
    .header .meta span { margin-right: 24px; }
    .badge {
      display: inline-block; padding: 2px 10px; border-radius: 12px;
      font-size: 12px; font-weight: 600; text-transform: uppercase;
    }
    .badge-success { background: #d4edda; color: #155724; }
    .badge-warning { background: #fff3cd; color: #856404; }
    .badge-danger  { background: #f8d7da; color: #721c24; }
    .badge-info    { background: #d1ecf1; color: #0c5460; }

    /* ── KPI Cards ──────────────────────────────────────────────────── */
    .kpi-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
      gap: 16px; margin-bottom: 28px;
    }
    .kpi-card {
      background: #fff; border-radius: 10px; padding: 20px 24px;
      box-shadow: 0 1px 4px rgba(0,0,0,.08);
      border-top: 4px solid #0078d4;
    }
    .kpi-card.green  { border-top-color: #107c10; }
    .kpi-card.red    { border-top-color: #d13438; }
    .kpi-card.orange { border-top-color: #ff8c00; }
    .kpi-card.grey   { border-top-color: #8a8886; }
    .kpi-label { font-size: 12px; color: #605e5c; text-transform: uppercase;
                 letter-spacing: .5px; font-weight: 600; }
    .kpi-value { font-size: 32px; font-weight: 700; margin-top: 4px; color: #1a1a2e; }
    .kpi-sub   { font-size: 12px; color: #8a8886; margin-top: 2px; }

    /* ── Section cards ──────────────────────────────────────────────── */
    .card {
      background: #fff; border-radius: 10px; padding: 24px;
      box-shadow: 0 1px 4px rgba(0,0,0,.08); margin-bottom: 24px;
    }
    .card h2 {
      font-size: 16px; font-weight: 700; margin-bottom: 16px;
      padding-bottom: 10px; border-bottom: 2px solid #f0f2f5;
      color: #0078d4;
    }

    /* ── Tables ─────────────────────────────────────────────────────── */
    table { width: 100%; border-collapse: collapse; font-size: 13px; }
    th {
      background: #f0f2f5; color: #323130; font-weight: 600;
      padding: 10px 14px; text-align: left;
    }
    td { padding: 9px 14px; border-bottom: 1px solid #f0f2f5; }
    tr:last-child td { border-bottom: none; }
    tr:hover td { background: #f7f9fc; }
    .mono { font-family: 'Cascadia Code', 'Consolas', monospace; font-size: 12px; }
    .truncate { max-width: 340px; overflow: hidden; text-overflow: ellipsis;
                white-space: nowrap; }

    /* ── Progress bar ───────────────────────────────────────────────── */
    .progress-wrap { background: #f0f2f5; border-radius: 6px; height: 10px;
                     overflow: hidden; margin-top: 6px; }
    .progress-bar  { height: 100%; border-radius: 6px;
                     background: linear-gradient(90deg, #107c10, #00b050); }

    /* ── Status pill ────────────────────────────────────────────────── */
    .pill {
      display: inline-block; padding: 2px 8px; border-radius: 10px;
      font-size: 11px; font-weight: 600; text-transform: uppercase;
    }
    .pill-success { background: #dff6dd; color: #107c10; }
    .pill-failed  { background: #fde7e9; color: #d13438; }
    .pill-skipped { background: #eff6fc; color: #0078d4; }
    .pill-pending { background: #fff4ce; color: #835b00; }

    /* ── Footer ─────────────────────────────────────────────────────── */
    .footer { text-align: center; font-size: 12px; color: #8a8886; margin-top: 32px; }
  </style>
</head>
<body>
<div class="page-wrapper">

  <!-- Header -->
  <div class="header">
    <h1>📦 Azure Blob → SharePoint Migration Report</h1>
    <div class="meta">
      <span>🆔 Run ID: <strong>{{ run_id }}</strong></span>
      <span>📅 Generated: <strong>{{ generated_at }}</strong></span>
      <span>
        Status:
        {% if summary.failed == 0 %}
          <span class="badge badge-success">✅ Success</span>
        {% elif summary.success > 0 %}
          <span class="badge badge-warning">⚠️ Partial</span>
        {% else %}
          <span class="badge badge-danger">❌ Failed</span>
        {% endif %}
      </span>
    </div>
  </div>

  <!-- KPI Cards -->
  <div class="kpi-grid">
    <div class="kpi-card">
      <div class="kpi-label">Total Documents</div>
      <div class="kpi-value">{{ summary.total }}</div>
      <div class="kpi-sub">{{ summary.total_size_human }} total</div>
    </div>
    <div class="kpi-card green">
      <div class="kpi-label">Migrated</div>
      <div class="kpi-value">{{ summary.success }}</div>
      <div class="kpi-sub">{{ summary.success_pct }}% success rate</div>
    </div>
    <div class="kpi-card red">
      <div class="kpi-label">Failed</div>
      <div class="kpi-value">{{ summary.failed }}</div>
      <div class="kpi-sub">Require attention</div>
    </div>
    <div class="kpi-card orange">
      <div class="kpi-label">Skipped</div>
      <div class="kpi-value">{{ summary.skipped }}</div>
      <div class="kpi-sub">Excluded or already migrated</div>
    </div>
    <div class="kpi-card grey">
      <div class="kpi-label">Packages</div>
      <div class="kpi-value">{{ summary.packages }}</div>
      <div class="kpi-sub">SPMT packages submitted</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Duration</div>
      <div class="kpi-value">{{ summary.duration }}</div>
      <div class="kpi-sub">Wall-clock time</div>
    </div>
  </div>

  <!-- Overall Progress -->
  <div class="card">
    <h2>📊 Migration Progress</h2>
    {% set pct = summary.success_pct | int %}
    <div style="margin-bottom:8px; font-size:13px;">
      <strong>{{ summary.success }}</strong> of <strong>{{ summary.total }}</strong>
      documents successfully migrated
    </div>
    <div class="progress-wrap">
      <div class="progress-bar" style="width: {{ pct }}%;"></div>
    </div>
    <div style="margin-top:6px; font-size:12px; color:#605e5c;">
      {{ pct }}% complete
    </div>
  </div>

  <!-- File Type Breakdown -->
  <div class="card">
    <h2>📁 Breakdown by File Type</h2>
    <table>
      <tr><th>Extension</th><th>Count</th><th>Total Size</th><th>Migrated</th><th>Failed</th></tr>
      {% for row in by_extension %}
      <tr>
        <td><span class="pill pill-info">{{ row.ext }}</span></td>
        <td>{{ row.count }}</td>
        <td>{{ row.size_human }}</td>
        <td><span class="pill pill-success">{{ row.success }}</span></td>
        <td>
          {% if row.failed > 0 %}
          <span class="pill pill-failed">{{ row.failed }}</span>
          {% else %}<span class="pill pill-success">0</span>{% endif %}
        </td>
      </tr>
      {% endfor %}
    </table>
  </div>

  <!-- Package Summary -->
  <div class="card">
    <h2>📦 Package Summary</h2>
    <table>
      <tr>
        <th>Package ID</th><th>Files</th><th>Package Size</th>
        <th>Status</th><th>Job ID</th><th>Job State</th>
      </tr>
      {% for row in packages %}
      <tr>
        <td class="mono truncate" title="{{ row.package_id }}">{{ row.package_id }}</td>
        <td>{{ row.file_count }}</td>
        <td>{{ row.size_human }}</td>
        <td>
          <span class="pill
            {% if row.status == 'done' %}pill-success
            {% elif row.status == 'failed' %}pill-failed
            {% else %}pill-pending{% endif %}">
            {{ row.status }}
          </span>
        </td>
        <td class="mono truncate" title="{{ row.job_id }}">{{ row.job_id }}</td>
        <td>
          <span class="pill
            {% if 'Completed' in row.job_state %}pill-success
            {% elif 'Failed' in row.job_state or 'Error' in row.job_state %}pill-failed
            {% else %}pill-pending{% endif %}">
            {{ row.job_state }}
          </span>
        </td>
      </tr>
      {% endfor %}
    </table>
  </div>

  <!-- Failure Log -->
  {% if failures %}
  <div class="card">
    <h2>❌ Failed Documents ({{ failures | length }})</h2>
    <table>
      <tr>
        <th>Source Path</th><th>Target Path</th>
        <th>Size</th><th>Error</th>
      </tr>
      {% for doc in failures %}
      <tr>
        <td class="mono truncate" title="{{ doc.blob_name }}">{{ doc.blob_name }}</td>
        <td class="mono truncate" title="{{ doc.target_path }}">{{ doc.target_path }}</td>
        <td>{{ doc.size_human }}</td>
        <td style="color:#d13438;">{{ doc.error_message }}</td>
      </tr>
      {% endfor %}
    </table>
  </div>
  {% endif %}

  <!-- Successfully Migrated (sample — first 100) -->
  <div class="card">
    <h2>✅ Successfully Migrated Documents
      {% if summary.success > 100 %}(showing first 100 of {{ summary.success }}){% endif %}
    </h2>
    <table>
      <tr>
        <th>Source Path</th><th>Target Path</th>
        <th>Type</th><th>Size</th><th>SharePoint URL</th>
      </tr>
      {% for doc in successes %}
      <tr>
        <td class="mono truncate" title="{{ doc.blob_name }}">{{ doc.blob_name }}</td>
        <td class="mono truncate" title="{{ doc.target_path }}">{{ doc.target_path }}</td>
        <td><span class="pill pill-info">{{ doc.extension }}</span></td>
        <td>{{ doc.size_human }}</td>
        <td class="truncate">
          {% if doc.spo_url %}
          <a href="{{ doc.spo_url }}" target="_blank">Open ↗</a>
          {% else %}—{% endif %}
        </td>
      </tr>
      {% endfor %}
    </table>
  </div>

  <div class="footer">
    Generated by the Blob → SharePoint ETL Pipeline &nbsp;|&nbsp;
    Run ID: {{ run_id }} &nbsp;|&nbsp; {{ generated_at }}
  </div>

</div>
</body>
</html>
""".strip()


# ---------------------------------------------------------------------------
# Helper utilities
# ---------------------------------------------------------------------------
def _human_size(size_bytes: int) -> str:
    if _HAS_HUMANIZE:
        return humanize.naturalsize(size_bytes, binary=True)
    for unit in ("B", "KB", "MB", "GB"):
        if size_bytes < 1024:
            return f"{size_bytes:.1f} {unit}"
        size_bytes /= 1024
    return f"{size_bytes:.1f} TB"


def _pct(part: int, total: int) -> str:
    if total == 0:
        return "0.0"
    return f"{part / total * 100:.1f}"


# ---------------------------------------------------------------------------
# ReportGenerator
# ---------------------------------------------------------------------------
class ReportGenerator:

    def __init__(self, output_dir: str = "output"):
        self._output_dir = output_dir
        os.makedirs(output_dir, exist_ok=True)

    # ── Main entry point ───────────────────────────────────────────────────
    def generate_all(
        self,
        run_id: str,
        documents: list[BlobDocument],
        assembly_result: AssemblyResult,
        job_results: list[JobResult],
        start_time: datetime,
        end_time: Optional[datetime] = None,
    ) -> dict[str, str]:
        """
        Generate all three report artefacts.
        Returns a dict mapping artefact type → file path.
        """
        end_time = end_time or datetime.now(timezone.utc)
        duration = end_time - start_time
        duration_str = self._format_duration(int(duration.total_seconds()))

        # Partition documents
        successes = [d for d in documents if d.migration_status == "success"]
        failures  = [d for d in documents if d.migration_status == "failed"]
        skipped   = [d for d in documents if d.migration_status in ("skipped",)]
        pending   = [d for d in documents if d.migration_status == "pending"]

        total_bytes = sum(d.size_bytes for d in documents)

        summary = {
            "run_id":           run_id,
            "total":            len(documents),
            "success":          len(successes),
            "failed":           len(failures),
            "skipped":          len(skipped),
            "pending":          len(pending),
            "packages":         len(assembly_result.packages),
            "total_size_bytes": total_bytes,
            "total_size_human": _human_size(total_bytes),
            "success_pct":      _pct(len(successes), len(documents)),
            "duration":         duration_str,
            "start_time":       start_time.isoformat(),
            "end_time":         end_time.isoformat(),
        }

        paths: dict[str, str] = {}

        # 1. JSON manifest
        paths["manifest"] = self._write_manifest(
            run_id, summary, documents, assembly_result, job_results
        )

        # 2. Failures CSV
        if failures or skipped:
            paths["failures_csv"] = self._write_failures_csv(
                run_id, failures + skipped
            )

        # 3. HTML report
        paths["html_report"] = self._write_html_report(
            run_id, summary, documents, assembly_result, job_results,
            successes, failures, skipped
        )

        logger.info(
            "Reports written: %s", ", ".join(f"{k}={v}" for k, v in paths.items())
        )
        return paths

    # ── JSON manifest ──────────────────────────────────────────────────────
    def _write_manifest(
        self,
        run_id: str,
        summary: dict,
        documents: list[BlobDocument],
        assembly_result: AssemblyResult,
        job_results: list[JobResult],
    ) -> str:
        manifest = {
            "run_id":   run_id,
            "summary":  summary,
            "packages": [
                {
                    "package_id":     p.package_id,
                    "staging_path":   p.staging_path,
                    "staging_url":    p.staging_url,
                    "file_count":     len(p.documents),
                    "zip_size_bytes": p.zip_size_bytes,
                    "status":         p.status,
                    "created_at":     p.created_at,
                }
                for p in assembly_result.packages
            ],
            "jobs": [
                {
                    "job_id":         j.job_id,
                    "package_id":     j.package_id,
                    "state":          j.state,
                    "state_label":    j.state_label,
                    "files_total":    j.files_total,
                    "files_migrated": j.files_migrated,
                    "files_failed":   j.files_failed,
                    "error_message":  j.error_message,
                    "report_url":     j.report_url,
                    "submitted_at":   j.submitted_at,
                    "completed_at":   j.completed_at,
                }
                for j in job_results
            ],
            "documents": [d.to_dict() for d in documents],
        }

        path = os.path.join(self._output_dir, f"run_{run_id}_manifest.json")
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(manifest, fh, indent=2, default=str)
        logger.info("JSON manifest written: %s", path)
        return path

    # ── Failures CSV ───────────────────────────────────────────────────────
    def _write_failures_csv(
        self,
        run_id: str,
        docs: list[BlobDocument],
    ) -> str:
        path = os.path.join(self._output_dir, f"run_{run_id}_failures.csv")
        fieldnames = [
            "blob_name", "source_folder", "target_path",
            "extension", "size_bytes", "migration_status", "error_message",
            "created_on", "last_modified",
        ]
        with open(path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames, extrasaction="ignore")
            writer.writeheader()
            for doc in docs:
                row = doc.to_dict()
                writer.writerow({k: row.get(k, "") for k in fieldnames})
        logger.info("Failures CSV written: %s (%d rows)", path, len(docs))
        return path

    # ── HTML report ────────────────────────────────────────────────────────
    def _write_html_report(
        self,
        run_id: str,
        summary: dict,
        documents: list[BlobDocument],
        assembly_result: AssemblyResult,
        job_results: list[JobResult],
        successes: list[BlobDocument],
        failures:  list[BlobDocument],
        skipped:   list[BlobDocument],
    ) -> str:
        # Build per-extension breakdown
        from collections import defaultdict
        ext_stats: dict[str, dict] = defaultdict(
            lambda: {"count": 0, "size": 0, "success": 0, "failed": 0}
        )
        for doc in documents:
            s = ext_stats[doc.extension or "(none)"]
            s["count"]   += 1
            s["size"]    += doc.size_bytes
            if doc.migration_status == "success":
                s["success"] += 1
            elif doc.migration_status == "failed":
                s["failed"] += 1

        by_extension = [
            {
                "ext":        ext,
                "count":      st["count"],
                "size_human": _human_size(st["size"]),
                "success":    st["success"],
                "failed":     st["failed"],
            }
            for ext, st in sorted(ext_stats.items())
        ]

        # Build job lookup
        job_map = {j.package_id: j for j in job_results}

        packages_rows = [
            {
                "package_id": p.package_id,
                "file_count": len(p.documents),
                "size_human": _human_size(p.zip_size_bytes),
                "status":     p.status,
                "job_id":     job_map.get(p.package_id, JobResult(job_id="—", package_id="")).job_id,
                "job_state":  job_map.get(p.package_id, JobResult(job_id="", package_id="", state_label="—")).state_label,
            }
            for p in assembly_result.packages
        ]

        # Enrich document rows
        def _enrich(docs: list[BlobDocument]) -> list[dict]:
            rows = []
            for doc in docs:
                rows.append({
                    "blob_name":     doc.blob_name,
                    "target_path":   doc.target_path,
                    "extension":     doc.extension,
                    "size_human":    _human_size(doc.size_bytes),
                    "error_message": doc.error_message,
                    "spo_url":       doc.target_path if "http" in doc.target_path else "",
                })
            return rows

        failure_rows = _enrich(failures)
        success_rows = _enrich(successes[:100])   # cap at 100 for page size

        env  = Environment(loader=BaseLoader())
        tmpl = env.from_string(_HTML_TEMPLATE)
        html = tmpl.render(
            run_id       = run_id,
            generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
            summary      = summary,
            by_extension = by_extension,
            packages     = packages_rows,
            failures     = failure_rows,
            successes    = success_rows,
        )

        path = os.path.join(self._output_dir, f"run_{run_id}_report.html")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(html)
        logger.info("HTML report written: %s", path)
        return path

    # ── Helpers ────────────────────────────────────────────────────────────
    @staticmethod
    def _format_duration(seconds: int) -> str:
        h, rem = divmod(seconds, 3600)
        m, s   = divmod(rem, 60)
        if h:
            return f"{h}h {m}m {s}s"
        if m:
            return f"{m}m {s}s"
        return f"{s}s"

    # ── Console summary ────────────────────────────────────────────────────
    @staticmethod
    def print_summary(
        run_id: str,
        documents: list[BlobDocument],
        job_results: list[JobResult],
        report_paths: dict[str, str],
    ) -> None:
        successes = sum(1 for d in documents if d.migration_status == "success")
        failures  = sum(1 for d in documents if d.migration_status == "failed")
        skipped   = sum(1 for d in documents if d.migration_status == "skipped")
        total     = len(documents)

        print("\n" + "═" * 65)
        print(f"  MIGRATION RUN COMPLETE  ·  Run ID: {run_id}")
        print("═" * 65)
        print(f"  Total documents  : {total}")
        print(f"  ✅ Migrated      : {successes}  ({_pct(successes, total)}%)")
        print(f"  ❌ Failed        : {failures}")
        print(f"  ⏭  Skipped       : {skipped}")
        print("─" * 65)
        print(f"  Jobs submitted   : {len(job_results)}")
        for jr in job_results:
            print(f"    • {jr.job_id[:36]}  →  {jr.state_label}")
        print("─" * 65)
        print("  Reports:")
        for kind, path in report_paths.items():
            print(f"    • {kind:15s} → {path}")
        print("═" * 65 + "\n")
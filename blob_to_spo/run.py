"""
run.py
------
Main entry point for the Blob → SharePoint ETL pipeline.

Usage
-----
    # Full run (all documents)
    python run.py

    # Dry run (inventory + transform only, no upload/import)
    python run.py --dry-run

    # Force full re-migration (ignore state file)
    python run.py --force

    # Override environment with an explicit .env file
    python run.py --env /path/to/custom.env

    # Restrict to a blob prefix
    python run.py --prefix dept/finance

    # Validate config and connectivity only
    python run.py --validate-only

    # Print version and exit
    python run.py --version
"""

import argparse
import sys
import os
import json
from datetime import datetime, timezone
from pathlib import Path

# ── Make src/ importable without installing the package ───────────────────
sys.path.insert(0, str(Path(__file__).parent))

from config.logging_config import configure_logging, get_logger
from config.settings import AppConfig

__version__ = "1.0.0"

logger = get_logger(__name__)


# ---------------------------------------------------------------------------
# CLI argument parsing
# ---------------------------------------------------------------------------
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="blob-to-spo",
        description="ETL pipeline: Azure Blob Storage → SharePoint Online (Migration API)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Inventory + transform only; no uploads or Migration API calls.",
    )
    parser.add_argument(
        "--force", action="store_true",
        help="Ignore state file and re-migrate all documents.",
    )
    parser.add_argument(
        "--env", metavar="FILE",
        help="Path to a .env file (default: .env in project root).",
    )
    parser.add_argument(
        "--prefix", metavar="BLOB_PREFIX",
        help="Only process blobs whose paths start with this prefix.",
    )
    parser.add_argument(
        "--validate-only", action="store_true",
        help="Check config and connectivity then exit.",
    )
    parser.add_argument(
        "--version", action="version", version=f"%(prog)s {__version__}",
    )
    parser.add_argument(
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default=None,
        help="Override PIPELINE_LOG_LEVEL from config.",
    )
    return parser.parse_args()


# ---------------------------------------------------------------------------
# Pipeline steps
# ---------------------------------------------------------------------------
def step_validate(cfg: AppConfig) -> bool:
    """Step 0: Validate configuration and connectivity."""
    logger.info("── Step 0: Validating configuration and connectivity ──")
    try:
        cfg.validate_all()
        logger.info("Configuration validated ✓")
    except ValueError as exc:
        logger.error("Configuration error: %s", exc)
        return False

    # Test Blob Storage
    from src.connector.blob_connector import BlobConnector
    connector = BlobConnector(cfg.blob, cfg.pipeline)
    try:
        connector.connect()
        logger.info("Blob Storage connectivity ✓")
    except Exception as exc:
        logger.error("Blob Storage connection failed: %s", exc)
        return False

    # Test SharePoint
    from src.importer.spo_auth import SPOAuthClient
    auth = SPOAuthClient(cfg.spo)
    if not auth.verify_connection():
        logger.error("SharePoint connectivity check failed.")
        return False
    logger.info("SharePoint connectivity ✓")

    logger.info("All connectivity checks passed.")
    return True


def step_inventory(cfg: AppConfig) -> tuple:
    """Step 1: Connect to Blob Storage and build file inventory."""
    logger.info("── Step 1: Building blob inventory ──")
    from src.connector.blob_connector import BlobConnector

    connector = BlobConnector(cfg.blob, cfg.pipeline)
    connector.connect()
    connector.load_state()

    all_docs = connector.build_inventory()
    new_docs  = connector.filter_new(all_docs)

    logger.info(
        "Inventory: %d total blobs, %d to process this run.",
        len(all_docs), len(new_docs),
    )
    return connector, all_docs, new_docs


def step_transform(cfg: AppConfig, documents: list) -> tuple:
    """Step 2: Apply path mapping rules to produce target SharePoint paths."""
    logger.info("── Step 2: Applying path transformations ──")
    from src.transform.path_mapper import PathMapper

    mapper = PathMapper(
        mapping_file   = cfg.pipeline.mapping_file,
        target_library = cfg.spo.target_library,
    )

    included, excluded, results = mapper.transform_all(documents)
    summary = mapper.summarise_transforms(results)

    logger.info("Transform summary: %s", json.dumps(summary, indent=2))
    logger.info(
        "After transform: %d included, %d excluded.",
        len(included), len(excluded),
    )
    return included, excluded, results


def step_assemble(cfg: AppConfig, connector, included_docs: list, run_id: str) -> object:
    """Step 3: Package documents into SPMT ZIP packages and stage them."""
    logger.info("── Step 3: Assembling and staging packages ──")
    from src.packager.package_assembler import PackageAssembler

    assembler = PackageAssembler(
        connector    = connector,
        blob_cfg     = cfg.blob,
        pipeline_cfg = cfg.pipeline,
        spo_cfg      = cfg.spo,
    )

    assembly_result = assembler.assemble_all(included_docs, run_id=run_id)

    logger.info(
        "Assembly: %d packages, %d documents, %.1f MB.",
        len(assembly_result.packages),
        assembly_result.total_docs,
        assembly_result.total_bytes / 1024 / 1024,
    )
    return assembly_result


def step_import(cfg: AppConfig, assembly_result, included_docs: list) -> list:
    """Step 4: Submit packages to the SharePoint Migration API and poll to completion."""
    logger.info("── Step 4: Submitting migration jobs to SharePoint ──")
    from src.importer.migration_api import MigrationAPIClient

    api_client = MigrationAPIClient(cfg.spo, cfg.pipeline)

    # Ensure target library exists
    if not cfg.pipeline.dry_run:
        if not api_client.ensure_document_library():
            logger.error("Target document library is not available — aborting import.")
            return []

    job_results = api_client.submit_all(
        packages  = assembly_result.packages,
        documents = included_docs,
    )

    successes = sum(1 for d in included_docs if d.migration_status == "success")
    failures  = sum(1 for d in included_docs if d.migration_status == "failed")
    logger.info(
        "Import complete: %d succeeded, %d failed.",
        successes, failures,
    )
    return job_results


def step_report(
    cfg: AppConfig,
    run_id: str,
    all_docs: list,
    assembly_result,
    job_results: list,
    start_time: datetime,
) -> dict:
    """Step 5: Generate JSON manifest, failures CSV, and HTML report."""
    logger.info("── Step 5: Generating reports ──")
    from src.reporting.report_generator import ReportGenerator

    reporter = ReportGenerator(output_dir=cfg.pipeline.output_dir)
    end_time = datetime.now(timezone.utc)

    report_paths = reporter.generate_all(
        run_id          = run_id,
        documents       = all_docs,
        assembly_result = assembly_result,
        job_results     = job_results,
        start_time      = start_time,
        end_time        = end_time,
    )

    ReportGenerator.print_summary(
        run_id       = run_id,
        documents    = all_docs,
        job_results  = job_results,
        report_paths = report_paths,
    )
    return report_paths


def step_save_state(connector, all_docs: list) -> None:
    """Step 6: Persist migration state for future delta loads."""
    logger.info("── Step 6: Saving migration state ──")
    connector.save_state(all_docs)


# ---------------------------------------------------------------------------
# Main orchestrator
# ---------------------------------------------------------------------------
def main() -> int:
    """
    Execute the full ETL pipeline.  Returns exit code:
      0 – all documents migrated successfully
      1 – partial success (some failures)
      2 – fatal error (pipeline could not complete)
    """
    args = parse_args()

    # ── Load config ────────────────────────────────────────────────────────
    if args.env:
        from dotenv import load_dotenv
        load_dotenv(args.env, override=True)

    cfg = AppConfig.from_env()

    # CLI overrides
    if args.dry_run:
        cfg.pipeline.dry_run = True
    if args.force:
        cfg.pipeline.force_full_load = True
    if args.prefix:
        cfg.blob.source_prefix_filter = args.prefix
    if args.log_level:
        cfg.pipeline.log_level = args.log_level

    # ── Logging ────────────────────────────────────────────────────────────
    os.makedirs("logs", exist_ok=True)
    os.makedirs(cfg.pipeline.output_dir, exist_ok=True)
    configure_logging(
        level        = cfg.pipeline.log_level,
        log_dir      = "logs",
        log_filename = "pipeline.log",
    )

    run_id     = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    start_time = datetime.now(timezone.utc)

    logger.info("=" * 60)
    logger.info("  Blob → SharePoint ETL Pipeline  v%s", __version__)
    logger.info("  Run ID  : %s", run_id)
    logger.info("  Dry run : %s", cfg.pipeline.dry_run)
    logger.info("  Force   : %s", cfg.pipeline.force_full_load)
    logger.info("=" * 60)

    # ── Validate-only mode ─────────────────────────────────────────────────
    if args.validate_only:
        ok = step_validate(cfg)
        return 0 if ok else 2

    # ── Step 0: Validate ───────────────────────────────────────────────────
    try:
        cfg.validate_all()
    except ValueError as exc:
        logger.error("Configuration validation failed: %s", exc)
        logger.error(
            "Copy .env.example to .env, fill in your credentials, and retry."
        )
        return 2

    # ── Step 1: Inventory ──────────────────────────────────────────────────
    try:
        connector, all_docs, new_docs = step_inventory(cfg)
    except Exception as exc:
        logger.error("Inventory failed: %s", exc, exc_info=True)
        return 2

    if not new_docs:
        logger.info("Nothing to migrate — all documents are already up to date.")
        return 0

    # ── Step 2: Transform ──────────────────────────────────────────────────
    try:
        included_docs, excluded_docs, transform_results = step_transform(cfg, new_docs)
    except Exception as exc:
        logger.error("Transform failed: %s", exc, exc_info=True)
        return 2

    if not included_docs:
        logger.warning("All documents were excluded by mapping rules — nothing to migrate.")
        step_save_state(connector, all_docs)
        return 0

    # ── Dry run: stop after transform ─────────────────────────────────────
    if cfg.pipeline.dry_run:
        logger.info("[DRY RUN] Stopping after transform step.")
        logger.info("Included: %d  |  Excluded: %d", len(included_docs), len(excluded_docs))
        for doc in included_docs[:20]:
            logger.info("  %s  →  %s", doc.blob_name, doc.target_path)
        if len(included_docs) > 20:
            logger.info("  … and %d more.", len(included_docs) - 20)
        return 0

    # ── Step 3: Assemble packages ──────────────────────────────────────────
    try:
        assembly_result = step_assemble(cfg, connector, included_docs, run_id)
    except Exception as exc:
        logger.error("Package assembly failed: %s", exc, exc_info=True)
        return 2

    # ── Step 4: Import ─────────────────────────────────────────────────────
    try:
        job_results = step_import(cfg, assembly_result, included_docs)
    except Exception as exc:
        logger.error("Migration import failed: %s", exc, exc_info=True)
        job_results = []

    # ── Step 5: Report ─────────────────────────────────────────────────────
    # Combine all docs (included + excluded) for the report
    report_docs = included_docs + excluded_docs
    try:
        report_paths = step_report(
            cfg, run_id, report_docs, assembly_result, job_results, start_time
        )
    except Exception as exc:
        logger.error("Report generation failed: %s", exc, exc_info=True)

    # ── Step 6: Save state ─────────────────────────────────────────────────
    try:
        step_save_state(connector, all_docs)
    except Exception as exc:
        logger.error("State save failed: %s", exc, exc_info=True)

    # ── Exit code ──────────────────────────────────────────────────────────
    failed_count  = sum(1 for d in included_docs if d.migration_status == "failed")
    success_count = sum(1 for d in included_docs if d.migration_status == "success")

    if failed_count == 0:
        logger.info("Pipeline completed successfully. All %d documents migrated.", success_count)
        return 0
    elif success_count > 0:
        logger.warning(
            "Pipeline completed with %d failure(s). %d documents migrated.",
            failed_count, success_count,
        )
        return 1
    else:
        logger.error("Pipeline completed — ALL documents failed to migrate.")
        return 2


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    sys.exit(main())
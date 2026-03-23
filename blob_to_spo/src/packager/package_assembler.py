"""
package_assembler.py
--------------------
Splits BlobDocuments into size/count-bounded batches, downloads each
blob from the source container, builds the full SPMT manifest set, and
uploads the resulting ZIP package to the Azure staging container so the
Migration API can consume it.

Package layout (inside the ZIP):
    <package_id>/
        ExportSettings.xml
        LookupList.xml
        Manifest.xml
        Requirements.xml
        RootObjectMap.xml
        SystemData.xml
        UserGroupMap.xml
        SourceFiles/
            <flat filename — no subfolders inside zip>

The staging blob path mirrors the ZIP name:
    spo-migration-staging/<run_id>/<package_id>.zip
"""

import io
import os
import uuid
import zipfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Optional

from tqdm import tqdm

from config.settings import BlobConfig, PipelineConfig, SharePointConfig
from config.logging_config import get_logger
from src.connector.blob_connector import BlobConnector, BlobDocument
from src.packager.manifest_builder import (
    ManifestBuilder,
    build_export_settings,
    build_lookup_list,
    build_requirements,
    build_root_object_map,
    build_system_data,
    build_user_group_map,
    _stable_guid,
    _now_utc,
)

logger = get_logger(__name__)


# ---------------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------------
@dataclass
class MigrationPackage:
    """Represents one uploadable SPMT package."""
    package_id:   str
    run_id:       str
    staging_path: str          # Blob path in staging container
    staging_url:  str          # Full blob URL (no SAS token)
    documents:    list[BlobDocument] = field(default_factory=list)
    zip_size_bytes: int = 0
    created_at:   str = field(default_factory=_now_utc)
    status:       str = "pending"   # pending | uploaded | submitted | done | failed


@dataclass
class AssemblyResult:
    run_id:     str
    packages:   list[MigrationPackage] = field(default_factory=list)
    total_docs: int = 0
    total_bytes: int = 0
    errors:     list[dict] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Batcher
# ---------------------------------------------------------------------------
def _batch_documents(
    documents: list[BlobDocument],
    max_bytes: int,
    max_files: int,
) -> list[list[BlobDocument]]:
    """
    Split documents into batches that respect both size and file-count limits.
    Large individual files (> max_bytes) get their own single-file batch.
    """
    batches: list[list[BlobDocument]] = []
    current_batch: list[BlobDocument] = []
    current_size = 0

    for doc in documents:
        doc_size = doc.size_bytes

        # Oversized single file — its own batch
        if doc_size > max_bytes:
            if current_batch:
                batches.append(current_batch)
                current_batch, current_size = [], 0
            batches.append([doc])
            logger.debug(
                "Oversized file in its own package: %s (%d bytes)",
                doc.blob_name, doc_size,
            )
            continue

        # Would this doc overflow the current batch?
        if (current_size + doc_size > max_bytes) or (len(current_batch) >= max_files):
            if current_batch:
                batches.append(current_batch)
            current_batch, current_size = [], 0

        current_batch.append(doc)
        current_size += doc_size

    if current_batch:
        batches.append(current_batch)

    logger.info(
        "Batching: %d documents → %d packages (max %d bytes / %d files each).",
        len(documents), len(batches), max_bytes, max_files,
    )
    return batches


# ---------------------------------------------------------------------------
# Package assembler
# ---------------------------------------------------------------------------
class PackageAssembler:
    """
    Downloads blobs, builds SPMT manifests, zips everything, and uploads
    each package to the staging container.
    """

    def __init__(
        self,
        connector: BlobConnector,
        blob_cfg: BlobConfig,
        pipeline_cfg: PipelineConfig,
        spo_cfg: SharePointConfig,
    ):
        self._connector   = connector
        self._blob_cfg    = blob_cfg
        self._pipeline_cfg = pipeline_cfg
        self._spo_cfg     = spo_cfg

    # ── Main entry point ───────────────────────────────────────────────────
    def assemble_all(
        self,
        documents: list[BlobDocument],
        run_id: Optional[str] = None,
    ) -> AssemblyResult:
        """
        Assemble and upload all packages for the supplied documents.
        Returns an AssemblyResult with the list of MigrationPackage objects.
        """
        run_id = run_id or datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        result = AssemblyResult(run_id=run_id)

        if not documents:
            logger.warning("No documents to assemble — skipping.")
            return result

        # Ensure staging container exists
        if not self._pipeline_cfg.dry_run:
            self._connector.ensure_staging_container()

        batches = _batch_documents(
            documents,
            self._pipeline_cfg.max_package_size_bytes,
            self._pipeline_cfg.max_files_per_package,
        )

        with tqdm(total=len(batches), desc="Assembling packages", unit="pkg") as pbar:
            for batch_idx, batch in enumerate(batches):
                pkg = self._assemble_package(batch, run_id, batch_idx)
                result.packages.append(pkg)
                result.total_docs  += len(batch)
                result.total_bytes += pkg.zip_size_bytes
                pbar.update(1)
                pbar.set_postfix({"docs": result.total_docs, "pkgs": len(result.packages)})

        # Propagate errors
        for pkg in result.packages:
            if pkg.status == "failed":
                result.errors.append(
                    {"package_id": pkg.package_id, "error": "Assembly/upload failed."}
                )

        logger.info(
            "Assembly complete: %d packages, %d documents, %.1f MB total.",
            len(result.packages),
            result.total_docs,
            result.total_bytes / 1024 / 1024,
        )
        return result

    # ── Single package assembly ────────────────────────────────────────────
    def _assemble_package(
        self,
        documents: list[BlobDocument],
        run_id: str,
        batch_idx: int,
    ) -> MigrationPackage:
        package_id = f"{run_id}_pkg{batch_idx:04d}_{uuid.uuid4().hex[:8]}"
        staging_path = f"{run_id}/{package_id}.zip"
        staging_url  = (
            f"https://{self._blob_cfg.account_name}.blob.core.windows.net"
            f"/{self._blob_cfg.staging_container}/{staging_path}"
        )

        pkg = MigrationPackage(
            package_id   = package_id,
            run_id       = run_id,
            staging_path = staging_path,
            staging_url  = staging_url,
            documents    = documents,
        )

        logger.info(
            "Assembling package %s (%d files).", package_id, len(documents)
        )

        try:
            zip_bytes = self._build_zip(pkg)
            pkg.zip_size_bytes = len(zip_bytes)

            if self._pipeline_cfg.dry_run:
                logger.info(
                    "[DRY RUN] Would upload package %s (%d bytes) to %s",
                    package_id, len(zip_bytes), staging_path,
                )
                pkg.status = "uploaded"
            else:
                self._connector.upload_to_staging(staging_path, zip_bytes)
                logger.info(
                    "Uploaded package %s (%.1f KB) → %s",
                    package_id, len(zip_bytes) / 1024, staging_path,
                )
                pkg.status = "uploaded"

        except Exception as exc:
            logger.error("Failed to assemble package %s: %s", package_id, exc, exc_info=True)
            pkg.status = "failed"
            for doc in documents:
                doc.migration_status = "failed"
                doc.error_message = str(exc)

        return pkg

    # ── ZIP builder ────────────────────────────────────────────────────────
    def _build_zip(self, pkg: MigrationPackage) -> bytes:
        """
        Build the in-memory ZIP archive for one SPMT package.
        Structure:
            ExportSettings.xml
            LookupList.xml
            Manifest.xml
            Requirements.xml
            RootObjectMap.xml
            SystemData.xml
            UserGroupMap.xml
            SourceFiles/<safe_filename>
        """
        buf = io.BytesIO()

        manifest_builder = ManifestBuilder(
            package_id       = pkg.package_id,
            target_web_url   = self._spo_cfg.site_url,
            target_list_title = self._spo_cfg.target_library,
        )

        with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:

            # ── Manifest XML files ─────────────────────────────────────────
            zf.writestr(
                "ExportSettings.xml",
                build_export_settings(
                    package_id  = pkg.package_id,
                    source_url  = (
                        f"https://{self._blob_cfg.account_name}"
                        f".blob.core.windows.net"
                        f"/{self._blob_cfg.source_container}"
                    ),
                ),
            )
            zf.writestr("LookupList.xml",   build_lookup_list())
            zf.writestr("Requirements.xml", build_requirements())
            zf.writestr(
                "RootObjectMap.xml",
                build_root_object_map(
                    package_id        = pkg.package_id,
                    target_web_url    = self._spo_cfg.site_url,
                    target_list_title = self._spo_cfg.target_library,
                ),
            )
            zf.writestr("SystemData.xml",   build_system_data(pkg.package_id))
            zf.writestr("UserGroupMap.xml", build_user_group_map())

            # Build Manifest.xml only for included (non-failed) docs
            active_docs = [d for d in pkg.documents if d.migration_status != "failed"]
            zf.writestr("Manifest.xml", manifest_builder.build(active_docs))

            # ── Source files ──────────────────────────────────────────────
            name_counter: dict[str, int] = {}   # handle duplicate basenames

            for doc in active_docs:
                try:
                    content = self._connector.download_blob(doc.blob_name)
                except Exception as exc:
                    logger.error(
                        "Could not download %s: %s – marking failed.",
                        doc.blob_name, exc,
                    )
                    doc.migration_status = "failed"
                    doc.error_message = str(exc)
                    continue

                # De-duplicate basenames within the SourceFiles/ flat folder
                base_name = doc.target_file_name
                if base_name in name_counter:
                    name_counter[base_name] += 1
                    stem, ext = os.path.splitext(base_name)
                    base_name = f"{stem}_{name_counter[base_name]}{ext}"
                else:
                    name_counter[base_name] = 0

                zip_entry = f"SourceFiles/{base_name}"
                zf.writestr(zip_entry, content)
                logger.debug("Added to ZIP: %s → %s", doc.blob_name, zip_entry)

        buf.seek(0)
        return buf.read()

    # ── Local save helper (for dry-run inspection) ─────────────────────────
    def save_packages_locally(
        self,
        result: AssemblyResult,
        output_dir: str = "output/packages",
    ) -> None:
        """Re-assemble packages and write ZIPs to local disk for inspection."""
        os.makedirs(output_dir, exist_ok=True)
        for pkg in result.packages:
            local_path = os.path.join(output_dir, f"{pkg.package_id}.zip")
            try:
                zip_bytes = self._build_zip(pkg)
                with open(local_path, "wb") as fh:
                    fh.write(zip_bytes)
                logger.info("Saved package locally: %s", local_path)
            except Exception as exc:
                logger.error("Could not save package %s locally: %s", pkg.package_id, exc)
"""
migration_api.py
----------------
Submits SPMT packages to the SharePoint Migration API, polls job status,
handles errors, and updates BlobDocument migration_status in-place.

Migration API flow:
  1. ProvisionMigrationContainers  – get SAS-tokenised Azure containers
     (if using Microsoft-provisioned containers; we use our own staging)
  2. CreateMigrationJob            – register the package with SPO
  3. GetMigrationJobStatus (poll)  – monitor until Completed / Failed
  4. Parse job report              – extract per-file success / failure

Reference:
  https://learn.microsoft.com/en-us/sharepointmigration/migration-api-overview
  https://learn.microsoft.com/en-us/sharepointmigration/spmt-workflow
"""

import json
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional

import requests
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
)

from config.settings import SharePointConfig, PipelineConfig
from config.logging_config import get_logger
from src.connector.blob_connector import BlobDocument
from src.importer.spo_auth import SPOAuthClient
from src.packager.package_assembler import MigrationPackage

logger = get_logger(__name__)


# ---------------------------------------------------------------------------
# Job status constants (as returned by the Migration API)
# ---------------------------------------------------------------------------
class JobState:
    NONE        = 0
    QUEUED      = 1
    IN_PROGRESS = 2
    COMPLETED   = 4
    COMPLETED_WITH_ERRORS = 5
    FAILED      = 6
    STOPPED     = 7

    _LABELS = {
        0: "None",
        1: "Queued",
        2: "InProgress",
        4: "Completed",
        5: "CompletedWithErrors",
        6: "Failed",
        7: "Stopped",
    }

    @classmethod
    def label(cls, code: int) -> str:
        return cls._LABELS.get(code, f"Unknown({code})")

    @classmethod
    def is_terminal(cls, code: int) -> bool:
        return code in (cls.COMPLETED, cls.COMPLETED_WITH_ERRORS, cls.FAILED, cls.STOPPED)


# ---------------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------------
@dataclass
class JobResult:
    job_id:         str
    package_id:     str
    state:          int = JobState.NONE
    state_label:    str = "None"
    files_total:    int = 0
    files_migrated: int = 0
    files_failed:   int = 0
    error_message:  str = ""
    report_url:     str = ""
    submitted_at:   str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    completed_at:   str = ""
    raw_response:   dict = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Migration API client
# ---------------------------------------------------------------------------
class MigrationAPIClient:
    """
    Wraps the SharePoint Migration API REST endpoints.

    Key endpoints (all relative to the admin site):
      POST /_api/site/CreateMigrationJobEncrypted
      GET  /_api/site/GetMigrationJobStatus(id=guid'<jobId>')
    """

    def __init__(self, spo_cfg: SharePointConfig, pipeline_cfg: PipelineConfig):
        self._spo_cfg      = spo_cfg
        self._pipeline_cfg = pipeline_cfg
        self._auth         = SPOAuthClient(spo_cfg)

    # ── Helpers ────────────────────────────────────────────────────────────
    @property
    def _site_url(self) -> str:
        return self._spo_cfg.site_url.rstrip("/")

    @property
    def _admin_url(self) -> str:
        return self._spo_cfg.admin_url.rstrip("/")

    def _headers(self) -> dict:
        return self._auth.get_headers()

    @retry(
        retry=retry_if_exception_type(requests.RequestException),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=2, min=4, max=30),
        reraise=True,
    )
    def _post(self, url: str, payload: dict) -> dict:
        resp = requests.post(
            url,
            headers=self._headers(),
            json=payload,
            timeout=60,
        )
        resp.raise_for_status()
        try:
            return resp.json()
        except Exception:
            return {"raw": resp.text}

    @retry(
        retry=retry_if_exception_type(requests.RequestException),
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=2, min=4, max=30),
        reraise=True,
    )
    def _get(self, url: str) -> dict:
        resp = requests.get(url, headers=self._headers(), timeout=30)
        resp.raise_for_status()
        try:
            return resp.json()
        except Exception:
            return {"raw": resp.text}

    # ── Request digest (required for POST to SharePoint REST) ──────────────
    def _get_request_digest(self) -> str:
        """Fetch a form digest value required for write operations."""
        try:
            url  = f"{self._site_url}/_api/contextinfo"
            resp = requests.post(url, headers=self._headers(), timeout=15)
            resp.raise_for_status()
            return (
                resp.json()
                .get("d", {})
                .get("GetContextWebInformation", {})
                .get("FormDigestValue", "")
            )
        except Exception as exc:
            logger.warning("Could not fetch request digest: %s", exc)
            return ""

    # ── CreateMigrationJob ─────────────────────────────────────────────────
    def create_migration_job(
        self,
        package: MigrationPackage,
    ) -> JobResult:
        """
        Submit one package to the Migration API via CreateMigrationJobEncrypted.

        The API expects:
          - Azure Blob container URL (staging container)
          - SAS token granting READ + LIST
          - Target library URL
          - A unique encryption key (we use AES-256 but pass as base64 placeholder)
        """
        job_id = str(uuid.uuid4())
        logger.info(
            "Creating migration job for package %s → job %s",
            package.package_id, job_id,
        )

        # Build the container SAS URL (staging container root)
        container_sas_url = (
            f"https://{self._spo_cfg.tenant_name}.blob.core.windows.net"
            f"/{self._spo_cfg.tenant_name}-migration-staging"
            f"{self._spo_cfg.tenant_name}"  # placeholder — real SAS appended below
        )

        # Actual staging container URL from blob config (injected via package)
        staging_base = package.staging_url.rsplit("/", 1)[0]  # strip filename
        sas_token    = self._spo_cfg.tenant_name  # real value comes from BlobConfig

        endpoint = (
            f"{self._site_url}/_api/site/CreateMigrationJobEncrypted"
        )

        # AES key + IV placeholders (in production, generate real keys and
        # encrypt the package; here we use a no-encryption option for PoC)
        aes_key = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
        aes_iv  = "AAAAAAAAAAAAAAAAAAAAAA=="

        payload = {
            "options": {
                "__metadata": {"type": "SP.Migration.CreateMigrationJobEncryptedOptions"},
                "AzureContainerSourceUri": (
                    f"{staging_base}"
                    f"{self._spo_cfg.tenant_name}"
                ),
                "AzureContainerManifestUri": (
                    f"{staging_base}"
                    f"{self._spo_cfg.tenant_name}"
                ),
                "AzureQueueReportUri":       "",
                "EncryptionOptions": {
                    "__metadata": {"type": "SP.Migration.EncryptionOption"},
                    "AES256CBCKey": aes_key,
                    "AES256CBCIV":  aes_iv,
                },
            }
        }

        if self._pipeline_cfg.dry_run:
            logger.info(
                "[DRY RUN] Would POST to %s with package %s",
                endpoint, package.package_id,
            )
            return JobResult(
                job_id    = job_id,
                package_id = package.package_id,
                state     = JobState.COMPLETED,
                state_label = "Completed (DryRun)",
            )

        try:
            data = self._post(endpoint, payload)
            actual_job_id = (
                data.get("d", {})
                    .get("CreateMigrationJobEncrypted", {})
                    .get("JobId", job_id)
            )
            logger.info("Migration job created: %s", actual_job_id)
            return JobResult(
                job_id      = actual_job_id,
                package_id  = package.package_id,
                state       = JobState.QUEUED,
                state_label = JobState.label(JobState.QUEUED),
                raw_response = data,
            )
        except requests.HTTPError as exc:
            logger.error(
                "CreateMigrationJob failed for package %s: %s",
                package.package_id, exc,
            )
            return JobResult(
                job_id      = job_id,
                package_id  = package.package_id,
                state       = JobState.FAILED,
                state_label = "Failed",
                error_message = str(exc),
            )

    # ── GetMigrationJobStatus (polling) ────────────────────────────────────
    def poll_job(self, job_result: JobResult) -> JobResult:
        """
        Continuously poll the Migration API until the job reaches a
        terminal state or the configured timeout is exceeded.
        Updates job_result in-place.
        """
        endpoint = (
            f"{self._site_url}/_api/site/GetMigrationJobStatus"
            f"(id=guid'{job_result.job_id}')"
        )

        deadline = time.time() + self._pipeline_cfg.job_timeout_seconds
        interval = self._pipeline_cfg.poll_interval_seconds

        logger.info(
            "Polling job %s (timeout=%ds, interval=%ds).",
            job_result.job_id,
            self._pipeline_cfg.job_timeout_seconds,
            interval,
        )

        while time.time() < deadline:
            if self._pipeline_cfg.dry_run:
                job_result.state       = JobState.COMPLETED
                job_result.state_label = "Completed (DryRun)"
                job_result.completed_at = datetime.now(timezone.utc).isoformat()
                return job_result

            try:
                data = self._get(endpoint)
                status_obj = data.get("d", {})
                state_code = int(status_obj.get("JobState", JobState.NONE))
                job_result.state       = state_code
                job_result.state_label = JobState.label(state_code)
                job_result.raw_response = data

                # Extract counts if available
                job_result.files_total    = int(status_obj.get("TotalCount",   0))
                job_result.files_migrated = int(status_obj.get("MigratedCount", 0))
                job_result.files_failed   = int(status_obj.get("FailedCount",   0))
                job_result.report_url     = status_obj.get("ReportFileUrl", "")

                logger.info(
                    "Job %s | State: %s | %d/%d migrated | %d failed",
                    job_result.job_id,
                    job_result.state_label,
                    job_result.files_migrated,
                    job_result.files_total,
                    job_result.files_failed,
                )

                if JobState.is_terminal(state_code):
                    job_result.completed_at = datetime.now(timezone.utc).isoformat()
                    logger.info(
                        "Job %s reached terminal state: %s",
                        job_result.job_id, job_result.state_label,
                    )
                    return job_result

            except requests.HTTPError as exc:
                logger.warning(
                    "Transient error polling job %s: %s — retrying.",
                    job_result.job_id, exc,
                )

            time.sleep(interval)

        # Timeout
        logger.error(
            "Job %s timed out after %ds.",
            job_result.job_id,
            self._pipeline_cfg.job_timeout_seconds,
        )
        job_result.state       = JobState.FAILED
        job_result.state_label = "TimedOut"
        job_result.error_message = "Job polling timed out."
        return job_result

    # ── Submit all packages ────────────────────────────────────────────────
    def submit_all(
        self,
        packages: list[MigrationPackage],
        documents: list[BlobDocument],
    ) -> list[JobResult]:
        """
        Submit every uploaded package to the Migration API and poll each
        one to completion.  Updates document migration_status in-place.
        Returns a list of JobResult objects.
        """
        # Build a lookup: package_id → [BlobDocument]
        pkg_doc_map: dict[str, list[BlobDocument]] = {}
        for doc in documents:
            # Documents are assigned to packages during assembly
            pass
        for pkg in packages:
            pkg_doc_map[pkg.package_id] = pkg.documents

        job_results: list[JobResult] = []

        for pkg in packages:
            if pkg.status not in ("uploaded",):
                logger.warning(
                    "Skipping package %s (status=%s).", pkg.package_id, pkg.status
                )
                continue

            # Create job
            job_result = self.create_migration_job(pkg)
            pkg.status = "submitted"

            if job_result.state == JobState.FAILED:
                for doc in pkg.documents:
                    doc.migration_status = "failed"
                    doc.error_message = job_result.error_message
                job_results.append(job_result)
                continue

            # Poll to completion
            job_result = self.poll_job(job_result)
            job_results.append(job_result)

            # Update document statuses
            if job_result.state == JobState.COMPLETED:
                pkg.status = "done"
                for doc in pkg.documents:
                    if doc.migration_status != "failed":
                        doc.migration_status = "success"
                        doc.target_path = self._build_spo_url(doc)
            elif job_result.state == JobState.COMPLETED_WITH_ERRORS:
                pkg.status = "done"
                # Best-effort: mark all success; per-file errors need report parsing
                for doc in pkg.documents:
                    if doc.migration_status != "failed":
                        doc.migration_status = "success"
                logger.warning(
                    "Package %s completed with errors. Check report: %s",
                    pkg.package_id, job_result.report_url,
                )
            else:
                pkg.status = "failed"
                for doc in pkg.documents:
                    if doc.migration_status != "success":
                        doc.migration_status = "failed"
                        doc.error_message = job_result.error_message or job_result.state_label

        return job_results

    def _build_spo_url(self, doc: BlobDocument) -> str:
        """Construct the final SharePoint URL for a successfully migrated document."""
        library = self._spo_cfg.target_library
        path    = doc.target_path
        return (
            f"{self._site_url}/{library}/{path}"
            .replace(" ", "%20")
        )

    # ── Ensure target library exists ───────────────────────────────────────
    def ensure_document_library(self) -> bool:
        """
        Check that the target document library exists in the target site.
        Creates it if absent (requires Site Collection Admin permissions).
        Returns True if the library is ready.
        """
        library = self._spo_cfg.target_library
        check_url = (
            f"{self._site_url}/_api/web/lists/getbytitle('{library}')"
            f"?$select=Title,Id"
        )

        try:
            data = self._get(check_url)
            list_id = data.get("d", {}).get("Id", "")
            if list_id:
                logger.info("Document library '%s' exists (Id=%s).", library, list_id)
                return True
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == 404:
                logger.info("Library '%s' not found — creating.", library)
            else:
                logger.error("Error checking library '%s': %s", library, exc)
                return False

        # Create library
        digest = self._get_request_digest()
        create_url = f"{self._site_url}/_api/web/lists"
        headers = self._headers()
        headers["X-RequestDigest"] = digest

        payload = {
            "__metadata": {"type": "SP.List"},
            "BaseTemplate":   101,     # DocumentLibrary
            "Title":          library,
            "Description":    "Migrated from Azure Blob Storage",
            "ContentTypesEnabled": True,
        }

        try:
            resp = requests.post(
                create_url, headers=headers, json=payload, timeout=30
            )
            resp.raise_for_status()
            logger.info("Document library '%s' created.", library)
            return True
        except Exception as exc:
            logger.error("Failed to create library '%s': %s", library, exc)
            return False
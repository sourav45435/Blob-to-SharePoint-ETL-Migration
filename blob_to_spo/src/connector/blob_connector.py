"""
blob_connector.py
-----------------
Connects to Azure Blob Storage, inventories all documents matching the
allowed extensions, extracts metadata, and supports delta-load tracking
via a local state file.

Public API
----------
    connector = BlobConnector(config.blob, config.pipeline)
    inventory  = connector.build_inventory()   # → list[BlobDocument]
    new_files  = connector.filter_new(inventory)
"""

import json
import hashlib
import re
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Optional

from azure.storage.blob import (
    BlobServiceClient,
    BlobProperties,
    ContainerClient,
)
from azure.core.exceptions import AzureError
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
)

from config.settings import BlobConfig, PipelineConfig
from config.logging_config import get_logger

logger = get_logger(__name__)


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------
@dataclass
class BlobDocument:
    """Represents a single file discovered in the source container."""

    # Source identifiers
    blob_name: str                       # Full blob path, e.g. "dept/finance/Q1.pdf"
    container: str
    account_name: str

    # File attributes
    file_name: str                       # Basename, e.g. "Q1.pdf"
    extension: str                       # Lower-case with dot, e.g. ".pdf"
    size_bytes: int
    content_type: Optional[str]

    # Timestamps (UTC-aware)
    created_on: Optional[datetime]
    last_modified: Optional[datetime]

    # Blob-level metadata dict (custom properties stored on the blob)
    custom_metadata: dict = field(default_factory=dict)

    # Computed during transform phase
    source_folder: str = ""              # Parent virtual folder path
    target_path: str = ""               # Mapped SharePoint relative path
    target_folder: str = ""
    target_file_name: str = ""

    # State tracking
    etag: str = ""
    content_md5: str = ""
    migration_status: str = "pending"   # pending | success | failed | skipped
    error_message: str = ""

    @property
    def blob_url(self) -> str:
        return (
            f"https://{self.account_name}.blob.core.windows.net"
            f"/{self.container}/{self.blob_name}"
        )

    @property
    def unique_key(self) -> str:
        """Stable key used for delta-load state tracking."""
        raw = f"{self.container}/{self.blob_name}/{self.etag}"
        return hashlib.sha256(raw.encode()).hexdigest()[:16]

    def to_dict(self) -> dict:
        d = asdict(self)
        # Serialise datetime objects to ISO strings
        for k in ("created_on", "last_modified"):
            if isinstance(d[k], datetime):
                d[k] = d[k].isoformat()
        return d

    @classmethod
    def from_dict(cls, data: dict) -> "BlobDocument":
        for k in ("created_on", "last_modified"):
            if isinstance(data.get(k), str):
                data[k] = datetime.fromisoformat(data[k])
        return cls(**data)


# ---------------------------------------------------------------------------
# Connector
# ---------------------------------------------------------------------------
class BlobConnector:
    """
    Thin wrapper around the Azure Blob Storage SDK that handles:
    - Authentication (connection string or account-key)
    - Container enumeration with prefix filtering
    - Metadata extraction into BlobDocument objects
    - Delta-load state persistence
    """

    def __init__(self, blob_cfg: BlobConfig, pipeline_cfg: PipelineConfig):
        self._blob_cfg = blob_cfg
        self._pipeline_cfg = pipeline_cfg
        self._client: Optional[BlobServiceClient] = None
        self._state: dict[str, dict] = {}   # unique_key → BlobDocument dict

    # ── Authentication ─────────────────────────────────────────────────────
    def connect(self) -> None:
        """Initialise the BlobServiceClient."""
        try:
            if self._blob_cfg.connection_string:
                logger.info("Connecting via connection string.")
                self._client = BlobServiceClient.from_connection_string(
                    self._blob_cfg.connection_string
                )
            else:
                account_url = (
                    f"https://{self._blob_cfg.account_name}.blob.core.windows.net"
                )
                logger.info(
                    "Connecting to %s using account key.", account_url
                )
                from azure.storage.blob import StorageSharedKeyCredential
                credential = StorageSharedKeyCredential(
                    self._blob_cfg.account_name,
                    self._blob_cfg.account_key,
                )
                self._client = BlobServiceClient(account_url, credential=credential)

            # Quick connectivity check
            props = self._client.get_service_properties()
            logger.info("Blob Storage connection established successfully.")
        except AzureError as exc:
            logger.error("Failed to connect to Azure Blob Storage: %s", exc)
            raise

    # ── Inventory ──────────────────────────────────────────────────────────
    @retry(
        retry=retry_if_exception_type(AzureError),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=2, min=4, max=30),
        reraise=True,
    )
    def build_inventory(self) -> list[BlobDocument]:
        """
        Enumerate all blobs in the source container, filter by extension,
        and return a list of BlobDocument objects.
        """
        if self._client is None:
            self.connect()

        container_client: ContainerClient = self._client.get_container_client(
            self._blob_cfg.source_container
        )
        prefix = self._blob_cfg.source_prefix_filter or None
        allowed = set(self._pipeline_cfg.allowed_extensions)

        logger.info(
            "Starting inventory of container '%s' (prefix=%s, allowed=%s).",
            self._blob_cfg.source_container,
            prefix or "<none>",
            allowed,
        )

        documents: list[BlobDocument] = []
        skipped_ext = 0
        errors = 0

        blobs = container_client.list_blobs(
            name_starts_with=prefix,
            include=["metadata", "tags"],
        )

        for blob in blobs:
            try:
                doc = self._blob_to_document(blob)
                if doc.extension not in allowed:
                    skipped_ext += 1
                    logger.debug("Skipping %s (extension not allowed).", blob.name)
                    continue
                documents.append(doc)
            except Exception as exc:
                errors += 1
                logger.warning("Error processing blob '%s': %s", blob.name, exc)

        logger.info(
            "Inventory complete: %d documents found, %d skipped (ext), %d errors.",
            len(documents),
            skipped_ext,
            errors,
        )
        return documents

    def _blob_to_document(self, blob: BlobProperties) -> BlobDocument:
        """Convert a raw BlobProperties object into a BlobDocument."""
        name = blob.name
        posix_path = PurePosixPath(name)
        extension = posix_path.suffix.lower()

        # Safely extract timestamps
        created_on = getattr(blob, "creation_time", None)
        last_modified = getattr(blob, "last_modified", None)

        # Ensure timezone-aware datetimes (UTC)
        if created_on and created_on.tzinfo is None:
            created_on = created_on.replace(tzinfo=timezone.utc)
        if last_modified and last_modified.tzinfo is None:
            last_modified = last_modified.replace(tzinfo=timezone.utc)

        # ETag cleanup
        etag = (blob.etag or "").strip('"')

        # Content MD5 (may be absent)
        content_md5 = ""
        if blob.content_settings and blob.content_settings.content_md5:
            raw_md5 = blob.content_settings.content_md5
            if isinstance(raw_md5, (bytes, bytearray)):
                content_md5 = raw_md5.hex()
            else:
                content_md5 = str(raw_md5)

        return BlobDocument(
            blob_name=name,
            container=self._blob_cfg.source_container,
            account_name=self._blob_cfg.account_name,
            file_name=posix_path.name,
            extension=extension,
            size_bytes=blob.size or 0,
            content_type=(
                blob.content_settings.content_type
                if blob.content_settings
                else None
            ),
            created_on=created_on,
            last_modified=last_modified,
            custom_metadata=dict(blob.metadata or {}),
            source_folder=str(posix_path.parent) if posix_path.parent != PurePosixPath(".") else "",
            etag=etag,
            content_md5=content_md5,
        )

    # ── Delta load ─────────────────────────────────────────────────────────
    def load_state(self) -> None:
        """Load previously persisted migration state from JSON."""
        state_path = self._pipeline_cfg.state_file
        try:
            with open(state_path, "r", encoding="utf-8") as fh:
                self._state = json.load(fh)
            logger.info(
                "Loaded migration state: %d records from '%s'.",
                len(self._state),
                state_path,
            )
        except FileNotFoundError:
            logger.info("No existing state file found – treating as full load.")
            self._state = {}
        except json.JSONDecodeError as exc:
            logger.warning("State file corrupt (%s) – starting fresh.", exc)
            self._state = {}

    def save_state(self, documents: list[BlobDocument]) -> None:
        """Persist current document states to JSON for future delta runs."""
        import os
        state_path = self._pipeline_cfg.state_file
        os.makedirs(os.path.dirname(state_path), exist_ok=True)

        state_data = {doc.unique_key: doc.to_dict() for doc in documents}
        with open(state_path, "w", encoding="utf-8") as fh:
            json.dump(state_data, fh, indent=2, default=str)
        logger.info(
            "Saved migration state: %d records to '%s'.",
            len(state_data),
            state_path,
        )

    def filter_new(self, documents: list[BlobDocument]) -> list[BlobDocument]:
        """
        Return only documents not yet successfully migrated,
        unless force_full_load is set.
        """
        if self._pipeline_cfg.force_full_load:
            logger.info("Force full load – processing all %d documents.", len(documents))
            return documents

        new_docs = []
        for doc in documents:
            prev = self._state.get(doc.unique_key)
            if prev and prev.get("migration_status") == "success":
                doc.migration_status = "skipped"
                logger.debug("Skipping previously migrated: %s", doc.blob_name)
            else:
                new_docs.append(doc)

        logger.info(
            "Delta filter: %d new/changed documents out of %d total.",
            len(new_docs),
            len(documents),
        )
        return new_docs

    # ── Download helper ────────────────────────────────────────────────────
    @retry(
        retry=retry_if_exception_type(AzureError),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=2, min=2, max=20),
        reraise=True,
    )
    def download_blob(self, blob_name: str) -> bytes:
        """Download a single blob and return its content as bytes."""
        if self._client is None:
            self.connect()
        blob_client = self._client.get_blob_client(
            container=self._blob_cfg.source_container,
            blob=blob_name,
        )
        data = blob_client.download_blob().readall()
        logger.debug("Downloaded %s (%d bytes).", blob_name, len(data))
        return data

    # ── Staging container helper ───────────────────────────────────────────
    def ensure_staging_container(self) -> None:
        """Create the staging container if it does not already exist."""
        if self._client is None:
            self.connect()
        container_client = self._client.get_container_client(
            self._blob_cfg.staging_container
        )
        try:
            container_client.create_container()
            logger.info(
                "Created staging container '%s'.", self._blob_cfg.staging_container
            )
        except Exception as exc:
            if "ContainerAlreadyExists" in str(exc):
                logger.debug(
                    "Staging container '%s' already exists.",
                    self._blob_cfg.staging_container,
                )
            else:
                raise

    def upload_to_staging(self, blob_path: str, data: bytes) -> str:
        """
        Upload bytes to the staging container and return the full blob URL.
        """
        if self._client is None:
            self.connect()
        blob_client = self._client.get_blob_client(
            container=self._blob_cfg.staging_container,
            blob=blob_path,
        )
        blob_client.upload_blob(data, overwrite=True)
        url = (
            f"https://{self._blob_cfg.account_name}.blob.core.windows.net"
            f"/{self._blob_cfg.staging_container}/{blob_path}"
        )
        logger.debug("Staged %s → %s", blob_path, url)
        return url
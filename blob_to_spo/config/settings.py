"""
settings.py
-----------
Central configuration for the Blob → SharePoint ETL pipeline.
All secrets are read from environment variables or a .env file;
nothing sensitive is hard-coded here.
"""

import os
from pathlib import Path
from dataclasses import dataclass, field
from typing import Optional
from dotenv import load_dotenv

# Load .env from project root if present
load_dotenv(Path(__file__).parent.parent / ".env")


# ---------------------------------------------------------------------------
# Azure Blob Storage
# ---------------------------------------------------------------------------
@dataclass
class BlobConfig:
    account_name: str = field(
        default_factory=lambda: os.environ.get("AZURE_STORAGE_ACCOUNT_NAME", "")
    )
    account_key: str = field(
        default_factory=lambda: os.environ.get("AZURE_STORAGE_ACCOUNT_KEY", "")
    )
    connection_string: str = field(
        default_factory=lambda: os.environ.get("AZURE_STORAGE_CONNECTION_STRING", "")
    )
    source_container: str = field(
        default_factory=lambda: os.environ.get("AZURE_SOURCE_CONTAINER", "documents")
    )
    staging_container: str = field(
        default_factory=lambda: os.environ.get(
            "AZURE_STAGING_CONTAINER", "spo-migration-staging"
        )
    )
    # Optional SAS token for staging container (Migration API needs read access)
    staging_sas_token: str = field(
        default_factory=lambda: os.environ.get("AZURE_STAGING_SAS_TOKEN", "")
    )
    # Prefix filter – only enumerate blobs whose path starts with this value
    # Leave empty to process the entire container
    source_prefix_filter: str = field(
        default_factory=lambda: os.environ.get("AZURE_SOURCE_PREFIX_FILTER", "")
    )

    def validate(self):
        if not self.account_name and not self.connection_string:
            raise ValueError(
                "Either AZURE_STORAGE_ACCOUNT_NAME or "
                "AZURE_STORAGE_CONNECTION_STRING must be set."
            )
        if not self.source_container:
            raise ValueError("AZURE_SOURCE_CONTAINER must be set.")


# ---------------------------------------------------------------------------
# SharePoint Online
# ---------------------------------------------------------------------------
@dataclass
class SharePointConfig:
    tenant_id: str = field(
        default_factory=lambda: os.environ.get("SPO_TENANT_ID", "")
    )
    tenant_name: str = field(
        default_factory=lambda: os.environ.get("SPO_TENANT_NAME", "")
    )          # e.g. "contoso"  → contoso.sharepoint.com
    client_id: str = field(
        default_factory=lambda: os.environ.get("SPO_CLIENT_ID", "")
    )
    client_secret: str = field(
        default_factory=lambda: os.environ.get("SPO_CLIENT_SECRET", "")
    )
    # Target site relative URL, e.g. "/sites/MyProject"
    target_site_url: str = field(
        default_factory=lambda: os.environ.get("SPO_TARGET_SITE_URL", "")
    )
    # Target document library, e.g. "Documents"
    target_library: str = field(
        default_factory=lambda: os.environ.get("SPO_TARGET_LIBRARY", "Documents")
    )
    # Full admin URL used for Migration API calls
    admin_url: str = field(
        default_factory=lambda: os.environ.get("SPO_ADMIN_URL", "")
    )           # e.g. https://contoso-admin.sharepoint.com

    @property
    def site_url(self) -> str:
        if self.tenant_name and self.target_site_url:
            return f"https://{self.tenant_name}.sharepoint.com{self.target_site_url}"
        return os.environ.get("SPO_SITE_FULL_URL", "")

    def validate(self):
        missing = [
            k for k, v in {
                "SPO_TENANT_ID": self.tenant_id,
                "SPO_CLIENT_ID": self.client_id,
                "SPO_CLIENT_SECRET": self.client_secret,
                "SPO_TARGET_SITE_URL": self.target_site_url,
            }.items() if not v
        ]
        if missing:
            raise ValueError(f"Missing SharePoint config values: {missing}")


# ---------------------------------------------------------------------------
# Pipeline behaviour
# ---------------------------------------------------------------------------
@dataclass
class PipelineConfig:
    # Path to the folder-mapping CSV (relative to project root)
    mapping_file: str = field(
        default_factory=lambda: os.environ.get(
            "PIPELINE_MAPPING_FILE", "mappings/folder_mapping.csv"
        )
    )
    # Allowed file extensions (lower-case, with dot)
    allowed_extensions: tuple = (".pdf", ".csv", ".html", ".htm")
    # Max blob size to migrate in one job (bytes). Files above this threshold
    # are chunked across multiple packages.
    max_package_size_bytes: int = 200 * 1024 * 1024   # 200 MB
    # Max number of files per package
    max_files_per_package: int = 500
    # State file path for delta-load tracking
    state_file: str = field(
        default_factory=lambda: os.environ.get(
            "PIPELINE_STATE_FILE", "output/migration_state.json"
        )
    )
    # Whether to re-migrate files that were previously successful
    force_full_load: bool = field(
        default_factory=lambda: os.environ.get(
            "PIPELINE_FORCE_FULL_LOAD", "false"
        ).lower() == "true"
    )
    # Dry run – inventory + transform only, no actual upload/import
    dry_run: bool = field(
        default_factory=lambda: os.environ.get(
            "PIPELINE_DRY_RUN", "false"
        ).lower() == "true"
    )
    # Logging level
    log_level: str = field(
        default_factory=lambda: os.environ.get("PIPELINE_LOG_LEVEL", "INFO")
    )
    # Output directory for reports
    output_dir: str = field(
        default_factory=lambda: os.environ.get("PIPELINE_OUTPUT_DIR", "output")
    )
    # Number of seconds to wait between Migration API status polls
    poll_interval_seconds: int = int(
        os.environ.get("PIPELINE_POLL_INTERVAL", "30")
    )
    # Maximum total wait time for a migration job (seconds)
    job_timeout_seconds: int = int(
        os.environ.get("PIPELINE_JOB_TIMEOUT", "3600")
    )
    # Number of retry attempts for transient errors
    max_retries: int = int(os.environ.get("PIPELINE_MAX_RETRIES", "3"))


# ---------------------------------------------------------------------------
# Convenience top-level config object
# ---------------------------------------------------------------------------
@dataclass
class AppConfig:
    blob: BlobConfig = field(default_factory=BlobConfig)
    spo: SharePointConfig = field(default_factory=SharePointConfig)
    pipeline: PipelineConfig = field(default_factory=PipelineConfig)

    def validate_all(self):
        self.blob.validate()
        self.spo.validate()

    @classmethod
    def from_env(cls) -> "AppConfig":
        cfg = cls()
        return cfg


# Singleton for import convenience
config = AppConfig.from_env()
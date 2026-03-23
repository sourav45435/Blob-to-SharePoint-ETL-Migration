"""
conftest.py
-----------
Shared pytest configuration and fixtures available to all test modules.
"""

import sys
import os
from pathlib import Path

# ── Ensure project root is on sys.path so all imports resolve ─────────────
PROJECT_ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

# ── Suppress noisy Azure / MSAL log output during tests ──────────────────
import logging
for noisy in ("azure", "urllib3", "requests", "msal", "office365"):
    logging.getLogger(noisy).setLevel(logging.CRITICAL)


# ── Common test data factories ────────────────────────────────────────────
import pytest
from datetime import datetime, timezone
from src.connector.blob_connector import BlobDocument


@pytest.fixture(scope="session")
def sample_blob_documents():
    """
    A representative set of BlobDocuments covering all supported
    file types and a variety of folder structures.
    """
    return [
        BlobDocument(
            blob_name="dept/finance/2024/Q1_Report.pdf",
            container="documents", account_name="testaccount",
            file_name="Q1_Report.pdf", extension=".pdf",
            size_bytes=512_000,
            content_type="application/pdf",
            created_on=datetime(2024, 1, 15, tzinfo=timezone.utc),
            last_modified=datetime(2024, 3, 31, tzinfo=timezone.utc),
            source_folder="dept/finance/2024",
            target_folder="Finance/Corporate/2024",
            target_file_name="Q1_Report.pdf",
            target_path="Finance/Corporate/2024/Q1_Report.pdf",
            etag="etag-001", content_md5="abc123",
            migration_status="pending",
        ),
        BlobDocument(
            blob_name="dept/hr/policies/leave_policy.pdf",
            container="documents", account_name="testaccount",
            file_name="leave_policy.pdf", extension=".pdf",
            size_bytes=128_000,
            content_type="application/pdf",
            created_on=datetime(2023, 11, 1, tzinfo=timezone.utc),
            last_modified=datetime(2024, 2, 14, tzinfo=timezone.utc),
            source_folder="dept/hr/policies",
            target_folder="People/HumanResources/policies",
            target_file_name="leave_policy.pdf",
            target_path="People/HumanResources/policies/leave_policy.pdf",
            etag="etag-002", content_md5="def456",
            migration_status="pending",
        ),
        BlobDocument(
            blob_name="shared/templates/invoice_template.html",
            container="documents", account_name="testaccount",
            file_name="invoice_template.html", extension=".html",
            size_bytes=24_000,
            content_type="text/html",
            created_on=datetime(2023, 6, 1, tzinfo=timezone.utc),
            last_modified=datetime(2023, 8, 15, tzinfo=timezone.utc),
            source_folder="shared/templates",
            target_folder="shared/templates",
            target_file_name="invoice_template.html",
            target_path="shared/templates/invoice_template.html",
            etag="etag-003", content_md5="ghi789",
            migration_status="pending",
        ),
        BlobDocument(
            blob_name="dept/finance/data/transactions_2024.csv",
            container="documents", account_name="testaccount",
            file_name="transactions_2024.csv", extension=".csv",
            size_bytes=2_048_000,
            content_type="text/csv",
            created_on=datetime(2024, 1, 1, tzinfo=timezone.utc),
            last_modified=datetime(2024, 6, 30, tzinfo=timezone.utc),
            source_folder="dept/finance/data",
            target_folder="Finance/Corporate/data",
            target_file_name="transactions_2024.csv",
            target_path="Finance/Corporate/data/transactions_2024.csv",
            etag="etag-004", content_md5="jkl012",
            migration_status="pending",
        ),
        BlobDocument(
            blob_name="dept/temp/scratch.pdf",
            container="documents", account_name="testaccount",
            file_name="scratch.pdf", extension=".pdf",
            size_bytes=4_096,
            content_type="application/pdf",
            created_on=datetime(2024, 5, 1, tzinfo=timezone.utc),
            last_modified=datetime(2024, 5, 1, tzinfo=timezone.utc),
            source_folder="dept/temp",
            target_folder="",
            target_file_name="scratch.pdf",
            target_path="",
            etag="etag-005", content_md5="mno345",
            migration_status="skipped",
        ),
    ]


@pytest.fixture(scope="session")
def pdf_documents(sample_blob_documents):
    return [d for d in sample_blob_documents if d.extension == ".pdf"]


@pytest.fixture(scope="session")
def csv_documents(sample_blob_documents):
    return [d for d in sample_blob_documents if d.extension == ".csv"]


@pytest.fixture(scope="session")
def html_documents(sample_blob_documents):
    return [d for d in sample_blob_documents if d.extension in (".html", ".htm")]
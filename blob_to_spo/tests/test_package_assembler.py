"""
test_package_assembler.py
-------------------------
Unit tests for the PackageAssembler — verifies batching logic,
ZIP structure, and staging upload behaviour without real Azure calls.
Run with:  pytest tests/test_package_assembler.py -v
"""

import io
import zipfile
import pytest
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

from config.settings import BlobConfig, PipelineConfig, SharePointConfig
from src.connector.blob_connector import BlobDocument, BlobConnector
from src.packager.package_assembler import (
    PackageAssembler,
    MigrationPackage,
    AssemblyResult,
    _batch_documents,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------
@pytest.fixture
def blob_cfg():
    return BlobConfig(
        account_name      = "testaccount",
        account_key       = "dGVzdA==",
        connection_string = "",
        source_container  = "documents",
        staging_container = "spo-staging",
        staging_sas_token = "?sv=test",
    )


@pytest.fixture
def pipeline_cfg(tmp_path):
    return PipelineConfig(
        allowed_extensions     = (".pdf", ".csv", ".html"),
        max_package_size_bytes = 10 * 1024 * 1024,   # 10 MB for tests
        max_files_per_package  = 5,
        state_file             = str(tmp_path / "state.json"),
        force_full_load        = False,
        dry_run                = True,   # no real uploads in tests
        log_level              = "WARNING",
        output_dir             = str(tmp_path / "output"),
    )


@pytest.fixture
def spo_cfg():
    return SharePointConfig(
        tenant_id      = "tenant-id",
        tenant_name    = "contoso",
        client_id      = "client-id",
        client_secret  = "secret",
        target_site_url = "/sites/Test",
        target_library  = "Documents",
        admin_url       = "https://contoso-admin.sharepoint.com",
    )


@pytest.fixture
def mock_connector(blob_cfg, pipeline_cfg):
    conn = MagicMock(spec=BlobConnector)
    conn._blob_cfg    = blob_cfg
    conn._pipeline_cfg = pipeline_cfg
    conn.download_blob.return_value = b"PDF file content placeholder"
    conn.ensure_staging_container.return_value = None
    conn.upload_to_staging.return_value = (
        "https://testaccount.blob.core.windows.net/spo-staging/test.zip"
    )
    return conn


@pytest.fixture
def assembler(mock_connector, blob_cfg, pipeline_cfg, spo_cfg):
    return PackageAssembler(mock_connector, blob_cfg, pipeline_cfg, spo_cfg)


def _make_doc(
    blob_name: str,
    size: int = 1024,
    target_folder: str = "Finance",
    target_file_name: str = None,
) -> BlobDocument:
    from pathlib import PurePosixPath
    p = PurePosixPath(blob_name)
    fname = target_file_name or p.name
    return BlobDocument(
        blob_name        = blob_name,
        container        = "documents",
        account_name     = "testaccount",
        file_name        = p.name,
        extension        = p.suffix.lower(),
        size_bytes       = size,
        content_type     = "application/pdf",
        created_on       = datetime(2024, 1, 1, tzinfo=timezone.utc),
        last_modified    = datetime(2024, 6, 1, tzinfo=timezone.utc),
        source_folder    = str(p.parent) if str(p.parent) != "." else "",
        target_folder    = target_folder,
        target_file_name = fname,
        target_path      = f"{target_folder}/{fname}",
    )


# ---------------------------------------------------------------------------
# _batch_documents
# ---------------------------------------------------------------------------
class TestBatchDocuments:
    def test_single_batch_under_limits(self):
        docs = [_make_doc(f"file{i}.pdf", size=100) for i in range(3)]
        batches = _batch_documents(docs, max_bytes=10_000, max_files=10)
        assert len(batches) == 1
        assert len(batches[0]) == 3

    def test_splits_on_file_count(self):
        docs = [_make_doc(f"file{i}.pdf", size=100) for i in range(12)]
        batches = _batch_documents(docs, max_bytes=10_000_000, max_files=5)
        assert len(batches) == 3
        # First two batches have 5 files each, last has 2
        assert len(batches[0]) == 5
        assert len(batches[1]) == 5
        assert len(batches[2]) == 2

    def test_splits_on_size(self):
        # Each file is 4 MB; max batch size is 10 MB → max 2 per batch
        mb4 = 4 * 1024 * 1024
        docs = [_make_doc(f"file{i}.pdf", size=mb4) for i in range(6)]
        batches = _batch_documents(docs, max_bytes=10 * 1024 * 1024, max_files=100)
        # 6 files × 4 MB = 24 MB → should be at least 3 batches
        assert len(batches) >= 3
        for batch in batches:
            total = sum(d.size_bytes for d in batch)
            assert total <= 10 * 1024 * 1024

    def test_oversized_file_gets_own_batch(self):
        huge = _make_doc("giant.pdf", size=500 * 1024 * 1024)   # 500 MB
        small1 = _make_doc("a.pdf", size=100)
        small2 = _make_doc("b.pdf", size=100)
        batches = _batch_documents([small1, huge, small2], max_bytes=200 * 1024 * 1024, max_files=100)
        # giant should be alone
        giant_batch = next(b for b in batches if any(d.blob_name == "giant.pdf" for d in b))
        assert len(giant_batch) == 1

    def test_empty_list_returns_empty(self):
        batches = _batch_documents([], max_bytes=10_000, max_files=10)
        assert batches == []

    def test_single_file(self):
        doc = _make_doc("single.pdf", size=512)
        batches = _batch_documents([doc], max_bytes=10_000, max_files=10)
        assert len(batches) == 1
        assert len(batches[0]) == 1


# ---------------------------------------------------------------------------
# PackageAssembler.assemble_all() — dry run (no real uploads)
# ---------------------------------------------------------------------------
class TestAssembleAll:
    def test_returns_assembly_result(self, assembler):
        docs = [_make_doc(f"dept/finance/f{i}.pdf") for i in range(3)]
        result = assembler.assemble_all(docs, run_id="test_run_001")
        assert isinstance(result, AssemblyResult)
        assert result.run_id == "test_run_001"

    def test_package_count_respects_max_files(self, assembler):
        # max_files_per_package = 5 in fixture
        docs = [_make_doc(f"file{i}.pdf") for i in range(11)]
        result = assembler.assemble_all(docs, run_id="test_run_002")
        assert len(result.packages) == 3

    def test_total_docs_matches_input(self, assembler):
        docs = [_make_doc(f"file{i}.csv") for i in range(7)]
        result = assembler.assemble_all(docs, run_id="test_run_003")
        assert result.total_docs == 7

    def test_empty_docs_returns_empty_result(self, assembler):
        result = assembler.assemble_all([], run_id="empty_run")
        assert result.packages == []
        assert result.total_docs == 0

    def test_packages_have_staging_url(self, assembler):
        docs = [_make_doc("file.pdf")]
        result = assembler.assemble_all(docs, run_id="url_test")
        for pkg in result.packages:
            assert "testaccount.blob.core.windows.net" in pkg.staging_url

    def test_packages_marked_uploaded_on_dry_run(self, assembler):
        docs = [_make_doc("file.pdf")]
        result = assembler.assemble_all(docs, run_id="dry_run_test")
        for pkg in result.packages:
            assert pkg.status == "uploaded"


# ---------------------------------------------------------------------------
# ZIP structure verification
# ---------------------------------------------------------------------------
class TestZipStructure:
    def test_zip_contains_required_manifests(self, assembler):
        docs = [_make_doc("dept/finance/report.pdf")]
        pkg = MigrationPackage(
            package_id   = "test_pkg_001",
            run_id       = "test_run",
            staging_path = "test_run/test_pkg_001.zip",
            staging_url  = "https://testaccount.blob.core.windows.net/spo-staging/test_run/test_pkg_001.zip",
            documents    = docs,
        )
        zip_bytes = assembler._build_zip(pkg)

        required_files = {
            "ExportSettings.xml",
            "LookupList.xml",
            "Manifest.xml",
            "Requirements.xml",
            "RootObjectMap.xml",
            "SystemData.xml",
            "UserGroupMap.xml",
        }
        with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
            names = set(zf.namelist())
            for required in required_files:
                assert required in names, f"Missing {required} in ZIP"

    def test_zip_contains_source_file(self, assembler):
        docs = [_make_doc("dept/finance/report.pdf", target_file_name="report.pdf")]
        pkg = MigrationPackage(
            package_id   = "test_pkg_002",
            run_id       = "test_run",
            staging_path = "test_run/test_pkg_002.zip",
            staging_url  = "https://testaccount.blob.core.windows.net/spo-staging/test_run/test_pkg_002.zip",
            documents    = docs,
        )
        zip_bytes = assembler._build_zip(pkg)

        with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
            source_files = [n for n in zf.namelist() if n.startswith("SourceFiles/")]
            assert len(source_files) == 1
            assert "report.pdf" in source_files[0]

    def test_zip_deduplicates_same_filenames(self, assembler):
        """Two files with the same target name should both appear in the ZIP."""
        doc1 = _make_doc("folder1/report.pdf", target_file_name="report.pdf")
        doc2 = _make_doc("folder2/report.pdf", target_file_name="report.pdf")
        pkg = MigrationPackage(
            package_id   = "test_pkg_003",
            run_id       = "test_run",
            staging_path = "test_run/test_pkg_003.zip",
            staging_url  = "https://testaccount.blob.core.windows.net/spo-staging/test_pkg_003.zip",
            documents    = [doc1, doc2],
        )
        zip_bytes = assembler._build_zip(pkg)

        with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
            source_files = [n for n in zf.namelist() if n.startswith("SourceFiles/")]
            assert len(source_files) == 2

    def test_manifest_xml_is_valid_xml(self, assembler):
        from lxml import etree
        docs = [
            _make_doc("dept/finance/q1.pdf"),
            _make_doc("dept/hr/policy.html"),
        ]
        pkg = MigrationPackage(
            package_id   = "test_pkg_004",
            run_id       = "test_run",
            staging_path = "test_run/test_pkg_004.zip",
            staging_url  = "https://testaccount.blob.core.windows.net/spo-staging/test_pkg_004.zip",
            documents    = docs,
        )
        zip_bytes = assembler._build_zip(pkg)

        with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
            manifest_bytes = zf.read("Manifest.xml")
            # Should not raise
            tree = etree.fromstring(manifest_bytes)
            assert tree is not None

    def test_download_failure_marks_doc_failed(self, assembler, mock_connector):
        mock_connector.download_blob.side_effect = Exception("Network error")
        doc = _make_doc("dept/finance/broken.pdf")
        pkg = MigrationPackage(
            package_id   = "test_pkg_005",
            run_id       = "test_run",
            staging_path = "test_run/test_pkg_005.zip",
            staging_url  = "https://testaccount.blob.core.windows.net/spo-staging/test_pkg_005.zip",
            documents    = [doc],
        )
        # Should not raise
        assembler._build_zip(pkg)
        assert doc.migration_status == "failed"
        assert "Network error" in doc.error_message


# ---------------------------------------------------------------------------
# MigrationPackage data model
# ---------------------------------------------------------------------------
class TestMigrationPackage:
    def test_default_status_is_pending(self):
        pkg = MigrationPackage(
            package_id   = "p1",
            run_id       = "r1",
            staging_path = "r1/p1.zip",
            staging_url  = "https://example.com/r1/p1.zip",
        )
        assert pkg.status == "pending"

    def test_created_at_is_set(self):
        pkg = MigrationPackage(
            package_id   = "p2",
            run_id       = "r1",
            staging_path = "r1/p2.zip",
            staging_url  = "https://example.com/r1/p2.zip",
        )
        assert pkg.created_at != ""
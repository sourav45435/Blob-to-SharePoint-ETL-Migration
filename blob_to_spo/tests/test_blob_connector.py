"""
test_blob_connector.py
----------------------
Unit tests for BlobConnector — all Azure SDK calls are mocked so no
real storage account is needed.
Run with:  pytest tests/test_blob_connector.py -v
"""

import json
import pytest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch, PropertyMock

from config.settings import BlobConfig, PipelineConfig
from src.connector.blob_connector import BlobConnector, BlobDocument


# ---------------------------------------------------------------------------
# Shared fixtures
# ---------------------------------------------------------------------------
@pytest.fixture
def blob_cfg():
    return BlobConfig(
        account_name       = "testaccount",
        account_key        = "dGVzdGtleQ==",
        connection_string  = "",
        source_container   = "documents",
        staging_container  = "spo-staging",
        staging_sas_token  = "?sv=test",
        source_prefix_filter = "",
    )


@pytest.fixture
def pipeline_cfg(tmp_path):
    return PipelineConfig(
        allowed_extensions     = (".pdf", ".csv", ".html", ".htm"),
        max_package_size_bytes = 200 * 1024 * 1024,
        max_files_per_package  = 500,
        state_file             = str(tmp_path / "state.json"),
        force_full_load        = False,
        dry_run                = False,
        log_level              = "WARNING",
        output_dir             = str(tmp_path / "output"),
    )


@pytest.fixture
def connector(blob_cfg, pipeline_cfg):
    return BlobConnector(blob_cfg, pipeline_cfg)


def _make_blob_props(
    name: str,
    size: int = 2048,
    etag: str = '"abc123"',
    created: datetime = None,
    modified: datetime = None,
    metadata: dict = None,
) -> MagicMock:
    """Return a mock BlobProperties-like object."""
    blob = MagicMock()
    blob.name = name
    blob.size = size
    blob.etag = etag

    blob.creation_time  = created  or datetime(2024, 1, 15, tzinfo=timezone.utc)
    blob.last_modified  = modified or datetime(2024, 6, 20, tzinfo=timezone.utc)
    blob.metadata       = metadata or {}

    cs = MagicMock()
    cs.content_type = "application/pdf"
    cs.content_md5  = b"\xab\xcd\xef\x01"
    blob.content_settings = cs

    return blob


# ---------------------------------------------------------------------------
# BlobConnector.connect()
# ---------------------------------------------------------------------------
class TestConnect:
    @patch("src.connector.blob_connector.BlobServiceClient")
    def test_connect_via_account_key(self, mock_bsc_cls, connector):
        mock_client = MagicMock()
        mock_bsc_cls.return_value = mock_client
        connector.connect()
        assert connector._client is not None

    @patch("src.connector.blob_connector.BlobServiceClient.from_connection_string")
    def test_connect_via_connection_string(self, mock_from_cs, blob_cfg, pipeline_cfg):
        blob_cfg.connection_string = "DefaultEndpointsProtocol=https;AccountName=x"
        conn = BlobConnector(blob_cfg, pipeline_cfg)
        mock_client = MagicMock()
        mock_from_cs.return_value = mock_client
        conn.connect()
        mock_from_cs.assert_called_once_with(blob_cfg.connection_string)


# ---------------------------------------------------------------------------
# BlobConnector._blob_to_document()
# ---------------------------------------------------------------------------
class TestBlobToDocument:
    def test_basic_pdf(self, connector):
        blob = _make_blob_props("dept/finance/Q1.pdf", size=1024)
        doc = connector._blob_to_document(blob)

        assert doc.blob_name   == "dept/finance/Q1.pdf"
        assert doc.file_name   == "Q1.pdf"
        assert doc.extension   == ".pdf"
        assert doc.size_bytes  == 1024
        assert doc.source_folder == "dept/finance"
        assert doc.etag        == "abc123"   # quotes stripped

    def test_csv_extension(self, connector):
        blob = _make_blob_props("reports/data.csv")
        doc = connector._blob_to_document(blob)
        assert doc.extension == ".csv"

    def test_html_extension_lower(self, connector):
        blob = _make_blob_props("pages/INDEX.HTML")
        doc = connector._blob_to_document(blob)
        assert doc.extension == ".html"

    def test_root_level_blob_has_empty_folder(self, connector):
        blob = _make_blob_props("readme.pdf")
        doc = connector._blob_to_document(blob)
        assert doc.source_folder == ""

    def test_timestamps_are_utc_aware(self, connector):
        naive_dt = datetime(2024, 3, 10, 12, 0, 0)   # naive
        blob = _make_blob_props("file.pdf", created=naive_dt, modified=naive_dt)
        doc = connector._blob_to_document(blob)
        assert doc.created_on.tzinfo  is not None
        assert doc.last_modified.tzinfo is not None

    def test_content_md5_hex_extracted(self, connector):
        blob = _make_blob_props("file.pdf")
        doc = connector._blob_to_document(blob)
        assert doc.content_md5 == "abcdef01"

    def test_custom_metadata_preserved(self, connector):
        blob = _make_blob_props("file.pdf", metadata={"department": "Finance", "year": "2024"})
        doc = connector._blob_to_document(blob)
        assert doc.custom_metadata["department"] == "Finance"
        assert doc.custom_metadata["year"] == "2024"

    def test_blob_url_property(self, connector):
        blob = _make_blob_props("dept/hr/policy.pdf")
        doc = connector._blob_to_document(blob)
        assert "testaccount.blob.core.windows.net" in doc.blob_url
        assert "dept/hr/policy.pdf" in doc.blob_url

    def test_unique_key_deterministic(self, connector):
        blob = _make_blob_props("file.pdf", etag='"etag-xyz"')
        doc1 = connector._blob_to_document(blob)
        doc2 = connector._blob_to_document(blob)
        assert doc1.unique_key == doc2.unique_key

    def test_unique_key_differs_on_etag_change(self, connector):
        blob1 = _make_blob_props("file.pdf", etag='"etag-001"')
        blob2 = _make_blob_props("file.pdf", etag='"etag-002"')
        doc1 = connector._blob_to_document(blob1)
        doc2 = connector._blob_to_document(blob2)
        assert doc1.unique_key != doc2.unique_key


# ---------------------------------------------------------------------------
# BlobConnector.build_inventory()
# ---------------------------------------------------------------------------
class TestBuildInventory:
    def _setup_mock_client(self, connector, blobs: list):
        mock_client = MagicMock()
        container_client = MagicMock()
        container_client.list_blobs.return_value = iter(blobs)
        mock_client.get_container_client.return_value = container_client
        connector._client = mock_client
        return mock_client

    def test_filters_allowed_extensions(self, connector):
        blobs = [
            _make_blob_props("doc.pdf"),
            _make_blob_props("data.csv"),
            _make_blob_props("image.png"),    # should be filtered
            _make_blob_props("video.mp4"),    # should be filtered
            _make_blob_props("page.html"),
        ]
        self._setup_mock_client(connector, blobs)
        docs = connector.build_inventory()
        assert len(docs) == 3
        exts = {d.extension for d in docs}
        assert ".png" not in exts
        assert ".mp4" not in exts

    def test_returns_blob_documents(self, connector):
        blobs = [_make_blob_props("report.pdf")]
        self._setup_mock_client(connector, blobs)
        docs = connector.build_inventory()
        assert all(isinstance(d, BlobDocument) for d in docs)

    def test_empty_container(self, connector):
        self._setup_mock_client(connector, [])
        docs = connector.build_inventory()
        assert docs == []

    def test_exception_per_blob_does_not_abort(self, connector):
        bad_blob = MagicMock()
        bad_blob.name = "bad.pdf"
        bad_blob.size = None
        bad_blob.etag = None
        bad_blob.creation_time  = None
        bad_blob.last_modified  = None
        bad_blob.metadata       = None
        bad_blob.content_settings = None

        good_blob = _make_blob_props("good.pdf")

        mock_client = MagicMock()
        container_client = MagicMock()
        container_client.list_blobs.return_value = iter([bad_blob, good_blob])
        mock_client.get_container_client.return_value = container_client
        connector._client = mock_client

        # Should not raise; bad blob is skipped
        docs = connector.build_inventory()
        # At minimum the good blob should come through
        assert any(d.file_name == "good.pdf" for d in docs)


# ---------------------------------------------------------------------------
# Delta-load state management
# ---------------------------------------------------------------------------
class TestDeltaLoad:
    def _make_successful_doc(self, blob_name: str, connector) -> BlobDocument:
        blob = _make_blob_props(blob_name)
        doc = connector._blob_to_document(blob)
        doc.migration_status = "success"
        return doc

    def test_save_and_load_state(self, connector):
        doc = self._make_successful_doc("dept/finance/q1.pdf", connector)
        connector.save_state([doc])
        connector.load_state()
        assert doc.unique_key in connector._state

    def test_filter_skips_successful(self, connector):
        doc = self._make_successful_doc("dept/finance/q1.pdf", connector)
        connector.save_state([doc])
        connector.load_state()

        # Re-create a fresh doc with same etag (same unique_key)
        doc2 = self._make_successful_doc("dept/finance/q1.pdf", connector)
        new_docs = connector.filter_new([doc2])
        assert len(new_docs) == 0

    def test_filter_includes_pending(self, connector):
        blob = _make_blob_props("dept/hr/new.csv")
        doc = connector._blob_to_document(blob)
        # State is empty — doc should be included
        new_docs = connector.filter_new([doc])
        assert len(new_docs) == 1

    def test_force_full_load_includes_all(self, connector):
        connector._pipeline_cfg.force_full_load = True
        doc = self._make_successful_doc("dept/finance/q1.pdf", connector)
        connector.save_state([doc])
        connector.load_state()
        doc2 = self._make_successful_doc("dept/finance/q1.pdf", connector)
        new_docs = connector.filter_new([doc2])
        assert len(new_docs) == 1

    def test_load_state_handles_missing_file(self, connector):
        connector._pipeline_cfg.state_file = "/nonexistent/path/state.json"
        connector.load_state()   # should not raise
        assert connector._state == {}

    def test_load_state_handles_corrupt_json(self, connector, tmp_path):
        state_path = str(tmp_path / "corrupt_state.json")
        with open(state_path, "w") as fh:
            fh.write("THIS IS NOT JSON {{{")
        connector._pipeline_cfg.state_file = state_path
        connector.load_state()   # should not raise
        assert connector._state == {}


# ---------------------------------------------------------------------------
# BlobDocument serialisation
# ---------------------------------------------------------------------------
class TestBlobDocumentSerialisation:
    def test_to_dict_round_trip(self, connector):
        blob = _make_blob_props("dept/finance/q1.pdf")
        doc  = connector._blob_to_document(blob)
        data = doc.to_dict()
        restored = BlobDocument.from_dict(data)
        assert restored.blob_name  == doc.blob_name
        assert restored.file_name  == doc.file_name
        assert restored.size_bytes == doc.size_bytes
        assert restored.extension  == doc.extension

    def test_datetimes_serialised_as_strings(self, connector):
        blob = _make_blob_props("file.pdf")
        doc  = connector._blob_to_document(blob)
        data = doc.to_dict()
        assert isinstance(data["created_on"],   str)
        assert isinstance(data["last_modified"], str)

    def test_from_dict_restores_datetimes(self, connector):
        blob = _make_blob_props("file.pdf")
        doc  = connector._blob_to_document(blob)
        data = doc.to_dict()
        restored = BlobDocument.from_dict(data)
        assert isinstance(restored.created_on,   datetime)
        assert isinstance(restored.last_modified, datetime)
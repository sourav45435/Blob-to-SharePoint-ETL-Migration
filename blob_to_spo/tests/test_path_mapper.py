"""
test_path_mapper.py
-------------------
Unit tests for the PathMapper transform engine.
Run with:  pytest tests/test_path_mapper.py -v
"""

import os
import csv
import tempfile
import pytest
from src.transform.path_mapper import (
    PathMapper,
    MappingRule,
    sanitise_segment,
    sanitise_path,
    truncate_path,
)
from src.connector.blob_connector import BlobDocument
from datetime import datetime, timezone


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------
MAPPING_ROWS = [
    {"source_prefix": "dept/finance",        "target_prefix": "Finance/Corporate",  "action": "rename",      "merge_target": "", "notes": ""},
    {"source_prefix": "dept/hr",             "target_prefix": "People/HR",          "action": "rename",      "merge_target": "", "notes": ""},
    {"source_prefix": "dept/temp",           "target_prefix": "",                   "action": "exclude",     "merge_target": "", "notes": ""},
    {"source_prefix": "dept/it/old-projects","target_prefix": "Tech/Legacy",        "action": "merge",       "merge_target": "Tech/Legacy", "notes": ""},
    {"source_prefix": "shared/*",            "target_prefix": "Shared",             "action": "rename",      "merge_target": "", "notes": ""},
    {"source_prefix": "archive",             "target_prefix": "Archive",            "action": "passthrough", "merge_target": "", "notes": ""},
]


@pytest.fixture
def mapping_file(tmp_path):
    """Write a temp CSV mapping file and return its path."""
    path = tmp_path / "folder_mapping.csv"
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(
            fh,
            fieldnames=["source_prefix", "target_prefix", "action", "merge_target", "notes"],
        )
        writer.writeheader()
        writer.writerows(MAPPING_ROWS)
    return str(path)


@pytest.fixture
def mapper(mapping_file):
    return PathMapper(mapping_file, target_library="Documents")


def _make_doc(blob_name: str, size: int = 1024) -> BlobDocument:
    from pathlib import PurePosixPath
    p = PurePosixPath(blob_name)
    return BlobDocument(
        blob_name    = blob_name,
        container    = "documents",
        account_name = "testaccount",
        file_name    = p.name,
        extension    = p.suffix.lower(),
        size_bytes   = size,
        content_type = None,
        created_on   = datetime(2024, 1, 1, tzinfo=timezone.utc),
        last_modified= datetime(2024, 6, 1, tzinfo=timezone.utc),
        source_folder= str(p.parent) if str(p.parent) != "." else "",
    )


# ---------------------------------------------------------------------------
# sanitise_segment
# ---------------------------------------------------------------------------
class TestSanitiseSegment:
    def test_removes_invalid_chars(self):
        assert sanitise_segment("file~#%.pdf") == "file___.pdf"

    def test_strips_leading_trailing_spaces(self):
        assert sanitise_segment("  hello  ") == "hello"

    def test_strips_leading_trailing_dots(self):
        assert sanitise_segment("...report...") == "report"

    def test_empty_becomes_underscore(self):
        assert sanitise_segment("") == "_"

    def test_clean_name_unchanged(self):
        assert sanitise_segment("Q1_Report_2024.pdf") == "Q1_Report_2024.pdf"

    def test_backslash_replaced(self):
        assert "\\" not in sanitise_segment("path\\file.pdf")


# ---------------------------------------------------------------------------
# sanitise_path
# ---------------------------------------------------------------------------
class TestSanitisePath:
    def test_multi_slash_collapsed(self):
        result = sanitise_path("dept//finance///reports")
        assert "//" not in result

    def test_leading_trailing_slash_stripped(self):
        result = sanitise_path("/dept/finance/")
        assert not result.startswith("/")
        assert not result.endswith("/")

    def test_segments_sanitised(self):
        result = sanitise_path("dept/fin#ance/Q1.pdf")
        assert "#" not in result


# ---------------------------------------------------------------------------
# truncate_path
# ---------------------------------------------------------------------------
class TestTruncatePath:
    def test_short_path_unchanged(self):
        path = "Finance/Reports/Q1.pdf"
        assert truncate_path(path, max_len=260) == path

    def test_long_path_truncated(self):
        long_stem = "A" * 300
        path = f"Finance/Reports/{long_stem}.pdf"
        result = truncate_path(path, max_len=260)
        assert len(result) <= 260

    def test_extension_preserved_after_truncate(self):
        long_stem = "B" * 300
        path = f"Finance/{long_stem}.csv"
        result = truncate_path(path, max_len=260)
        assert result.endswith(".csv")


# ---------------------------------------------------------------------------
# MappingRule validation
# ---------------------------------------------------------------------------
class TestMappingRule:
    def test_invalid_action_raises(self):
        with pytest.raises(ValueError, match="Invalid action"):
            MappingRule(source_prefix="x", target_prefix="y", action="teleport")

    def test_valid_actions_accepted(self):
        for action in ("rename", "merge", "exclude", "passthrough"):
            rule = MappingRule(source_prefix="x", target_prefix="y", action=action)
            assert rule.action == action

    def test_slashes_normalised(self):
        rule = MappingRule(source_prefix="/dept/finance/", target_prefix="/Finance/", action="rename")
        assert not rule.source_prefix.startswith("/")
        assert not rule.target_prefix.startswith("/")


# ---------------------------------------------------------------------------
# PathMapper — rule matching
# ---------------------------------------------------------------------------
class TestPathMapperMatching:
    def test_exact_match_rename(self, mapper):
        doc = _make_doc("dept/finance/Q1.pdf")
        result = mapper.transform(doc)
        assert result.action_applied == "rename"
        assert result.target_folder.startswith("Finance/Corporate")

    def test_prefix_match_rename(self, mapper):
        doc = _make_doc("dept/finance/2024/annual.pdf")
        result = mapper.transform(doc)
        assert result.action_applied == "rename"
        assert "Finance/Corporate" in result.target_folder
        assert "2024" in result.target_folder    # sub-folder preserved

    def test_exclude_action(self, mapper):
        doc = _make_doc("dept/temp/scratch.csv")
        result = mapper.transform(doc)
        assert result.excluded is True
        assert result.action_applied == "exclude"

    def test_merge_action_flattens(self, mapper):
        doc = _make_doc("dept/it/old-projects/subdir/legacy.pdf")
        result = mapper.transform(doc)
        assert result.action_applied == "merge"
        assert result.target_folder == "Tech/Legacy"
        # sub-dir should NOT appear — merge collapses all paths
        assert "subdir" not in result.target_folder

    def test_glob_match(self, mapper):
        doc = _make_doc("shared/templates/contract.pdf")
        result = mapper.transform(doc)
        assert result.action_applied == "rename"

    def test_passthrough_preserves_path(self, mapper):
        doc = _make_doc("archive/2023/old.pdf")
        result = mapper.transform(doc)
        assert result.action_applied == "passthrough"
        assert "archive" in result.target_folder.lower() or "Archive" in result.target_folder

    def test_no_rule_match_passthrough(self, mapper):
        doc = _make_doc("completely/unknown/path/file.html")
        result = mapper.transform(doc)
        assert result.action_applied == "passthrough"
        assert result.rule_matched is None

    def test_filename_preserved(self, mapper):
        doc = _make_doc("dept/hr/2024/employee_list.csv")
        result = mapper.transform(doc)
        assert result.target_file_name == "employee_list.csv"

    def test_doc_mutated_in_place(self, mapper):
        doc = _make_doc("dept/finance/report.pdf")
        mapper.transform(doc)
        assert doc.target_path != ""
        assert doc.target_folder != ""
        assert doc.target_file_name == "report.pdf"


# ---------------------------------------------------------------------------
# PathMapper — transform_all
# ---------------------------------------------------------------------------
class TestTransformAll:
    def test_split_included_excluded(self, mapper):
        docs = [
            _make_doc("dept/finance/f1.pdf"),
            _make_doc("dept/temp/t1.csv"),       # excluded
            _make_doc("dept/hr/h1.html"),
        ]
        included, excluded, results = mapper.transform_all(docs)
        assert len(included) == 2
        assert len(excluded) == 1
        assert excluded[0].blob_name == "dept/temp/t1.csv"

    def test_excluded_doc_status_set(self, mapper):
        docs = [_make_doc("dept/temp/x.pdf")]
        _, excluded, _ = mapper.transform_all(docs)
        assert excluded[0].migration_status == "skipped"

    def test_results_count_matches_input(self, mapper):
        docs = [_make_doc(f"dept/finance/file{i}.pdf") for i in range(5)]
        _, _, results = mapper.transform_all(docs)
        assert len(results) == 5

    def test_summarise_transforms(self, mapper):
        docs = [
            _make_doc("dept/finance/a.pdf"),
            _make_doc("dept/temp/b.csv"),
            _make_doc("dept/hr/c.html"),
        ]
        _, _, results = mapper.transform_all(docs)
        summary = mapper.summarise_transforms(results)
        assert "total" in summary
        assert summary["total"] == 3
        assert summary["excluded"] == 1
        assert "by_action" in summary


# ---------------------------------------------------------------------------
# PathMapper — empty / missing mapping file
# ---------------------------------------------------------------------------
class TestPathMapperNoFile:
    def test_missing_file_defaults_to_passthrough(self, tmp_path):
        mapper = PathMapper(str(tmp_path / "nonexistent.csv"))
        doc = _make_doc("dept/finance/report.pdf")
        result = mapper.transform(doc)
        assert result.action_applied == "passthrough"
        assert result.excluded is False


# ---------------------------------------------------------------------------
# PathMapper — duplicate filenames in same target folder
# ---------------------------------------------------------------------------
class TestEdgeCases:
    def test_root_level_blob(self, mapper):
        """A blob at the container root (no folder)."""
        doc = BlobDocument(
            blob_name="readme.pdf", container="docs",
            account_name="acct", file_name="readme.pdf",
            extension=".pdf", size_bytes=100,
            content_type=None, created_on=None, last_modified=None,
            source_folder="",
        )
        result = mapper.transform(doc)
        assert result.target_file_name == "readme.pdf"
        assert result.excluded is False

    def test_deeply_nested_path(self, mapper):
        doc = _make_doc("dept/finance/2024/q1/jan/week1/daily.pdf")
        result = mapper.transform(doc)
        assert "Finance/Corporate" in result.target_folder
        # Full sub-path should be preserved under the renamed prefix
        assert "2024/q1/jan/week1" in result.target_folder

    def test_special_chars_in_filename(self, mapper):
        doc = _make_doc("dept/hr/Contract & Agreement #12.pdf")
        result = mapper.transform(doc)
        assert "#" not in result.target_file_name
        assert "&" not in result.target_file_name
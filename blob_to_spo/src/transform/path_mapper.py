"""
path_mapper.py
--------------
Applies the user-supplied folder-mapping CSV to every BlobDocument and
produces the final SharePoint-relative target path.

Mapping CSV columns (see mappings/folder_mapping.csv for the template):
    source_prefix   – Blob virtual-folder prefix to match  (e.g. "dept/finance")
    target_prefix   – Replacement prefix in SharePoint     (e.g. "Finance/Annual")
    action          – One of: rename | merge | exclude | passthrough
    merge_target    – (merge only) The single target folder all matched paths collapse into
    notes           – Free-text documentation column

Matching rules (evaluated in CSV row order – first match wins):
    1. exact   – source_prefix equals the blob's folder exactly
    2. prefix  – blob's folder starts with source_prefix + "/"
    3. glob    – source_prefix contains a "*" wildcard (fnmatch)

Actions:
    passthrough  – Keep path structure, only replace the matched prefix segment
    rename       – Replace matched prefix with target_prefix
    merge        – Flatten all sub-paths into merge_target folder
    exclude      – Drop the document from the migration set entirely
"""

import csv
import fnmatch
import re
from dataclasses import dataclass, field
from pathlib import PurePosixPath
from typing import Optional

from config.logging_config import get_logger
from src.connector.blob_connector import BlobDocument

logger = get_logger(__name__)

# SharePoint path character restrictions
_INVALID_CHARS = re.compile(r'[~#%&*\{\}\\:<>?/|"]')
_MULTI_SLASH   = re.compile(r"/+")


# ---------------------------------------------------------------------------
# Mapping rule data model
# ---------------------------------------------------------------------------
@dataclass
class MappingRule:
    source_prefix: str
    target_prefix: str
    action: str                 # rename | merge | exclude | passthrough
    merge_target: str = ""
    notes: str = ""

    def __post_init__(self):
        self.action = self.action.strip().lower()
        valid_actions = {"rename", "merge", "exclude", "passthrough"}
        if self.action not in valid_actions:
            raise ValueError(
                f"Invalid action '{self.action}' for rule '{self.source_prefix}'. "
                f"Must be one of {valid_actions}."
            )
        # Normalise slashes
        self.source_prefix = self.source_prefix.strip("/")
        self.target_prefix = self.target_prefix.strip("/")
        self.merge_target  = self.merge_target.strip("/")


# ---------------------------------------------------------------------------
# Transform result
# ---------------------------------------------------------------------------
@dataclass
class TransformResult:
    blob_name: str
    source_folder: str
    target_folder: str
    target_file_name: str
    target_path: str            # Full relative path: target_folder/target_file_name
    action_applied: str
    rule_matched: Optional[str]  # source_prefix of the matched rule, or None
    excluded: bool = False


# ---------------------------------------------------------------------------
# Path sanitisation helpers
# ---------------------------------------------------------------------------
def sanitise_segment(segment: str) -> str:
    """
    Remove or replace characters not allowed in SharePoint path segments.
    SharePoint forbids: ~ # % & * { } \\ : < > ? / | "
    Also trims leading/trailing spaces and dots.
    """
    clean = _INVALID_CHARS.sub("_", segment)
    clean = clean.strip(" .")
    return clean or "_"


def sanitise_path(path: str) -> str:
    """Sanitise every segment of a forward-slash-delimited path."""
    segments = [sanitise_segment(s) for s in path.split("/") if s]
    joined = "/".join(segments)
    return _MULTI_SLASH.sub("/", joined).strip("/")


def truncate_path(path: str, max_len: int = 260) -> str:
    """
    SharePoint has a 400-character URL limit; document library paths are
    typically kept under 260 chars.  Truncate file stem if necessary.
    """
    if len(path) <= max_len:
        return path
    posix = PurePosixPath(path)
    stem   = posix.stem
    suffix = posix.suffix
    parent = str(posix.parent)
    overhead = len(parent) + 1 + len(suffix)   # "parent/stem.ext"
    max_stem = max_len - overhead
    if max_stem < 8:
        logger.warning("Path too long and cannot be safely truncated: %s", path)
        return path
    truncated_stem = stem[:max_stem]
    return f"{parent}/{truncated_stem}{suffix}"


# ---------------------------------------------------------------------------
# Mapper class
# ---------------------------------------------------------------------------
class PathMapper:
    """
    Loads a mapping CSV and transforms BlobDocument source paths into
    SharePoint target paths.
    """

    def __init__(self, mapping_file: str, target_library: str = "Documents"):
        self._mapping_file = mapping_file
        self._target_library = target_library.strip("/")
        self._rules: list[MappingRule] = []
        self._load_rules()

    # ── Rule loading ───────────────────────────────────────────────────────
    def _load_rules(self) -> None:
        try:
            with open(self._mapping_file, newline="", encoding="utf-8-sig") as fh:
                reader = csv.DictReader(fh)
                for row_num, row in enumerate(reader, start=2):
                    try:
                        rule = MappingRule(
                            source_prefix=row.get("source_prefix", "").strip(),
                            target_prefix=row.get("target_prefix", "").strip(),
                            action=row.get("action", "passthrough").strip(),
                            merge_target=row.get("merge_target", "").strip(),
                            notes=row.get("notes", "").strip(),
                        )
                        if rule.source_prefix:   # skip blank rows
                            self._rules.append(rule)
                    except ValueError as exc:
                        logger.warning("Row %d skipped – %s", row_num, exc)

            logger.info(
                "Loaded %d mapping rules from '%s'.",
                len(self._rules),
                self._mapping_file,
            )
        except FileNotFoundError:
            logger.warning(
                "Mapping file '%s' not found – using passthrough for all paths.",
                self._mapping_file,
            )
            self._rules = []

    def reload_rules(self) -> None:
        """Hot-reload the mapping file without recreating the mapper."""
        self._rules = []
        self._load_rules()

    # ── Rule matching ──────────────────────────────────────────────────────
    def _match_rule(self, source_folder: str) -> Optional[MappingRule]:
        """
        Walk rules in order; return the first matching MappingRule or None.
        Match strategies:
          1. Exact match
          2. Prefix match (folder starts with rule.source_prefix + "/")
          3. Glob match   (rule.source_prefix contains "*")
        """
        normalised = source_folder.strip("/")

        for rule in self._rules:
            sp = rule.source_prefix

            # Glob
            if "*" in sp:
                if fnmatch.fnmatch(normalised, sp):
                    return rule
                continue

            # Exact
            if normalised == sp:
                return rule

            # Prefix
            if normalised.startswith(sp + "/") or normalised.startswith(sp):
                return rule

        return None

    # ── Core transform ─────────────────────────────────────────────────────
    def transform(self, doc: BlobDocument) -> TransformResult:
        """
        Compute the SharePoint target path for a single BlobDocument.
        Mutates doc.target_path, doc.target_folder, doc.target_file_name.
        Returns a TransformResult with audit information.
        """
        source_folder = doc.source_folder.strip("/")
        file_name     = doc.file_name
        rule = self._match_rule(source_folder)

        if rule is None:
            # Passthrough – preserve source path unchanged
            target_folder    = source_folder
            target_file_name = file_name
            action_applied   = "passthrough"
            rule_matched     = None
            excluded         = False

        elif rule.action == "exclude":
            target_folder    = source_folder
            target_file_name = file_name
            action_applied   = "exclude"
            rule_matched     = rule.source_prefix
            excluded         = True

        elif rule.action == "merge":
            # All sub-paths under source_prefix collapse into merge_target
            merge_dest       = rule.merge_target or rule.target_prefix
            target_folder    = merge_dest
            target_file_name = file_name
            action_applied   = "merge"
            rule_matched     = rule.source_prefix

        elif rule.action in ("rename", "passthrough"):
            # Replace the matched prefix with target_prefix; keep remainder
            sp = rule.source_prefix
            if source_folder == sp:
                remainder = ""
            elif source_folder.startswith(sp + "/"):
                remainder = source_folder[len(sp) + 1:]
            else:
                remainder = source_folder

            if remainder:
                target_folder = f"{rule.target_prefix}/{remainder}"
            else:
                target_folder = rule.target_prefix or source_folder

            target_file_name = file_name
            action_applied   = rule.action
            rule_matched     = rule.source_prefix
            excluded         = False

        else:
            # Fallback
            target_folder    = source_folder
            target_file_name = file_name
            action_applied   = "passthrough"
            rule_matched     = None
            excluded         = False

        # Sanitise
        target_folder    = sanitise_path(target_folder)
        target_file_name = sanitise_segment(target_file_name)

        # Build full relative path within the document library
        if target_folder:
            target_path = f"{target_folder}/{target_file_name}"
        else:
            target_path = target_file_name

        # Enforce path length limit
        target_path = truncate_path(target_path)

        # Update the document object in-place
        if not excluded:
            doc.target_folder    = target_folder
            doc.target_file_name = target_file_name
            doc.target_path      = target_path

        return TransformResult(
            blob_name        = doc.blob_name,
            source_folder    = source_folder,
            target_folder    = target_folder,
            target_file_name = target_file_name,
            target_path      = target_path,
            action_applied   = action_applied,
            rule_matched     = rule_matched,
            excluded         = excluded,
        )

    def transform_all(
        self, documents: list[BlobDocument]
    ) -> tuple[list[BlobDocument], list[BlobDocument], list[TransformResult]]:
        """
        Apply transform() to every document.

        Returns:
            included   – documents to migrate
            excluded   – documents dropped by 'exclude' rules
            results    – full audit trail (TransformResult per doc)
        """
        included: list[BlobDocument] = []
        excluded: list[BlobDocument] = []
        results:  list[TransformResult] = []

        for doc in documents:
            result = self.transform(doc)
            results.append(result)

            if result.excluded:
                doc.migration_status = "skipped"
                excluded.append(doc)
                logger.debug("Excluded by mapping rule: %s", doc.blob_name)
            else:
                included.append(doc)

        logger.info(
            "Transform complete: %d included, %d excluded.",
            len(included),
            len(excluded),
        )
        return included, excluded, results

    # ── Summary helper ─────────────────────────────────────────────────────
    def summarise_transforms(self, results: list[TransformResult]) -> dict:
        """Return a summary dict suitable for logging or report generation."""
        from collections import Counter
        action_counts = Counter(r.action_applied for r in results)
        rule_hits = Counter(
            r.rule_matched for r in results if r.rule_matched is not None
        )
        return {
            "total": len(results),
            "by_action": dict(action_counts),
            "rule_hits": dict(rule_hits),
            "excluded": sum(1 for r in results if r.excluded),
        }
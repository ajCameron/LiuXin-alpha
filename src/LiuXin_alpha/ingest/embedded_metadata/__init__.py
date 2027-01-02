"""
Plan, then write, the catalogue records embedded file metadata describes.

Ingest's "reading embedded metadata" step has two halves. The dry run reads the
files a Store sync registered through their Store, normalises their metadata,
matches it against the catalogue with Catalog's read-only matchers, groups it
into books and writes a reviewable plan. The apply step writes that plan, one
book per transaction, re-checking every decision first. A stream runs the two
in small batches of whole folders, writing each batch's books as soon as it is
planned. See ``dev-docs/ingest/embedded-metadata.md``.
"""

from __future__ import annotations

from LiuXin_alpha.ingest.embedded_metadata.applying import (
    AppliedBook,
    ApplyReport,
    PlanError,
    apply_plan,
    apply_result,
    default_report_path,
    load_plan,
    write_report,
)
from LiuXin_alpha.ingest.embedded_metadata.covers import (
    CoverWriter,
    WaitingCovers,
    cover_choice,
    cover_folder,
)
from LiuXin_alpha.ingest.embedded_metadata.models import (
    FileFacts,
    FileFailure,
    IngestFile,
    MetadataIngestPlan,
    PlannedBook,
    Resolution,
    WorkCheck,
)
from LiuXin_alpha.ingest.embedded_metadata.plan_source import PlanSource
from LiuXin_alpha.ingest.embedded_metadata.planning import plan_books
from LiuXin_alpha.ingest.embedded_metadata.reading import (
    DEFAULT_MAX_BYTES,
    normalise,
    read_file,
    select_files,
)
from LiuXin_alpha.ingest.embedded_metadata.run_log import RunLog, log_path_for
from LiuXin_alpha.ingest.embedded_metadata.runner import (
    default_plan_path,
    plan_result,
    plan_store_metadata,
    stream_batch_path,
    write_plan,
)

__all__ = [
    "AppliedBook",
    "ApplyReport",
    "CoverWriter",
    "DEFAULT_MAX_BYTES",
    "FileFacts",
    "FileFailure",
    "IngestFile",
    "MetadataIngestPlan",
    "PlanError",
    "PlanSource",
    "PlannedBook",
    "Resolution",
    "RunLog",
    "WaitingCovers",
    "WorkCheck",
    "apply_plan",
    "apply_result",
    "cover_choice",
    "cover_folder",
    "default_plan_path",
    "default_report_path",
    "load_plan",
    "log_path_for",
    "normalise",
    "plan_books",
    "plan_result",
    "plan_store_metadata",
    "read_file",
    "select_files",
    "stream_batch_path",
    "write_plan",
    "write_report",
]

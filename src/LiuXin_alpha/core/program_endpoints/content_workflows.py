"""
Declare Core ingestion, metadata-file/online-source, and conversion workflow endpoints.

Registration describes supported request fields and binds handlers; it does not
probe plugins, open content files, access online services, or submit jobs. Payload
metadata is descriptive, with actual validation and execution left to each handler.
"""

from __future__ import annotations

from LiuXin_alpha.core.program_endpoints.common import (
    ProgramEndpointRegistrar,
    field,
)
from LiuXin_alpha.core.program_endpoints.handlers import ContentWorkflowsHandlers


def install_queries(
    api: ContentWorkflowsHandlers, runtime: ProgramEndpointRegistrar
) -> None:
    """
    Install queries for ingest state, formats, metadata inspection, online sources and conversion options.

    Metadata inspection advertises path/base64/type alternatives without enforcing
    their exclusivity here. Conversion options advertise an input/output path pair;
    plugin loading and file inspection happen on dispatch, not on registration.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_queries(Mock(), registrar)
        >>> registrar.register_query_handler.call_count
        8


    :param api: Handler provider for content capability discovery and synchronous metadata/option inspection.
    :param runtime: Registrar accepting query bindings and their advertised payload fields and tags.
    :return: None after installation, with a late registration error propagated rather than rolling back earlier bindings.
    """

    query = runtime.register_query_handler

    query(
        "ingest.web.files",
        api.ingest_web_files,
        summary="List recorded remote files and last capture evidence.",
        payload_fields=(field("root_url", required=True, field_type="string"),),
        tags=("ingest", "remote", "read"),
        remote_capabilities=("admin",),
    )
    query(
        "ingest.web.status",
        api.ingest_web_status,
        summary="Inspect a saved web ingest run.",
        payload_fields=(field("run_id", required=True, field_type="string"),),
        tags=("ingest", "remote", "read"),
        remote_capabilities=("admin",),
    )

    query(
        "ingest.formats",
        api.ingest_formats,
        summary="List recognised ebook and metadata ingest extensions.",
        tags=("ingest", "capabilities"),
        remote_capabilities=("admin",),
    )

    query(
        "metadata.file.formats",
        api.metadata_file_formats,
        summary="List metadata file reader and writer support.",
        tags=("metadata", "files", "capabilities"),
        remote_capabilities=("admin",),
    )

    query(
        "metadata.file.inspect",
        api.metadata_file_inspect,
        summary="Extract metadata from a local path or base64 file payload.",
        payload_fields=(
            field("path", field_type="string"),
            field("base64", field_type="string"),
            field("file_type", field_type="string"),
        ),
        tags=("metadata", "files", "read"),
        remote_capabilities=("execute",),
    )

    query(
        "metadata.online.sources",
        api.metadata_online_sources,
        summary="List configured online metadata and cover sources.",
        tags=("metadata", "online", "capabilities"),
        remote_capabilities=("admin",),
    )

    query(
        "conversion.formats",
        api.conversion_formats,
        summary="List available conversion input and output formats.",
        tags=("conversion", "capabilities"),
        remote_capabilities=("admin",),
    )

    query(
        "conversion.options",
        api.conversion_options,
        summary="Describe conversion options for an input/output pair.",
        payload_fields=(
            field("input_path", required=True, field_type="string"),
            field("output_path", required=True, field_type="string"),
        ),
        tags=("conversion", "capabilities"),
        remote_capabilities=("execute",),
    )


def install_commands(
    api: ContentWorkflowsHandlers, runtime: ProgramEndpointRegistrar
) -> None:
    """
    Bind metadata-file writing and six job-start routes for online metadata, cover lookup, ingestion, and conversion.

    The file-write route is distinct from managed-job submission. Job controls
    accepted by shared submission helpers are not exhaustively listed in these
    endpoint fields; the declarations neither constrain payload keys nor promise
    completion of a requested job. Installation executes no content operations.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_commands(Mock(), registrar)
        >>> registrar.register_command_handler.call_count
        7


    :param api: Provider of file-write and asynchronous content-workflow submission handlers.
    :param runtime: Registrar receiving seven command bindings, explicit summaries, payload metadata, and tags.
    :return: None after sequential registration; failures propagate without provider-level cleanup of prior registrations.
    """

    command = runtime.register_command_handler

    command(
        "metadata.file.write",
        api.metadata_file_write,
        summary="Write metadata into a local path or base64 file payload.",
        payload_fields=(
            field("path", field_type="string"),
            field("base64", field_type="string"),
            field("file_type", field_type="string"),
            field("item_id", field_type="integer"),
            field("metadata", field_type="object"),
        ),
        tags=("metadata", "files", "write"),
        remote_capabilities=("execute",),
    )

    command(
        "metadata.identify.start",
        api.metadata_identify_start,
        summary="Submit online metadata identification as a managed job.",
        payload_fields=(
            field("title", field_type="string|null"),
            field("authors", field_type="array|null"),
            field("identifiers", field_type="object|null"),
            field("timeout_s", field_type="number"),
            field("allowed_plugins", field_type="array|null"),
        ),
        tags=("metadata", "online", "jobs", "write"),
        remote_capabilities=("execute",),
        requirements=(
            "Results depend on configured online metadata plugins and network access.",
        ),
    )

    command(
        "metadata.covers.start",
        api.metadata_covers_start,
        summary="Submit online cover discovery as a managed job.",
        payload_fields=(
            field("title", field_type="string|null"),
            field("authors", field_type="array|null"),
            field("identifiers", field_type="object|null"),
            field("timeout_s", field_type="number"),
        ),
        tags=("metadata", "online", "jobs", "write"),
        remote_capabilities=("execute",),
        requirements=(
            "Results depend on configured cover plugins and network access.",
        ),
    )

    command(
        "ingest.disk.start",
        api.ingest_disk_start,
        summary="Submit local-disk ingestion as a managed job.",
        payload_fields=(
            field("disk_path", required=True, field_type="string"),
            field("folder_options", field_type="object|null"),
            field("store_name", field_type="string|null"),
            field("ebook_extensions", field_type="array|null"),
            field("source_label", field_type="string"),
            field("compute_hash", field_type="boolean"),
            field("follow_symlinks", field_type="boolean"),
            field("attach_store_links", field_type="boolean"),
            field("refresh_storage_manager", field_type="boolean"),
        ),
        tags=("ingest", "jobs", "write"),
        remote_capabilities=("execute",),
        requirements=("Requires a path-backed database and readable local source.",),
    )

    command(
        "ingest.folder.refresh",
        api.ingest_folder_refresh,
        summary="Refresh the live library after a folder worker finishes.",
        payload_fields=(field("store_uuid", field_type="string|null"),),
        tags=("ingest", "write"),
        remote_capabilities=("write",),
    )

    command(
        "ingest.metadata.apply",
        api.ingest_metadata_apply,
        summary="Write a reviewed metadata plan into the catalogue, one book per transaction.",
        payload_fields=(
            field("plan_path", required=True, field_type="string"),
            field("store_id", field_type="integer|null"),
            field("limit", field_type="integer|null"),
            field("report_path", field_type="string|null"),
            field("books_in_result", field_type="boolean"),
            field("book_offset", field_type="integer|null"),
            field("book_count", field_type="integer|null"),
            field("expected_plan_digest", field_type="string|null"),
        ),
        tags=("ingest", "metadata", "write"),
        remote_capabilities=("write",),
        requirements=("Requires a dry-run plan file readable by the Core process.",),
    )

    command(
        "ingest.metadata.plan",
        api.ingest_metadata_plan_start,
        summary="Plan, without writing, the books a Store's unattached files would add.",
        payload_fields=(
            field("store_id", required=True, field_type="integer"),
            field("extensions", field_type="array|null"),
            field("limit", field_type="integer|null"),
            field("max_file_mb", field_type="integer|null"),
            field("report_path", field_type="string|null"),
            field("progress_output", field_type="boolean"),
            field("after_folder", field_type="string|null"),
            field("first_index", field_type="integer|null"),
            field("stream", field_type="string|null"),
            field("batch", field_type="integer|null"),
        ),
        tags=("ingest", "metadata", "jobs"),
        remote_capabilities=("execute",),
        requirements=(
            "Requires a path-backed database; remote Stores download each file through their rate limits.",
        ),
    )

    command(
        "ingest.remote-html.start",
        api.ingest_remote_html_start,
        summary="Submit remote HTML source registration as a managed job.",
        payload_fields=(
            field("kind", required=True, field_type="string"),
            field("options", required=True, field_type="object"),
        ),
        tags=("ingest", "remote", "jobs", "write"),
        remote_capabilities=("execute",),
        requirements=("Requires a path-backed database and network access.",),
    )

    command(
        "ingest.web.start",
        api.ingest_web_start,
        summary="Register remote files or download selected content into managed storage.",
        payload_fields=(
            field("options", field_type="object"),
            field("resume", field_type="string"),
        ),
        tags=("ingest", "remote", "jobs", "write"),
        remote_capabilities=("execute",),
        requirements=(
            "Requires a path-backed database; downloads also need a writable managed Store and sufficient space.",
        ),
    )

    command(
        "conversion.start",
        api.conversion_start,
        summary="Submit an ebook conversion as a managed job.",
        payload_fields=(
            field("input_path", required=True, field_type="string"),
            field("output_path", required=True, field_type="string"),
            field("options", field_type="object"),
        ),
        tags=("conversion", "jobs", "write"),
        remote_capabilities=("execute",),
        requirements=(
            "Requires the input/output format plugins and any external tools they use.",
        ),
    )

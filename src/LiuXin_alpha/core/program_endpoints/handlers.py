"""
Specify the named handler signatures consumed by each Core program endpoint provider.

Family protocols distinguish query and command envelopes while the aggregate
protocol checks the complete CoreProgramAPI surface statically at installation.
These protocols are not runtime-checkable validators, executable handlers, or a
promise that arbitrary implementations obey the documented service semantics.
Method descriptions point to the maintained service owner for validation, side
effects, and error details; field metadata is declared separately by providers.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Protocol

from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.queries import CoreQuery

if TYPE_CHECKING:
    from LiuXin_alpha.core.runtime import CoreRuntime


class BackupMaintenanceHandlers(Protocol):
    """
    Require the backup/checkpoint, SquashFS submission, and maintenance methods consumed by their endpoint provider.

    Planning and workflow reads are queries; saving, job submission, cleaning,
    and merging retain distinct command envelopes.

    Example:
        >>> from LiuXin_alpha.core.program_endpoints import backup_maintenance
        >>> backup_maintenance.install_queries(implementation, runtime)  # doctest: +SKIP
    """

    def backup_plan(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Ask the Store backup planner to group source files into destination-bound artifact plans.

        See :func:`LiuXin_alpha.core.program_services.backup.backup_plan`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.backup_plan(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime supplying live Store resolution and the storage manager used by the planner.
        :param query: Query with source_store, destination_store, target_pack_size_bytes, and optional workflow_name_prefix, output_key_prefix, max_files_per_pack, and allowed_extensions.
        :return: Projected packs and their count; the planner result must be sized as well as iterable.
        """
        ...

    def backup_squashfs_publish_files_start(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Submit selected file IDs for SquashFS publication after validating a nonempty ID sequence and archive text.

        See :func:`LiuXin_alpha.core.program_services.backup.backup_squashfs_publish_files_start`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.backup_squashfs_publish_files_start(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing database path/type and job submission.
        :param command: Command with file_ids, archive, optional store_name/compression, build switches, and shared job fields.
        :return: run_publish_squashfs_files_job submission receipt, not published-Store verification.
        :raises CoreDispatchError: For an absent/empty/non-sequence file list, invalid archive, or unavailable database path.
        """
        ...

    def backup_squashfs_publish_store_start(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Submit publication of an open SquashFS Store with caller-selected archive and build policy.

        See :func:`LiuXin_alpha.core.program_services.backup.backup_squashfs_publish_store_start`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.backup_squashfs_publish_store_start(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying path-backed database identity and job submission.
        :param command: Command with store_id, optional output_archive/compression, publication switches, and shared job fields.
        :return: run_publish_open_squashfs_store_job submission receipt with publish SquashFS store as fallback label.
        """
        ...

    def backup_squashfs_start(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Submit a SquashFS backup workflow mapping with verification and staging options.

        See :func:`LiuXin_alpha.core.program_services.backup.backup_squashfs_start`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.backup_squashfs_start(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing a path-backed database identity and job submission.
        :param command: Command with workflow_spec, optional verify_after_build, cleanup_staging_after_success, staging_root, and shared job fields.
        :return: run_squashfs_backup_job submission receipt, not an archive/build outcome.
        """
        ...

    def backup_workflow_get(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Load one durable backup checkpoint and expose its declaration alongside the full projected state.

        See :func:`LiuXin_alpha.core.program_services.backup.backup_workflow_get`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.backup_workflow_get(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing the checkpoint repository's database.
        :param query: Query with required integer workflow_id, excluding bool.
        :return: workflow_id, projected declaration under spec, and projected checkpoint under state.
        """
        ...

    def backup_workflow_save(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Parse a workflow declaration and persist it as DRAFT, creating or targeting a supplied workflow ID.

        See :func:`LiuXin_alpha.core.program_services.backup.backup_workflow_save`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.backup_workflow_save(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime whose database stores workflow declarations.
        :param command: Command with Mapping workflow_spec and optional positive workflow_id.
        :return: Integer saved workflow_id, input-derived created flag, and projected declaration.
        """
        ...

    def backup_workflow_start(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Validate that a durable workflow declaration loads, then submit a worker to execute it by ID.

        See :func:`LiuXin_alpha.core.program_services.backup.backup_workflow_start`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.backup_workflow_start(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing the declaration repository, database path/type, and job manager.
        :param command: Command with workflow_id and optional shared job timeout/backend/output/label fields.
        :return: run_persisted_backup_job submission receipt with backup workflow <id> as fallback label.
        """
        ...

    def backup_workflows_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Enumerate durable workflows by ID and load checkpoints only for the selected page.

        See :func:`LiuXin_alpha.core.program_services.backup.backup_workflows_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.backup_workflows_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose database contains backup_workflows and checkpoint state.
        :param query: Query carrying optional limit/offset page bounds.
        :return: Ordered checkpoint-summary records, full workflow total, and requested bounds.
        """
        ...

    def maintenance_duplicates_find(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Inspect duplicate candidates through Catalog's scoped, bounded reader.

        See :func:`LiuXin_alpha.core.program_services.maintenance.maintenance_duplicates_find`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.maintenance_duplicates_find(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose database is inspected by find_duplicates.
        :param query: Required table/column and optional comparison, max_rows and where.
        :return: Comparison policy, scanned count and scoped duplicate candidate groups.
        """
        ...

    def maintenance_merge(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Merge two distinct row IDs through the maintenance service and reconcile after delegation.

        See :func:`LiuXin_alpha.core.program_services.maintenance.maintenance_merge`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.maintenance_merge(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing maintenance.merge and post-write reconciliation.
        :param command: Command with table, retained_id, and a distinct merged_id.
        :return: Reconciled table/ID receipt with merged=True; reconciliation may fail after the merge.
        :raises CoreDispatchError: If request validation fails, IDs are equal, or merge is unavailable.
        """
        ...

    def maintenance_run(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Run one maintenance-service pass with a positive event budget and project its plugin results.

        See :func:`LiuXin_alpha.core.program_services.maintenance.maintenance_run`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.maintenance_run(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime whose maintenance service provides run_once.
        :param command: Command with optional positive integer max_events, excluding bool.
        :return: Requested event budget and plain-projected run_once result under plugins.
        """
        ...

    def maintenance_status(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Describe the maintenance service's optional plugins, database dirty count, and queue sizes.

        See :func:`LiuXin_alpha.core.program_services.maintenance.maintenance_status`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.maintenance_status(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime supplying the maintenance service and database dirty-count capability.
        :param query: Ignored query envelope; status accepts no payload options here.
        :return: Service type, plugin name/type records, dirty_count, and optional queue sizes.
        """
        ...


class CatalogSearchHandlers(Protocol):
    """
    Require field discovery, WEMI/Agent/identifier traversal and mutation, and global-search handlers.

    Catalog inspection and search are queries. Identifier replacement, Agent
    linking, renaming and sort repair use explicit command methods.

    Example:
        >>> from LiuXin_alpha.core.program_endpoints import catalog_search
        >>> catalog_search.install_queries(implementation, runtime)  # doctest: +SKIP
    """

    def catalog_inherited_tags(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Inspect bounded WEMI tag contributions without installation or repair.

        See :func:`LiuXin_alpha.core.program_services.catalog.catalog_inherited_tags`
        for the maintained implementation’s validation and failure boundaries.

        :param runtime: Runtime supplying Catalog's read-only inherited-tag owner.
        :param query: Query with level, entity_id and optional max_rows (default 10000).
        :return: Distinct tags with all attributed source identities and WEMI paths.
        :raises CoreDispatchError: For invalid fields or an incomplete bounded scan.
        """
        ...

    def catalog_repair_merge(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Preview/apply the Catalog merge owner with explicit conflict decisions.

        See :func:`LiuXin_alpha.core.program_services.catalog.catalog_repair_merge`
        for the maintained implementation’s validation and failure boundaries.

        :param runtime: Runtime supplying Catalog repairs and cache reconciliation.
        :param command: Merge request with repository, source_id, target_id, optional
            scalar/relationship resolutions, max_rows, dry_run and expected_state.
        :return: The complete preview, or the committed repair receipt after cache
            reconciliation. Domain validation and post-commit cache errors propagate.
        """
        ...

    def catalog_repair_cleanup(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Preview/apply explicitly selected disposal and preservation decisions.

        See :func:`LiuXin_alpha.core.program_services.catalog.catalog_repair_cleanup`
        for the maintained implementation’s validation and failure boundaries.

        :param runtime: Runtime supplying Catalog repairs and cache reconciliation.
        :param command: Request with repository, candidates and optional max_rows,
            dry_run and expected_state. Each candidate supplies a decision and reason.
        :return: The complete preview, or the committed disposal receipt after cache
            reconciliation. Domain validation and post-commit cache errors propagate.
        """
        ...

    def catalog_repair_receipt(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Read a durable Catalog repair receipt without installing audit storage.

        See :func:`LiuXin_alpha.core.program_services.catalog.catalog_repair_receipt`
        for the maintained implementation’s validation and failure boundaries.

        :param runtime: Runtime supplying the Catalog database and read-only snapshot.
        :param query: Query with the nonempty receipt_id returned by an applied repair.
        :return: The requested identity and its stored receipt, or None when absent.
        """
        ...

    def catalog_agent_rename(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Preview or apply Catalog's atomic Agent rename and sort policy.

        See :func:`LiuXin_alpha.core.program_services.catalog.catalog_agent_rename`
        for the maintained implementation’s validation and failure boundaries.

        :param runtime: Runtime supplying Catalog Agent mutations and cache reconciliation.
        :param command: Request with agent_id, name and optional sort_mode, sort_name,
            person_sort_method and dry_run (default True).
        :return: The validated rename preview or applied result, reconciled only if updated.
        """
        ...

    def catalog_agent_sort_repair(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Preview or atomically repair an explicit bounded set of Agent sorts.

        See :func:`LiuXin_alpha.core.program_services.catalog.catalog_agent_sort_repair`
        for the maintained implementation’s validation and failure boundaries.

        :param runtime: Runtime supplying Catalog Agent mutations and cache reconciliation.
        :param command: Request with agent_ids and optional sort_mode, person_sort_method
            and dry_run (default True). Catalog owns ID and batch-bound validation.
        :return: The sort preview or applied result, reconciled only when rows were updated.
        """
        ...

    def catalog_agent_link(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Link an Agent to a WEMI entity using normalized role and optional priority, then reconcile.

        See :func:`LiuXin_alpha.core.program_services.catalog.catalog_agent_link`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_agent_link(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying Agents.link_to_wemi and service reconciliation.
        :param command: Command with agent_id, level, entity_id, and optional role/priority.
        :return: Reconciled Agent/entity IDs, normalized level, projected link result, and linked=True.
        """
        ...

    def catalog_agents_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        List WEMI-linked Agents and optionally retain only projected links matching a normalized role.

        See :func:`LiuXin_alpha.core.program_services.catalog.catalog_agents_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_agents_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing the Agents repository's list_for_wemi capability.
        :param query: Query with level, entity_id, and optional role name/code.
        :return: Normalized level/ID, original role text or None, filtered projected Agents, and count.
        """
        ...

    def catalog_fields_get(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Look up one required field key, distinguishing None from falsey-but-present metadata.

        See :func:`LiuXin_alpha.core.program_services.catalog.catalog_fields_get`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_fields_get(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime supplying field_metadata.get.
        :param query: Query containing a required stripped key.
        :return: Key, exists based solely on non-None metadata, and its plain projection.
        """
        ...

    def catalog_fields_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Enumerate one field-metadata family and project each key's metadata in provider order.

        See :func:`LiuXin_alpha.core.program_services.catalog.catalog_fields_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_fields_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime exposing the shared field_metadata service.
        :param query: Query with kind (all, sortable, displayable, standard, custom, searchable) and optional include_composites=True.
        :return: Normalized kind, ordered key/projected-metadata records, and their count.
        :raises CoreDispatchError: If the normalized kind is not supported.
        """
        ...

    def catalog_hierarchy_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Retrieve parent or child WEMI adjacency and project the returned entities without paging.

        See :func:`LiuXin_alpha.core.program_services.catalog.catalog_hierarchy_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_hierarchy_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose Catalog supplies hierarchy.parents and hierarchy.children.
        :param query: Query with level, entity_id, and optional children/parents direction.
        :return: Adjacency labels, related result_level, and projected entities in retriever order.
        :raises CoreDispatchError: For invalid request fields/direction or a ValueError during adjacency retrieval.
        """
        ...

    def catalog_identifiers_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        List identifiers for an Agent or WEMI entity through the corresponding repository capability.

        See :func:`LiuXin_alpha.core.program_services.catalog.catalog_identifiers_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_identifiers_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime exposing Catalog identifier repository capabilities.
        :param query: Query containing level and required integer entity_id.
        :return: Normalized requested level/ID, projected identifier list, and list count.
        """
        ...

    def catalog_identifiers_primary_values(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Retrieve repository-selected primary identifier values for one WEMI entity.

        See :func:`LiuXin_alpha.core.program_services.catalog.catalog_identifiers_primary_values`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_identifiers_primary_values(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose identifier repository implements primary_values_for_wemi.
        :param query: Query containing required level text and integer entity_id.
        :return: Lowercased level/ID, identifier dictionary, and length of the original result.
        """
        ...

    def catalog_identifiers_replace(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Replace WEMI identifiers using the repository's own input policy, then project and reconcile.

        See :func:`LiuXin_alpha.core.program_services.catalog.catalog_identifiers_replace`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_identifiers_replace(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing replace_for_wemi and read-side reconciliation.
        :param command: Command with level, entity_id, and required identifiers value.
        :return: Reconciled lowercased level/ID, projected repository result, and updated=True.
        :raises CoreDispatchError: If the required payload/capability is unavailable.
        """
        ...

    def search_global(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Find rows which contain a text anywhere, and page through them table by table.

        See :func:`LiuXin_alpha.core.program_services.catalog.search_global`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.search_global(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose selected read_source enumerates tables and rows.
        :param query: Query with required text and optional tables, offset, and limit.
        :return: Text, searched table names, page items, observed total, bounds, and has_more.
        """
        ...


class ContentWorkflowsHandlers(Protocol):
    """
    Require ingestion, conversion, metadata-file, and online-metadata handlers at the content workflow boundary.

    Capability/metadata inspection uses queries. File writes and managed-job
    submission use commands; a returned submission receipt is not job completion.

    Example:
        >>> from LiuXin_alpha.core.program_endpoints import content_workflows
        >>> content_workflows.install_queries(implementation, runtime)  # doctest: +SKIP
    """

    def conversion_formats(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        List conversion input/output formats advertised by the file-format runtime.

        See :func:`LiuXin_alpha.core.program_services.conversion.conversion_formats`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.conversion_formats(runtime, query)  # doctest: +SKIP


        :param runtime: Unused runtime; discovery uses the process-wide file-plugin registry.
        :param query: Unused query envelope; no payload filters are consumed.
        :return: input and output format-name lists; discovery/import failures propagate.
        """
        ...

    def conversion_options(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Construct a path-selected Plumber and describe its input, output, and pipeline option recommendations.

        See :func:`LiuXin_alpha.core.program_services.conversion.conversion_options`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.conversion_options(runtime, query)  # doctest: +SKIP


        :param runtime: Unused runtime; Plumber is constructed with the shared default logger.
        :param query: Query with required stripped input_path and output_path text selecting conversion formats.
        :return: Plumber-reported input/output formats and ordered unique option descriptions.
        """
        ...

    def conversion_start(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Submit a named conversion workflow job with copied options and required input/output paths.

        See :func:`LiuXin_alpha.core.program_services.conversion.conversion_start`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.conversion_start(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime whose job manager accepts the run_conversion_job request.
        :param command: Command with input_path, output_path, optional Mapping options, and shared job submission fields.
        :return: Job ID and submission options, using convert as the fallback label; not a conversion outcome.
        """
        ...

    def ingest_folder_refresh(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Reconcile committed worker writes before the live UI uses them.

        See :func:`LiuXin_alpha.core.program_services.ingest.ingest_folder_refresh`
        for the maintained implementation's validation and failure boundaries.

        :param runtime: Runtime whose caches and storage registry follow the worker.
        :param command: Command with an optional store_uuid to resolve.
        :return: Reconciliation receipt, with store_id when a Store was requested.
        """
        ...

    def ingest_disk_start(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Submit disk ingestion, with optional guided folder choices, using the current database identity.

        See :func:`LiuXin_alpha.core.program_services.ingest.ingest_disk_start`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.ingest_disk_start(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying database path/type and job submission.
        :param command: Command with disk_path and optional store_name, ebook_extensions, source_label, compute_hash, follow_symlinks, attach_store_links, refresh_storage_manager, and shared job fields.
        :return: Submission receipt for run_ingest_disk_job, with ingest disk as the fallback label.
        """
        ...

    def ingest_formats(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Report ebook extensions and metadata-file types known to the imported registries.

        See :func:`LiuXin_alpha.core.program_services.ingest.ingest_formats`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.ingest_formats(runtime, query)  # doctest: +SKIP


        :param runtime: Unused runtime; discovery reads module-level format registries.
        :param query: Unused query envelope; no input file is opened for detection.
        :return: ebook_extensions and metadata_extensions lists.
        """
        ...

    def ingest_metadata_apply(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Write a reviewed metadata plan into the catalogue, one book per transaction.

        See :func:`LiuXin_alpha.core.program_services.ingest.ingest_metadata_apply`
        for the maintained implementation's checks and failure boundaries.

        Example:
            >>> result = handler.ingest_metadata_apply(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying the metadata API, Catalog and database.
        :param command: Command with plan_path and optional store_id, limit, report_path and books_in_result.
        :return: Summary, report and log paths, and samples of created and problem books, plus every book when asked.
        :raises CoreDispatchError: If the plan cannot be read, is for another Store, or limit is not a positive integer.
        """
        ...

    def ingest_metadata_plan_start(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Submit a read-only plan of the books a Store's unattached files would add.

        See :func:`LiuXin_alpha.core.program_services.ingest.ingest_metadata_plan_start`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.ingest_metadata_plan_start(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying a path-backed database identity and job manager.
        :param command: Command with store_id and optional extensions, limit, max_file_mb, report_path, progress_output, after_folder, first_index, stream and batch, plus shared job fields.
        :return: run_ingest_metadata_plan_job submission receipt.
        :raises CoreDispatchError: If store_id, limit, max_file_mb, first_index or batch is not a positive integer, stream is not a plain name, or no database path is available.
        """
        ...

    def ingest_remote_html_start(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Submit a native-HTML or wget-HTML ingestion job after normalizing its provider name.

        See :func:`LiuXin_alpha.core.program_services.ingest.ingest_remote_html_start`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.ingest_remote_html_start(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying a path-backed database identity and job manager.
        :param command: Command with kind, required Mapping options, and shared job submission fields.
        :return: run_ingest_remote_html_job submission receipt with the normalized kind in the fallback label.
        :raises CoreDispatchError: If kind/options validation fails or a database path is unavailable.
        """
        ...

    def ingest_web_start(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """Validate a bounded web registration/acquisition request and submit its managed job.

        See :func:`LiuXin_alpha.core.program_services.ingest.ingest_web_start`.

        :param runtime: Runtime supplying a path-backed catalogue identity and job manager.
        :param command: Command with validated options or a saved resume UUID, plus shared job controls.
        :return: Managed-job submission receipt; the completed result contains the web run UUID.
        :raises ValueError: Invalid web controls or resume UUID.
        :raises CoreDispatchError: Resume replacements or unavailable catalogue/job services.
        """
        ...

    def ingest_web_files(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """Read remote observations and their last capture receipts without network requests.

        See :func:`LiuXin_alpha.core.program_services.ingest.ingest_web_files`.

        :param runtime: Runtime supplying the catalogue; no storage backend is probed.
        :param query: Query containing the root_url whose recorded candidates are requested.
        :return: Normalized root, observed files with historical last_capture evidence, and saved run summaries.
        :raises ValueError: The source URL fails web option validation.
        """
        ...

    def ingest_web_status(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """Inspect a saved web run and its object states, including interrupted attempts.

        See :func:`LiuXin_alpha.core.program_services.ingest.ingest_web_status`.

        :param runtime: Runtime supplying the catalogue for read-only workflow inspection.
        :param query: Query containing a saved web run_id UUID, distinct from the managed-job ID.
        :return: Saved options, lease, byte counters, last report and per-file capture states.
        :raises ValueError: The UUID is malformed or no matching web run exists.
        """
        ...

    def metadata_covers_start(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Submit online cover lookup with normalized author/identifier hints and a worker timeout.

        See :func:`LiuXin_alpha.core.program_services.metadata.metadata_covers_start`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.metadata_covers_start(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime whose job manager accepts run_metadata_cover_job.
        :param command: Command with title/authors/identifiers, optional timeout_s, and shared job submission fields.
        :return: Job submission receipt with metadata covers as fallback label, not cover bytes or a success result.
        :raises CoreDispatchError: For invalid Mapping/list hints or no usable search hint.
        """
        ...

    def metadata_file_formats(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        List registered readable metadata types and the subset with an enabled metadata writer.

        See :func:`LiuXin_alpha.core.program_services.metadata.metadata_file_formats`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.metadata_file_formats(runtime, query)  # doctest: +SKIP


        :param runtime: Unused runtime; discovery uses process-wide metadata/customization registries.
        :param query: Ignored query envelope; no file-type filter is consumed.
        :return: Sorted readable types and writer-enabled writable subset.
        """
        ...

    def metadata_file_inspect(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Read metadata from exactly one nonblank path or strict-base64 input and project it for Core.

        See :func:`LiuXin_alpha.core.program_services.metadata.metadata_file_inspect`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.metadata_file_inspect(runtime, query)  # doctest: +SKIP


        :param runtime: Unused runtime; metadata is read through the file-source registry.
        :param query: Query containing exactly one of path/base64 and optional file_type, required for bytes.
        :return: Type hint/suffix and plain-projected metadata; reader/projection failures propagate.
        :raises CoreDispatchError: For ambiguous/missing input, invalid base64, or byte input without a type.
        """
        ...

    def metadata_file_write(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Rewrite metadata in an existing path or decoded byte stream using an enabled format writer.

        See :func:`LiuXin_alpha.core.program_services.metadata.metadata_file_write`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.metadata_file_write(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying optional Item metadata hydration; arbitrary supplied paths are not confined here.
        :param command: Command with path or base64, optional/inferred file_type, and item_id or metadata for the writer.
        :return: Type, path-or-None, rewritten bytes for byte input or content=None for path input, byte size, and updated=True.
        :raises CoreDispatchError: For input/type/base64/metadata validation, unavailable writers, collected writer
            failures (the file is then unchanged), or a file that changed while being rewritten.
        """
        ...

    def metadata_identify_start(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Submit online metadata identification using at least one title, author, or identifier hint.

        See :func:`LiuXin_alpha.core.program_services.metadata.metadata_identify_start`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.metadata_identify_start(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime whose job manager accepts run_metadata_identify_job.
        :param command: Command with title/authors/identifiers hints, optional allowed_plugins and timeout_s, plus shared job fields.
        :return: Submission receipt with metadata identify as fallback label; no search results are fetched here.
        :raises CoreDispatchError: For invalid Mapping/list hints or an entirely empty search request.
        """
        ...

    def metadata_online_sources(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Describe identify/cover plugin names, first-seen versions, merged capabilities, and configuration checks.

        See :func:`LiuXin_alpha.core.program_services.metadata.metadata_online_sources`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.metadata_online_sources(runtime, query)  # doctest: +SKIP


        :param runtime: Unused runtime; discovery consults the global plugin registry.
        :param query: Ignored query envelope; no credentials or plugin filter is consumed.
        :return: sources list with merged name/version/capabilities/configured descriptions, not availability guarantees.
        """
        ...


class DatabaseSchemaHandlers(Protocol):
    """
    Require database administration, column/link policy, preference, and custom-field handler entry points.

    Inspection and migration planning remain queries. Backup, vacuum, migration
    application, policy edits, preferences, and custom-field writes are commands.

    Example:
        >>> from LiuXin_alpha.core.program_endpoints import database_schema
        >>> database_schema.install_queries(implementation, runtime)  # doctest: +SKIP
    """

    def custom_fields_create(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Create a custom field through the explicit Calibre compatibility facade, then refresh field metadata and reconcile.

        See :func:`LiuXin_alpha.core.program_services.schema.custom_fields_create`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.custom_fields_create(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying create_custom_column, field metadata refresh, and reconciliation.
        :param command: Command with name and optional datatype, is_multiple, label, editable, display, table, and make_category.
        :return: Reconciled created=True/schema_changed=True receipt and integer field num.
        :raises CoreDispatchError: If required text/display validation fails or creation capability is unavailable.
        """
        ...

    def custom_fields_delete(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Delegate custom-field deletion by optional numeric ID and/or label, then refresh metadata and reconcile.

        See :func:`LiuXin_alpha.core.program_services.schema.custom_fields_delete`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.custom_fields_delete(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing database-first deletion capability and metadata refresh/reconciliation.
        :param command: Command with optional num and label selecting the custom field.
        :return: Reconciled selectors and deleted=True/schema_changed=True after delegation and refresh.
        :raises CoreDispatchError: If selectors are invalid/absent or deletion capability is unavailable.
        """
        ...

    def custom_fields_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        List projected custom-column definitions, falling back to a label-sorted legacy map after canonical read failure.

        See :func:`LiuXin_alpha.core.program_services.schema.custom_fields_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.custom_fields_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing database custom_columns rows and optional custom_column_label_map.
        :param query: Ignored query envelope; the complete discovered set is returned without paging.
        :return: Normalized field mappings and count; an empty result does not prove canonical-read availability.
        """
        ...

    def custom_fields_update(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Forward allowlisted custom-field metadata changes, refresh the field registry, and reconcile.

        See :func:`LiuXin_alpha.core.program_services.schema.custom_fields_update`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.custom_fields_update(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying database-first set_custom_column_metadata and read-side refresh/reconciliation.
        :param command: Command with required integer num and Mapping changes.
        :return: Reconciled field num, optimistic update/schema flags, and projected changed_row_ids result.
        :raises CoreDispatchError: If required fields are invalid, unknown keys are supplied, or capability lookup fails.
        """
        ...

    def database_backup(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Invoke backend backup and optionally open the reported file read-only for SQLite quick_check.

        See :func:`LiuXin_alpha.core.program_services.database.database_backup`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.database_backup(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing the selected database and its optional driver backup capability.
        :param command: Command with optional output_path and boolean verify=False.
        :return: backed_up=True, stringified backup_path or None, and optional quick_check outcome/messages.
        :raises CoreDispatchError: For unsupported explicit paths, unavailable verification paths, SQLite verification errors, or a non-ok check.
        """
        ...

    def database_info(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Describe database identity and shallow metadata, suppressing ordinary identity-attribute access failures.

        See :func:`LiuXin_alpha.core.program_services.database.database_info`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.database_info(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime exposing the database object to inspect.
        :param query: Ignored query envelope; no fields are consumed.
        :return: Raw identity/type values, optional exists flag, and copied Mapping metadata without passwords, or an empty dictionary.
        """
        ...

    def database_migrations_apply(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Apply storage, identity and query-index migrations, then refresh metadata.

        See :func:`LiuXin_alpha.core.program_services.database.database_migrations_apply`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.database_migrations_apply(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying the database, identity migrator, field metadata refresh, and reconciliation.
        :param command: Ignored command envelope; all migrations run in sequence.
        :return: Reconciled receipt with storage, identity and query-index reports.
        """
        ...

    def database_migrations_plan(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Derive suggested additive migrations and collision count from a fresh status report without applying changes.

        See :func:`LiuXin_alpha.core.program_services.database.database_migrations_plan`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.database_migrations_plan(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime used for the underlying migration-status inspection.
        :param query: Query forwarded to database_migrations_status without additional options.
        :return: Status, ordered storage/index/identity actions, collision count, and a message based on action presence.
        """
        ...

    def database_migrations_status(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Inspect storage migrations, normalized identities and physical query indexes.

        See :func:`LiuXin_alpha.core.program_services.database.database_migrations_status`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.database_migrations_status(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing the database ledger and database-first identity audit capability.
        :param query: Ignored query envelope; the required storage schema version is fixed at two.
        :return: Storage, identity and query-index reports; ok requires all to be current.
        """
        ...

    def database_summary(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Count the rows of every table and optionally group the names by category, retaining failed row counts as None.

        See :func:`LiuXin_alpha.core.program_services.database.database_summary`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.database_summary(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime supplying database table enumeration, row counts, and optional categorization.
        :param query: Ignored query envelope; no table filter or refresh option is consumed.
        :return: table_count, partial known row_total, counts, the names of the views, and optional category groups.
        """
        ...

    def database_telemetry(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Read optional write telemetry and dirty counters as independent database observations.

        See :func:`LiuXin_alpha.core.program_services.database.database_telemetry`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.database_telemetry(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime exposing database telemetry and optional dirty-count methods.
        :param query: Ignored query envelope; counters are not reset by this adapter.
        :return: Projected write snapshot plus optional dirty_count and persisted_dirty_count integers.
        """
        ...

    def database_vacuum(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Invoke database vacuum, falling back to backend vacuum only when the database callable is unavailable.

        See :func:`LiuXin_alpha.core.program_services.database.database_vacuum`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.database_vacuum(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime exposing database and its optional backend vacuum operation.
        :param command: Ignored command envelope; no compaction options or confirmation fields are consumed.
        :return: Dictionary containing vacuumed=True after the selected callable returns.
        :raises CoreDispatchError: If neither object supplies a callable vacuum method.
        """
        ...

    def preferences_delete(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Delete an existing preference by item deletion, treating failed membership checks as absence.

        See :func:`LiuXin_alpha.core.program_services.preferences.preferences_delete`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.preferences_delete(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing the selected preference store with membership and deletion support.
        :param command: Command with text-normalized key and optional scope defaulting to library.
        :return: Scope, key, and deleted flag reflecting the successful pre-deletion membership check.
        :raises CoreDispatchError: If payload/scope is invalid or key is absent/blank after text conversion.
        """
        ...

    def preferences_get(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Read one key with an optional default and report a separately determined membership flag.

        See :func:`LiuXin_alpha.core.program_services.preferences.preferences_get`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.preferences_get(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing the selected preference store.
        :param query: Query containing key, optional scope, and optional default (None when omitted).
        :return: Scope, normalized key, membership estimate, and value or caller default.
        :raises CoreDispatchError: If payload/scope is invalid or key is missing or blank after text conversion.
        """
        ...

    def preferences_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Snapshot preference items from a Mapping or an object with a callable items method.

        See :func:`LiuXin_alpha.core.program_services.preferences.preferences_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.preferences_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing the requested preference store through its services.
        :param query: Query with optional scope, defaulting to library for missing or falsey values.
        :return: Normalized input scope token and a shallow dictionary of the store's current items.
        :raises CoreDispatchError: If payload/scope is invalid or the store has neither Mapping support nor callable items.
        """
        ...

    def preferences_set(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Set one preference using callable store.set when available, otherwise item assignment.

        See :func:`LiuXin_alpha.core.program_services.preferences.preferences_set`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.preferences_set(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing the selected writable preference store.
        :param command: Command with text-normalized key, required value, and optional scope defaulting to library.
        :return: Scope, key, the value stored, and updated=True after the write call returns.
        :raises CoreDispatchError: If payload/scope is invalid, key is absent/blank, value is absent, or a library setting can't take the value.
        """
        ...

    def schema_column(self, runtime: CoreRuntime, query: CoreQuery) -> object:
        """
        Read one column's policy through the database-level metadata capability and project the result.

        See :func:`LiuXin_alpha.core.program_services.schema.schema_column`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.schema_column(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime exposing database.get_column_metadata.
        :param query: Query with required stripped table and column text.
        :return: Plain-projected column metadata value; backend failures propagate.
        """
        ...

    def schema_column_update(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Build a replacement column policy from current metadata and supplied known fields, then persist and reconcile.

        See :func:`LiuXin_alpha.core.program_services.schema.schema_column_update`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.schema_column_update(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime exposing database column-metadata get/set and service reconciliation.
        :param command: Command with table, column, and Mapping policy containing optional known ColumnMetadata fields.
        :return: Reconciled table/column receipt with updated=True and the projected constructed policy.
        """
        ...

    def schema_link(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Describe database-declared relationship capabilities for a requested pair of tables.

        See :func:`LiuXin_alpha.core.program_services.schema.schema_link`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.schema_link(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose database exposes get_link_capabilities.
        :param query: Query with required table and related_table text.
        :return: Requested table labels and projected relationship capabilities.
        """
        ...


class StorageHandlers(Protocol):
    """
    Require Store administration, storage health/planning, verification/repair, evacuation, and ingest-recovery handlers.

    This provider contract supplements, rather than replaces, the separate
    Core storage graph and base file APIs. Planning and applying are distinct methods.

    Example:
        >>> from LiuXin_alpha.core.program_endpoints import storage
        >>> storage.install_queries(implementation, runtime)  # doctest: +SKIP
    """

    def storage_asset_verify(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Verify an Asset using optional replica selection and report readability as the top-level healthy flag.

        See :func:`LiuXin_alpha.core.program_services.storage_integrity.storage_asset_verify`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_asset_verify(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing storage.verify_digital_asset and its replica-selection policy.
        :param command: Command with asset_id and optional replica_ids/all_replicas.
        :return: Asset ID, healthy derived from report.readable, and the projected detailed report.
        :raises CoreDispatchError: If Asset ID or replica-selection validation fails.
        """
        ...

    def storage_audit_start(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """Persist a bounded audit intent and return its job identity before verification.

        See :func:`LiuXin_alpha.core.program_services.storage_integrity.storage_audit_start`
        for the maintained implementation's validation and failure boundaries.

        :param runtime: Runtime supplying the library-bound durable job service.
        :param command: Command with optional limit, offset, calculate_digests and request_key.
        :return: Durable job identity and its current state after accepting the audit.
        :raises CoreDispatchError: If pagination, delivery identity or submission validation fails.
        """
        ...

    def storage_audit(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Materialize non-deleted replicas, sort by numeric ID, and verify one bounded page with per-call error receipts.

        See :func:`LiuXin_alpha.core.program_services.storage_integrity.storage_audit`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_audit(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime whose storage manager enumerates and verifies replicas.
        :param command: Command with optional limit, offset, and boolean calculate_digests=True.
        :return: Page results, selected health/error counts, full non-deleted count, effective bounds, and has_more.
        """
        ...

    def storage_backends_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Describe default-registry backend kinds, declared capabilities, characteristics, and limitations.

        See :func:`LiuXin_alpha.core.program_services.stores.storage_backends_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_backends_list(runtime, query)  # doctest: +SKIP


        :param runtime: Unused runtime; discovery uses DEFAULT_BACKEND_REGISTRY.
        :param query: Query with optional boolean include_internal, defaulting to False.
        :return: Backend descriptor list, count, and non-secret configuration guidance.
        """
        ...

    def storage_default_get(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Resolve the manager's default Store, treating ordinary default/Store lookup errors as unconfigured.

        See :func:`LiuXin_alpha.core.program_services.stores.storage_default_get`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_default_get(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose storage manager supplies the default reference and Store.
        :param query: Ignored query envelope; no payload fields are consumed.
        :return: configured=False/store=None on lookup failure, otherwise UUID/name/root and projected configuration.
        """
        ...

    def storage_default_set(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Resolve a live Store and ask the manager to select it as default, then read its name for the receipt.

        See :func:`LiuXin_alpha.core.program_services.stores.storage_default_set`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_default_set(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing live Store resolution and default-store selection.
        :param command: Command containing a required nonempty store reference.
        :return: selected=True and the selected Store's reference and configuration name.
        """
        ...

    def storage_file_copy(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Use the shared streaming, verified-copy owner, preserving Asset identity.

        See :func:`LiuXin_alpha.core.program_services.stores.storage_file_copy`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_file_copy(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying the native storage manager and Store selection.
        :param command: Command with asset_id, optional source_replica_id and target store.
        :return: Asset identity and the verified destination Replica.
        """
        ...

    def storage_location_stat(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Construct a UUID/key Location and delegate stat without converting absence or errors into a negative result.

        See :func:`LiuXin_alpha.core.program_services.stores.storage_location_stat`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_location_stat(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime supplying storage.stat for the constructed Location.
        :param query: Query with required stripped store_uuid and key text.
        :return: Projected location, exists=True, and projected stat result after successful delegation.
        """
        ...

    def storage_reconcile_apply(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Always attempt one Store reload, then verify a bounded set of candidate replicas and report later operational health.

        See :func:`LiuXin_alpha.core.program_services.storage_integrity.storage_reconcile_apply`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_reconcile_apply(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying manager reload, replica enumeration/verification, and status snapshots.
        :param command: Command with optional max_actions and boolean include_offline=False for reload.
        :return: Before/after status, action receipts, truncation flag, later-health ok, and the fixed deferred-scope explanation.
        """
        ...

    def storage_problems_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        List every file's storage problems, a page at a time.

        See :func:`LiuXin_alpha.core.program_services.storage_status.storage_problems_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_problems_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose storage manager judges the files.
        :param query: Query with optional code, after (an Asset ID, default 0) and limit (default 100, at most 1,000).
        :return: The problems in Asset order, and next_after to pass as after, or None at the end.
        """
        ...

    def storage_reconcile_plan(self, runtime: CoreRuntime, query: CoreQuery) -> object:
        """
        Partition current recovery suggestions into reload/verification actions and explicitly deferred operations.

        See :func:`LiuXin_alpha.core.program_services.storage_integrity.storage_reconcile_plan`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_reconcile_plan(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose storage manager supplies operational status and recovery actions.
        :param query: Query with optional refresh_stores=False.
        :return: Status health/projection, action counts and automatic/deferred action lists, with the fixed apply-scope explanation.
        """
        ...

    def storage_recovery_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Materialize ingest operations, optionally filter their state, and return a bounded page.

        See :func:`LiuXin_alpha.core.program_services.storage_recovery.storage_recovery_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_recovery_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose storage manager lists durable ingest-operation mappings.
        :param query: Query with optional state filter and limit/offset page bounds.
        :return: Plain-projected operations, filtered total, effective bounds, and end-of-list completeness.
        """
        ...

    def storage_recovery_recover_pending(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Recover one UUID-selected pending ingest, or all pending ingests when no selector is supplied.

        See :func:`LiuXin_alpha.core.program_services.storage_recovery.storage_recovery_recover_pending`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_recovery_recover_pending(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing synchronous storage recovery and operation listing.
        :param command: Command with optional operation_id; no separate confirmation is consumed.
        :return: ok, parsed UUID-or-None selector, materialized issues, and all projected operations.
        :raises CoreDispatchError: If UUID construction raises ValueError for the supplied selector.
        """
        ...

    def storage_recovery_retry_ingest(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Retry one required UUID-selected ingest synchronously and project the manager's result.

        See :func:`LiuXin_alpha.core.program_services.storage_recovery.storage_recovery_retry_ingest`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_recovery_retry_ingest(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime whose storage manager implements retry_ingest_operation.
        :param command: Command with required operation_id text parseable as a UUID.
        :return: ok=True, parsed operation UUID, and plain-projected retry result.
        :raises CoreDispatchError: If operation_id is missing/blank or UUID parsing raises ValueError.
        """
        ...

    def storage_repair_apply(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Plan, attempt bounded verification/copy actions, and replan the same selected scope without removing replicas.

        See :func:`LiuXin_alpha.core.program_services.storage_repair.storage_repair_apply`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_repair_apply(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing repair planning, replica verification, and Asset replication.
        :param command: Command with optional asset_id, max_assets, max_actions, and max_transfer_bytes; no stored plan or confirmation is consumed.
        :return: Before/after plans, attempt receipts/counts, estimated successful transfer bytes, budgets, truncation, and selected-scope ok.
        """
        ...

    def storage_repair_plan(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Build a fresh non-deleting repair plan for one Asset or a capped prefix of the Asset registry.

        See :func:`LiuXin_alpha.core.program_services.storage_repair.storage_repair_plan`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_repair_plan(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose storage manager supplies the repair-planning APIs.
        :param query: Query with optional asset_id and max_assets.
        :return: Fresh plan with selected-scope completeness, actions, deferrals, estimates, and warnings.
        """
        ...

    def storage_replica_verify(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Verify one replica through the manager and expose the report's health flag.

        See :func:`LiuXin_alpha.core.program_services.storage_integrity.storage_replica_verify`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_replica_verify(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying storage.verify_replica.
        :param command: Command with required integer replica_id and optional calculate_digests.
        :return: Replica ID, truth-tested report.healthy, and the projected verification report.
        """
        ...

    def storage_source_register(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Invoke an allowlisted library source-registration method with caller options and reconcile afterwards.

        See :func:`LiuXin_alpha.core.program_services.stores.storage_source_register`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_source_register(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime whose library provides the selected registration method and reconciliation.
        :param command: Command with kind and required Mapping options for one advertised source family.
        :return: Reconciled normalized kind, registered=True, and projected library report; not an independent registration probe.
        :raises CoreDispatchError: If kind/options validation fails or the required library callable is unavailable.
        """
        ...

    def storage_sources_supported(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Advertise the five fixed source-registration families without probing runtime capabilities or installed tools.

        See :func:`LiuXin_alpha.core.program_services.stores.storage_sources_supported`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_sources_supported(runtime, query)  # doctest: +SKIP


        :param runtime: Unused runtime; returned families are static registration metadata.
        :param query: Unused query envelope; no filtering is supported.
        :return: Ordered kind/method/remote declarations for disk, rclone HTTP, wget HTML, native HTML, and open SquashFS.
        """
        ...

    def storage_status(self, runtime: CoreRuntime, query: CoreQuery) -> object:
        """
        Assemble a storage overview from manager status, durable configuration, and counted live replica claims.

        See :func:`LiuXin_alpha.core.program_services.storage_status.storage_status`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_status(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing storage observations/registries and canonical Store rows.
        :param query: Query with optional boolean refresh_stores=False; no paging/filter fields are consumed.
        :return: Overall health/time, accounting summary, issue counts, sorted Store records, invalid-row diagnostics, overview issues, and manager status projection.
        """
        ...

    def storage_store_delete(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Unregister a Store and optionally forget configuration and delete matching canonical Store rows.

        See :func:`LiuXin_alpha.core.program_services.stores.storage_store_delete`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_store_delete(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing Store configuration lookup, manager removal, and database search/delete.
        :param command: Command with required store and optional delete_from_database switch.
        :return: Original selector, raw removal outcome as unregistered, and requested-and-removed database-deletion flag.
        """
        ...

    def storage_store_evacuate_apply(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Replan, execute bounded evacuation, and replan again to produce a synchronous attempt receipt.

        See :func:`LiuXin_alpha.core.program_services.storage_evacuation.storage_store_evacuate_apply`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_store_evacuate_apply(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing Store resolution and the storage manager used for the entire attempt.
        :param command: Command with store, optional destination_store, max_assets, max_actions, max_transfer_bytes, and keep_source_bytes.
        :return: Before/after plans and execution receipts; actions_applied counts all receipts, and ok requires no failures/truncation plus zero after-plan source claims.
        :raises CoreDispatchError: If required source, non-null bounds, or Store/planning constraints are invalid.
        :raises AssertionError: If any explicit bound is None while assertions are enabled.
        """
        ...

    def storage_store_evacuate_plan(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Validate a plan query's source and Asset bound, then return a fresh evacuation plan receipt.

        See :func:`LiuXin_alpha.core.program_services.storage_evacuation.storage_store_evacuate_plan`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_store_evacuate_plan(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime with library storage and Store-reference lookup services.
        :param query: Query carrying store, optional destination_store, and optional max_assets.
        :return: Wire plan snapshot; complete/blocked fields describe selection and shortfall, not execution success.
        :raises CoreDispatchError: If store is absent/empty, a non-null bound is invalid, or Store resolution/planning rejects it.
        :raises AssertionError: If max_assets is explicitly None while assertions are enabled.
        """
        ...

    def storage_store_get(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Describe a live Store, falling back to durable configuration only on CoreDispatchError during lookup.

        See :func:`LiuXin_alpha.core.program_services.stores.storage_store_get`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_store_get(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime supplying live Store and durable configuration resolution.
        :param query: Query with required store reference accepted by the shared Store resolvers.
        :return: Projected configuration/status, UUID/name/root labels, and loaded flag.
        :raises CoreDispatchError: If the selector is absent/empty or both resolution paths fail.
        """
        ...

    def storage_store_probe(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Probe one live Store and then separately read its current status.

        See :func:`LiuXin_alpha.core.program_services.stores.storage_store_probe`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_store_probe(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying live Store resolution.
        :param command: Command with a required nonempty store reference.
        :return: Original selector, projected probe result as status, and projected later live_status.
        """
        ...

    def storage_store_update(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Normalize allowlisted durable Store edits, reject unsafe endpoint changes, and report the updated live status.

        See :func:`LiuXin_alpha.core.program_services.stores.storage_store_update`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_store_update(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing configuration lookup, replica enumeration, Store update, and live status.
        :param command: Command with required store reference and Mapping changes using the public keys above.
        :return: updated=True, string Store UUID, projected manager result, and live status after successful readback.
        :raises CoreDispatchError: For invalid fields/values, no replacements, or endpoint changes with remaining live claims.
        """
        ...


class SystemJobsHandlers(Protocol):
    """
    Require capability discovery, job-result retrieval, and log-reading queries without adding job-control commands.

    Job-result waiting and byte-oriented log access remain separate operations;
    base lifecycle, cancellation, and retry handlers belong to other Core owners.

    Example:
        >>> from LiuXin_alpha.core.program_endpoints import system_jobs
        >>> system_jobs.install_queries(implementation, runtime)  # doctest: +SKIP
    """

    def capabilities_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Describe all actual registrations without claiming operational readiness.

        See :func:`LiuXin_alpha.core.program_services.discovery.capabilities_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.capabilities_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime owning the captured command and query registrations.
        :param query: Discovery request; no payload options are interpreted.
        :return: Complete registration inventory with declared support, prerequisites and authority per route.
        """
        ...

    def jobs_log_read(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Read a byte-bounded slice from the job's trusted log path and decode it with UTF-8 replacement errors.

        See :func:`LiuXin_alpha.core.program_services.discovery.jobs_log_read`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.jobs_log_read(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose job manager supplies the job and its optional log_path.
        :param query: Query with job_id, optional offset=0, and max_bytes=65536.
        :return: Decoded text, requested/current next byte offsets, read-time eof, and path-availability flag.
        :raises CoreDispatchError: For invalid request bounds/ID or KeyError from job lookup.
        """
        ...

    def jobs_events(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """Read durable progress/log events with a stable, bounded event-ID cursor.

        See :func:`LiuXin_alpha.core.program_services.discovery.jobs_events`
        for the maintained implementation's validation and failure boundaries.

        :param runtime: Runtime supplying the library-bound durable job service.
        :param query: Query with job_id, optional after_event_id and a limit capped at 1,000.
        :return: Ordered events, next cursor and whether more events are available.
        :raises CoreDispatchError: If the cursor/bounds are invalid or the job is unknown.
        """
        ...

    def jobs_result(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Obtain a job execution result using the manager's timeout semantics without re-raising ordinary job failure.

        See :func:`LiuXin_alpha.core.program_services.discovery.jobs_result`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.jobs_result(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose job manager resolves the execution result.
        :param query: Query with required job_id text and optional timeout_s.
        :return: Stripped job_id and plain-projected execution value, including failure reports.
        :raises CoreDispatchError: If job_id is invalid or manager.result raises KeyError.
        """
        ...


class NativeFieldHandlers(Protocol):
    """Expose the native custom-field query and command service owners."""

    def native_fields_query(self, runtime: CoreRuntime, query: CoreQuery) -> object:
        """Execute an allowlisted native read or preview; construction never upgrades.

        See :func:`LiuXin_alpha.core.program_services.custom_fields.native_fields_query`.

        :param runtime: Runtime providing the borrowed database for a consistent read.
        :param query: Named native query with structured owner, field, value or plan intent.
        :return: Transport-safe definitions, values, pages, audit issues or a change preview.
        """
        ...

    def native_fields_command(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> object:
        """Execute one atomic native mutation; schema changes require admin routes.

        See :func:`LiuXin_alpha.core.program_services.custom_fields.native_fields_command`.

        :param runtime: Runtime providing the database and shared field metadata projection.
        :param command: Named native command with structured values or reviewed migration intent.
        :return: Transport-safe write receipt, definition or plan-application result.
        """
        ...


class ProviderHandlers(Protocol):
    """Require the source-neutral Provider dispatchers and record promotion."""

    def providers_start(self, runtime: CoreRuntime, command: CoreCommand) -> object:
        """Capture a managed provider refresh or create-only acquisition workflow.

        See :func:`LiuXin_alpha.core.program_services.providers.providers_start`.

        :param runtime: Runtime with managed source configuration and durable jobs.
        :param command: Selected source reference and bounded acquisition intent.
        :return: Durable job acceptance receipt, not a completed acquisition.
        """
        ...

    def providers_query(self, runtime: CoreRuntime, query: CoreQuery) -> object:
        """Dispatch validated provider reads and preserve stable domain error codes.

        See :func:`LiuXin_alpha.core.program_services.providers.providers_query`.

        :param runtime: Runtime holding explicitly configured, borrowed providers.
        :param query: Named Provider query with typed references and bounded page intent.
        :return: Passive descriptors, a source record, or a page of source assertions.
        """
        ...

    def providers_promote_preview(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> object:
        """Read one record and say what promoting it would create, without writing.

        See :func:`LiuXin_alpha.core.program_services.provider_promotion.providers_promote_preview`.

        :param runtime: Runtime with a Provider registry and a catalogue.
        :param query: Query whose payload names the record's ``ref``.
        :return: Deferred work: the source read, then the promotion plan, which is
            ``new`` with how names resolve, or ``existing``.
        :raises CoreDispatchError: The request is invalid, the source fails, or the
            record cannot become a Work.
        """
        ...

    def providers_promote(self, runtime: CoreRuntime, command: CoreCommand) -> object:
        """Create the Work and Expression one record describes, or return the earlier ones.

        See :func:`LiuXin_alpha.core.program_services.provider_promotion.providers_promote`.

        :param runtime: Runtime with a Provider registry, metadata API and catalogue.
        :param command: Command with the record's ``ref`` and an optional ``expected_revision``.
        :return: Deferred work: the source read, then the promotion, which is
            ``created`` with the new ids, or ``existing``.
        :raises CoreDispatchError: The request is invalid, the source fails, the
            record changed, or it cannot become a Work; nothing is written.
        """
        ...


class PluginHandlers(Protocol):
    """Administrative plugin service handlers."""

    def plugins_query(self, runtime: CoreRuntime, query: CoreQuery) -> object:
        """Inspect passive plugin evidence or validate proposed configuration.

        See :func:`LiuXin_alpha.core.program_services.plugins.plugins_query`.

        :param runtime: Runtime with a captured plugin administration service.
        :param query: Named inventory or configuration inspection request.
        :return: Passive descriptions or a redacted configuration/validation result.
        """
        ...

    def plugins_change(self, runtime: CoreRuntime, command: CoreCommand) -> object:
        """Persist desired plugin state with command identity and revision checks.

        See :func:`LiuXin_alpha.core.program_services.plugins.plugins_change`.

        :param runtime: Runtime with a captured plugin administration service.
        :param command: Enable, disable or configure intent, including its command ID.
        :return: Historical or newly committed receipt, including effective timing.
        """
        ...


class PluginPreferenceHandlers(Protocol):
    """Central settings operations for hosted plugins."""

    def plugin_preferences_query(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> object:
        """Inspect a declared scope without opening its plugin or a catalogue.

        See :func:`LiuXin_alpha.core.program_services.plugin_preferences.plugin_preferences_query`.

        :param runtime: Runtime holding the central plugin preferences service.
        :param query: Named preference inspection with its scope selectors.
        :return: The scoped preference description or snapshot.
        """
        ...

    def plugin_preferences_change(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> object:
        """Persist a checked mutation; uncertain I/O outcomes remain inspectable by ID.

        See :func:`LiuXin_alpha.core.program_services.plugin_preferences.plugin_preferences_change`.

        :param runtime: Runtime holding the central plugin preferences service.
        :param command: Named preference mutation with its scope and command ID.
        :return: The committed or replayed preference receipt.
        """
        ...


class DatabaseSemanticsHandlers(Protocol):
    """
    Require the normalized-identity and tree methods consumed by their endpoint provider.

    The implementations live in ``program_services.schema_identities`` and
    ``program_services.trees``; field declarations belong to the provider.

    Example:
        >>> from LiuXin_alpha.core.program_endpoints import database_semantics
        >>> database_semantics.install_queries(implementation, runtime)  # doctest: +SKIP
    """

    def schema_identities_audit(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Request the database's normalized-identity audit and project its report without invoking migration.

        See :func:`LiuXin_alpha.core.program_services.schema_identities.schema_identities_audit`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.schema_identities_audit(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose database supplies audit_normalized_identities.
        :param query: Query envelope, ignored; auditing options are not forwarded.
        :return: report containing the projected audit result; audit scope and diagnostics belong to the database.
        """
        ...

    def schema_identities_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Enumerate the database's normalized-identity declarations and project them into basic containers.

        See :func:`LiuXin_alpha.core.program_services.schema_identities.schema_identities_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.schema_identities_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose database provides iter_normalized_identity_specs.
        :param query: Query envelope, ignored; no payload fields are consumed or validated.
        :return: identities list in database iteration order, with each declaration passed through _plain.
        :raises CoreDispatchError: If the database lacks the required callable.
        """
        ...

    def schema_identities_migrate(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Invoke normalized-identity migration and reconcile the service cache after projecting its report.

        See :func:`LiuXin_alpha.core.program_services.schema_identities.schema_identities_migrate`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.schema_identities_migrate(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing migrate_normalized_identities and service reconciliation.
        :param command: Command envelope, ignored; no payload options or confirmation flag are read.
        :return: Reconciled migrated=True receipt with the database's projected report.
        """
        ...

    def schema_identity_derive(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Derive an identity using the database's policy for the requested table/value column.

        See :func:`LiuXin_alpha.core.program_services.schema_identities.schema_identity_derive`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.schema_identity_derive(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose database provides derive_identity_value.
        :param query: Query with required table, value_column, and value; the value is forwarded unchanged.
        :return: identity_value containing the projected derivation result, without storing a row.
        :raises CoreDispatchError: If value is absent or payload/names/capability validation fails.
        """
        ...

    def schema_identity_get(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Look up one normalized-identity declaration by text-normalized table and value-column names.

        See :func:`LiuXin_alpha.core.program_services.schema_identities.schema_identity_get`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.schema_identity_get(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose database provides get_normalized_identity_spec.
        :param query: Query payload containing required table and value_column values converted to stripped text.
        :return: Dictionary with identity containing the projected database result.
        """
        ...

    def schema_identity_resolve(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Resolve a display value through the database's canonical-identity lookup with optional scope and ID column.

        See :func:`LiuXin_alpha.core.program_services.schema_identities.schema_identity_resolve`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.schema_identity_resolve(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose database provides get_canonical_identity.
        :param query: Query with table, value_column, value, optional Mapping/null scope_values, and optional id_column.
        :return: identity containing the projected canonical-lookup result.
        :raises CoreDispatchError: If value is absent, scope is not Mapping/null, or required names/capability are unavailable.
        """
        ...

    def tree_children(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Require the parent row to exist, then return its immediate children in ID order.

        See :func:`LiuXin_alpha.core.program_services.trees.tree_children`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.tree_children(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing parent-linked schema and portable tree macros.
        :param query: Query with required table and integer row_id identifying the parent.
        :return: records list of immediate child wrappers; an existing leaf returns an empty list.
        :raises CoreDispatchError: If the parent is missing or request/tree capability validation fails.
        """
        ...

    def tree_delete(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Require literal True confirmation, read the subtree, then delete it in reverse breadth-first order and reconcile.

        See :func:`LiuXin_alpha.core.program_services.trees.tree_delete`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.tree_delete(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing tree traversal, delete_row macros, and service reconciliation.
        :param command: Command with confirm=True, required table, and integer root row_id.
        :return: Reconciled deleted=True receipt with the former root record and number of planned row deletions.
        :raises CoreDispatchError: If confirmation is not the boolean True or tree/request validation fails.
        """
        ...

    def tree_lineage(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Return labeled rows on the complete root-to-requested-row path, including both endpoints.

        See :func:`LiuXin_alpha.core.program_services.trees.tree_lineage`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.tree_lineage(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing parent-linked schema and portable tree macros.
        :param query: Query with required table and integer row_id whose ancestors are followed.
        :return: Root-first records list, each with table, row_id, and raw values.
        :raises CoreDispatchError: For missing rows, cycles, identity mismatch, or unavailable tree support.
        """
        ...

    def tree_nest(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Validate requested parent/children and cycle safety, then set every listed child's parent and reconcile.

        See :func:`LiuXin_alpha.core.program_services.trees.tree_nest`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.tree_nest(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing tree reads, update_row macros, and service reconciliation.
        :param command: Command with table, required parent_id, and non-string Sequence child_ids.
        :return: Reconciled receipt with table, parent_id, normalized child_ids in input order, and nested=True.
        :raises CoreDispatchError: For missing rows, malformed payloads, self-parenting, or parenting beneath a descendant.
        """
        ...

    def tree_root(self, runtime: CoreRuntime, query: CoreQuery) -> Mapping[str, object]:
        """
        Follow a row's full parent lineage and return the root as a labeled tree record.

        See :func:`LiuXin_alpha.core.program_services.trees.tree_root`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.tree_root(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing parent-linked schema and portable tree macros.
        :param query: Query with required table text and integer row_id, excluding None/bool.
        :return: root record containing table, raw row identity, and a shallow values dictionary.
        :raises CoreDispatchError: If the row/ancestors are missing, lineage cycles, or tree capability is unavailable.
        """
        ...

    def tree_search(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Walk the entire subtree and return sorted unique requested IDs present in it, including the root.

        See :func:`LiuXin_alpha.core.program_services.trees.tree_search`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.tree_search(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing tree introspection and complete subtree traversal.
        :param query: Query with table, root row_id, and required row_ids Sequence of integer values.
        :return: row_ids list sorted numerically and deduplicated, not preserving request order.
        """
        ...

    def tree_walk(self, runtime: CoreRuntime, query: CoreQuery) -> Mapping[str, object]:
        """
        Return the root and all descendants in breadth-first order, without a result-size or depth limit.

        See :func:`LiuXin_alpha.core.program_services.trees.tree_walk`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.tree_walk(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing tree-schema introspection and portable root/child reads.
        :param query: Query with required table and integer root row_id.
        :return: Fully materialized records list including the requested root first.
        :raises CoreDispatchError: If traversal finds a repeated identity or required row/schema/capability is absent.
        """
        ...


class StorageGraphHandlers(Protocol):
    """
    Require the storage-graph resource, asset and policy methods consumed by their endpoint provider.

    The implementations live in ``program_services.storage_resources`` and
    ``program_services.storage_policies``; field declarations belong to the
    provider.

    Example:
        >>> from LiuXin_alpha.core.program_endpoints import storage_graph
        >>> storage_graph.install_queries(implementation, runtime)  # doctest: +SKIP
    """

    def storage_asset_get(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Read an Asset, all its Replica/item-link rows, and a separate policy assessment.

        See :func:`LiuXin_alpha.core.program_services.storage_policies.storage_asset_get`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_asset_get(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime supplying managed-storage tables and the storage manager.
        :param query: Query with required integer asset_id, excluding None/bool.
        :return: asset, replicas, item_links, and policy components; absent Asset gives None/empty lists/None.
        """
        ...

    def storage_asset_policies_set(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Assign explicit policies through storage's atomic record/revision owner.

        See :func:`LiuXin_alpha.core.program_services.storage_policies.storage_asset_policies_set`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_asset_policies_set(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime with an enabled storage manager and macro readers.
        :param command: Asset ID, one or both policy assignments and optional if_revision.
        :return: Applied assignments, updated=True and the committed record revision.
        """
        ...

    def storage_policy_assess(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Validate the requested Asset ID and say where it stands with its policies.

        See :func:`LiuXin_alpha.core.program_services.storage_policies.storage_policy_assess`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_policy_assess(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose storage manager judges the Asset.
        :param query: Query with required integer asset_id, excluding None/bool.
        :return: Assessment dictionary with explicit policy IDs, counts, minimum/target comparisons, and problem.
        """
        ...

    def storage_policy_plan(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Suggest unoccupied, non-read-only Store rows for active and backup copies still wanted by the policies.

        See :func:`LiuXin_alpha.core.program_services.storage_policies.storage_policy_plan`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_policy_plan(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing Asset, Replica and Store row reads, and the storage manager.
        :param query: Query with required integer asset_id.
        :return: Assessment, active-then-backup placement suggestions, and nonnegative per-family shortfalls.
        :raises CoreDispatchError: With storage_policy_unusable if a policy can't be read or applied.
        """
        ...

    def storage_policy_violations(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> object:
        """
        Page the Assets below replication or backup minimums, not merely below targets.

        See :func:`LiuXin_alpha.core.program_services.storage_policies.storage_policy_violations`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_policy_violations(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose storage manager judges the Assets.
        :param query: Query with optional integer limit/offset; explicit None is not accepted.
        :return: records window in Asset-ID order, their total, normalized pagination, and completeness relative to the violating subset.
        """
        ...

    def storage_resource_create(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Insert a writable resource row, read it back, and reconcile the service cache.

        See :func:`LiuXin_alpha.core.program_services.storage_resources.storage_resource_create`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_resource_create(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing macro insertion/readback, optional headings, and cache reconciliation.
        :param command: Command with writable resource name and required Mapping values; empty mappings are passed through.
        :return: Reconciled resource/id/record receipt with created=True after insertion and readback finish.
        :raises CoreDispatchError: If the resource is workflow-owned/read-only or payload/field validation fails.
        """
        ...

    def storage_resource_delete(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Delete a writable resource row if present, reconciling only when deletion was attempted.

        See :func:`LiuXin_alpha.core.program_services.storage_resources.storage_resource_delete`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_resource_delete(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing macro get/delete and service reconciliation.
        :param command: Writable resource, integer id and optional Composite-only if_revision.
        :return: Plain deleted=False receipt for absence, or reconciled deleted=True receipt with the former record.
        :raises CoreDispatchError: For read-only/unknown resources or invalid request fields.
        """
        ...

    def storage_resource_get(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Read one resource row by integer-converted ID, representing absence with record=None.

        See :func:`LiuXin_alpha.core.program_services.storage_resources.storage_resource_get`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_resource_get(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing the complete portable persistence macro surface.
        :param query: Query with a registered resource name and required non-None/non-boolean id.
        :return: Resource label and projected record, or None when the macro reports no row.
        """
        ...

    def storage_resource_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Read a bounded page of matching resource rows in physical ID order.

        See :func:`LiuXin_alpha.core.program_services.storage_resources.storage_resource_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_resource_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing macro reads and optional schema headings for field validation.
        :param query: Query with resource, optional Mapping where, and optional limit/offset; where=None is invalid.
        :return: Resource name, projected records, normalized pagination, and complete indicating that no matching row follows the page.
        """
        ...

    def storage_resource_update(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Require an existing writable resource row, normalize edits, update it, read it back, and reconcile.

        See :func:`LiuXin_alpha.core.program_services.storage_resources.storage_resource_update`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_resource_update(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing portable macro persistence and post-write service reconciliation.
        :param command: Writable resource, integer id, Mapping values and optional policy/Composite if_revision.
        :return: Reconciled updated=True receipt with the readback record, possibly None after concurrent removal.
        :raises CoreDispatchError: For read-only/unknown resources, missing rows, or invalid payload/field names.
        """
        ...

    def storage_resources_describe(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Describe every registered resource and report whether the database has a non-None macros attribute.

        See :func:`LiuXin_alpha.core.program_services.storage_resources.storage_resources_describe`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_resources_describe(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose database is inspected for the macros attribute only.
        :param query: Query envelope, ignored; no payload options are read.
        :return: available flag and ordered name/kind/writable declarations for all thirteen resource types.
        """
        ...


class RowHandlers(Protocol):
    """
    Require the schema, row, relation and administrative row methods consumed by their endpoint provider.

    The implementations live in ``program_services.rows``,
    ``program_services.row_queries`` and ``program_services.row_admin``; field
    declarations belong to the provider.

    Example:
        >>> from LiuXin_alpha.core.program_endpoints import rows
        >>> rows.install_queries(implementation, runtime)  # doctest: +SKIP
    """

    def admin_relation_link(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Resolve both raw endpoint rows, delegate linking to the database, and reconcile.

        See :func:`LiuXin_alpha.core.program_services.row_admin.admin_relation_link`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.admin_relation_link(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying raw database row lookup, linking, and reconciliation.
        :param command: Command with table/row_id, related_table/related_row_id, and optional priority, type, and Mapping extra.
        :return: Reconciled endpoint identifiers and linked=True after successful delegation.
        :raises CoreDispatchError: If either endpoint is absent or request validation fails.
        """
        ...

    def admin_relation_unlink(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Require both raw endpoint rows and delegate their unlinking before reconciliation.

        See :func:`LiuXin_alpha.core.program_services.row_admin.admin_relation_unlink`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.admin_relation_unlink(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying database row lookup, unlinking, and reconciliation.
        :param command: Command with table/row_id and related_table/related_row_id.
        :return: Reconciled endpoint identifiers and unlinked=True after successful delegation.
        :raises CoreDispatchError: If either endpoint is absent or request validation fails.
        """
        ...

    def admin_row_create(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Create a row through its Catalog owner and reconcile read-side state.

        See :func:`LiuXin_alpha.core.program_services.row_admin.admin_row_create`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.admin_row_create(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing the database, ID introspection, and reconciliation.
        :param command: Command with table text and Mapping values for Row.from_idless_row_dict.
        :return: Reconciled table and newly created row record.
        """
        ...

    def admin_row_delete(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Delete through the semantic repository when Catalog owns the table.

        See :func:`LiuXin_alpha.core.program_services.row_admin.admin_row_delete`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.admin_row_delete(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing library deletion and post-write reconciliation.
        :param command: Command with required table and integer row_id.
        :return: Reconciled identifiers and the library result as deleted, without coercion.
        """
        ...

    def admin_row_delete_impact(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Ask the library to describe a raw row deletion's impact without deleting it.

        See :func:`LiuXin_alpha.core.program_services.row_admin.admin_row_delete_impact`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.admin_row_delete_impact(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose library supports deletion-impact inspection.
        :param query: Query containing table, row_id, and optional sample_limit.
        :return: Shallow dictionary copy of the library's impact report.
        """
        ...

    def admin_row_update(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Update through the semantic repository when Catalog owns the table.

        See :func:`LiuXin_alpha.core.program_services.row_admin.admin_row_update`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.admin_row_update(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime whose library updates raw row fields.
        :param command: Command with table, row_id, and Mapping updates.
        :return: Reconciled table/row_id and a record wrapping the library's update result.
        """
        ...

    def relations_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        List related rows and optionally raw link rows for one read-source row.

        See :func:`LiuXin_alpha.core.program_services.rows.relations_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.relations_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime supplying row/relation reads and record projection.
        :param query: Query with table, row_id, related_table, optional type_filter, and boolean include_link_rows.
        :return: records, link_records, complete=True, and a source label when the primary row exists.
        """
        ...

    def rows_get(self, runtime: CoreRuntime, query: CoreQuery) -> Mapping[str, object]:
        """
        Read one row through the selected read source and project it, treating None as ordinary absence.

        See :func:`LiuXin_alpha.core.program_services.rows.rows_get`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.rows_get(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing read-source row lookup, schema introspection, and optional cache identity.
        :param query: Query with required table text and integer row_id, excluding bool.
        :return: record (possibly None), complete=True, and cache/database source label.
        """
        ...

    def rows_query(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Run a structured read without retrying failed cache queries in the database.

        See :func:`LiuXin_alpha.core.program_services.row_queries.rows_query`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.rows_query(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing the selected read source and database fallback primitives.
        :param query: Query carrying the structured payload accepted by _cache_query.
        :return: Records and query metadata, labelled cache or database according to the chosen execution path.
        :raises CoreDispatchError: If request validation fails, cache capability is unavailable, or its result type is invalid.
        """
        ...

    def schema_table(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Require a database-advertised table name and describe its columns and relationships.

        See :func:`LiuXin_alpha.core.program_services.rows.schema_table`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.schema_table(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime supplying the database's table names and schema methods.
        :param query: Query with required stripped, case-sensitive table text.
        :return: Single schema description including relationship introspection and advisory writability.
        :raises CoreDispatchError: If table text is absent/blank or not among advertised names.
        """
        ...

    def schema_tables(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Describe every database-advertised table in sorted name order without loading relationship metadata.

        See :func:`LiuXin_alpha.core.program_services.rows.schema_tables`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.schema_tables(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime supplying database table enumeration and schema introspection.
        :param query: Query envelope, ignored; no filters or include-relations option is consumed.
        :return: Ordered tables descriptions and count of enumerated names.
        """
        ...


class CatalogEntityHandlers(Protocol):
    """
    Require the Catalog entity, WEMI and metadata methods consumed by their endpoint provider.

    The implementations live in ``program_services.catalog_entities``,
    ``program_services.catalog_graph`` and ``program_services.catalog_writes``;
    field declarations belong to the provider.

    Example:
        >>> from LiuXin_alpha.core.program_endpoints import catalog_entities
        >>> catalog_entities.install_queries(implementation, runtime)  # doctest: +SKIP
    """

    def catalog_agent_create_organisation(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Create an Organisation Agent and optional parent relation, then read back and reconcile.

        See :func:`LiuXin_alpha.core.program_services.catalog_writes.catalog_agent_create_organisation`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_agent_create_organisation(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing Agent creation, required readback, and reconciliation.
        :param command: Command with data and optional details, parent_id, relation_type, relation_note, identifiers, language_ids, notes, and synopses.
        :return: Reconciled receipt with agent_id, Agent readback, and kind="organisation"; later failures do not roll back creation here.
        """
        ...

    def catalog_agent_create_person(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Create a Person Agent with optional details, identifiers, languages, and notes, then reconcile.

        See :func:`LiuXin_alpha.core.program_services.catalog_writes.catalog_agent_create_person`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_agent_create_person(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying the Agent repository and reconciliation services.
        :param command: Command with data and optional details, identifiers, language_ids, and notes.
        :return: Reconciled receipt with integer agent_id, required Agent readback, and kind="person".
        """
        ...

    def catalog_agent_resolve(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Resolve an Agent name and optional role using the Agent repository's matching policy.

        See :func:`LiuXin_alpha.core.program_services.catalog_graph.catalog_agent_resolve`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_agent_resolve(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose Catalog supplies the Agent repository.
        :param query: Query containing name and optional role.
        :return: Dictionary containing the repository's resolved agent value.
        """
        ...

    def catalog_annotations_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        List all Item annotations matching optional user and kind filters without paging.

        See :func:`LiuXin_alpha.core.program_services.catalog_graph.catalog_annotations_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_annotations_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime supplying the annotations repository.
        :param query: Query with required item_id and optional user_id/kind filters.
        :return: Filter values, materialized annotations, and the repository result's count.
        :raises CoreDispatchError: If IDs or the kind field fail adapter validation.
        """
        ...

    def catalog_bundle_get(self, runtime: CoreRuntime, query: CoreQuery) -> object:
        """
        Retrieve the Catalog bundle rooted at one Work, Expression, Manifestation, or Item.

        See :func:`LiuXin_alpha.core.program_services.catalog_graph.catalog_bundle_get`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_bundle_get(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose Catalog exposes WEMI bundle retrieval.
        :param query: Query with level and integer entity_id.
        :return: Retriever's bundle without an additional adapter projection.
        """
        ...

    def catalog_entity_create(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Create an entity through its Catalog repository, read it back, and reconcile read-side state.

        See :func:`LiuXin_alpha.core.program_services.catalog_entities.catalog_entity_create`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_entity_create(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying repository creation and service reconciliation.
        :param command: Command with allowlisted repository name and Mapping data.
        :return: Reconciled receipt containing repository name, integer entity_id, and required entity readback.
        """
        ...

    def catalog_entity_delete(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Require an entity before repository deletion and retain that pre-delete value in the receipt.

        See :func:`LiuXin_alpha.core.program_services.catalog_entities.catalog_entity_delete`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_entity_delete(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing required entity lookup, deletion, and reconciliation.
        :param command: Command identifying an allowlisted repository and entity_id,
            with an optional boolean ``detach``.
        :return: Reconciled receipt containing repository, entity_id, and the pre-delete entity as deleted.
        :raises CoreDispatchError: ``detach`` is present but not a boolean.
        :raises CatalogInUseError: The entity is linked and ``detach`` is not true.
        """
        ...

    def catalog_entity_get(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Retrieve one entity through an allowlisted Catalog repository's optional get operation.

        See :func:`LiuXin_alpha.core.program_services.catalog_entities.catalog_entity_get`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_entity_get(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime supplying the Catalog repository registry.
        :param query: Query with repository name and required integer entity_id.
        :return: Repository label and the entity value returned by get, possibly None.
        """
        ...

    def catalog_entity_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Request a repository-ordered entity page and materialize the returned iterable.

        See :func:`LiuXin_alpha.core.program_services.catalog_entities.catalog_entity_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_entity_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing the selected Catalog repository.
        :param query: Query with repository and optional limit/offset fields.
        :return: Repository name, entities list, and the bounds passed to list.
        """
        ...

    def catalog_entity_match_or_create(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Reuse or create a candidate according to repository policy, then read back and reconcile.

        See :func:`LiuXin_alpha.core.program_services.catalog_entities.catalog_entity_match_or_create`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_entity_match_or_create(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing matching repositories and post-operation reconciliation.
        :param command: Command with repository, candidate, optional source/hints, and parent_id when scoped.
        :return: Reconciled repository/entity_id/entity receipt without a creation-status claim.
        """
        ...

    def catalog_entity_update(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Apply a repository-defined entity update, read the resulting entity, and reconcile.

        See :func:`LiuXin_alpha.core.program_services.catalog_entities.catalog_entity_update`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_entity_update(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime exposing the selected Catalog repository and reconciliation.
        :param command: Command with repository, entity_id, and Mapping data describing the update.
        :return: Reconciled repository/entity_id/entity receipt built from post-update readback.
        """
        ...

    def catalog_field_write(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Forward a multi-value field write to the cache-aware facade or uncached Catalog.

        See :func:`LiuXin_alpha.core.program_services.catalog_writes.catalog_field_write`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_field_write(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying the selected field writer and cache-configuration flag.
        :param command: Command with src_table, dst_column, optional args/kwargs, force_refresh, and destination_owned.
        :return: Writer result and cache configured/reconciled flags; backend failures propagate.
        """
        ...

    def catalog_field_write_one(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Forward one source/destination field pair to the selected cache-aware or Catalog writer.

        See :func:`LiuXin_alpha.core.program_services.catalog_writes.catalog_field_write_one`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_field_write_one(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying the selected field-write facade.
        :param command: Command with src_table, dst_column, dst_value, and optional src_id, kwargs, force_refresh, and destination_owned.
        :return: write_one result and cache configured/reconciled routing flags.
        :raises CoreDispatchError: If dst_value is absent or request text/kwargs validation fails.
        :raises CatalogNotFoundError: If the source row is gone.
        """
        ...

    def catalog_graph_get(self, runtime: CoreRuntime, query: CoreQuery) -> object:
        """
        Request a Work-rooted graph with independently supplied descendant limits.

        See :func:`LiuXin_alpha.core.program_services.catalog_graph.catalog_graph_get`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_graph_get(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing Catalog graph retrieval.
        :param query: Query with work_id and optional max_expressions, max_manifestations, and max_items.
        :return: Graph returned by retrieval.graph.for_work, unchanged.
        :raises AssertionError: If a limit is explicitly None while assertions are enabled.
        """
        ...

    def catalog_item_summary(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Copy the Catalog's Item-summary projection into a plain dictionary.

        See :func:`LiuXin_alpha.core.program_services.catalog_graph.catalog_item_summary`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_item_summary(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime exposing Catalog retrieval projections.
        :param query: Query containing a required integer item_id.
        :return: Shallow Item summary with projection-defined fields and nested values.
        """
        ...

    def catalog_match(self, runtime: CoreRuntime, query: CoreQuery) -> object:
        """
        Obtain a repository's explained candidate-match decision without invoking creation.

        See :func:`LiuXin_alpha.core.program_services.catalog_entities.catalog_match`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_match(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime supplying the matchable Catalog repository.
        :param query: Query with repository, Mapping candidate, optional source/hints, and scope-dependent parent_id.
        :return: Repository's matching decision, including its evidence and ambiguity information.
        """
        ...

    def catalog_metadata_attach(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Attach metadata through the WEMI writer and reconcile after the call returns.

        See :func:`LiuXin_alpha.core.program_services.catalog_writes.catalog_metadata_attach`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_metadata_attach(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime exposing the semantic metadata writer and reconciliation.
        :param command: Command with WEMI level, entity_id, and Mapping data to attach.
        :return: Reconciled level/entity_id receipt with attached=True after successful delegation.
        """
        ...

    def catalog_metadata_merge(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Preview or apply a WEMI merge through the shared Catalog repair policy.

        See :func:`LiuXin_alpha.core.program_services.catalog_writes.catalog_metadata_merge`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_metadata_merge(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime whose Catalog supplies the shared merge owner.
        :param command: Level, source/target IDs, decisions and preview/apply controls.
        :return: Complete preview or committed receipt, including conflicts and attribution.
        """
        ...

    def catalog_metadata_replace(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Replace metadata according to the WEMI writer's field policy, then reconcile.

        See :func:`LiuXin_alpha.core.program_services.catalog_writes.catalog_metadata_replace`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_metadata_replace(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying semantic metadata replacement and reconciliation.
        :param command: Command with WEMI level, entity_id, and Mapping replacement data.
        :return: Reconciled level/entity_id receipt with replaced=True after the writer returns.
        """
        ...

    def catalog_wemi_create(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Delegate creation of a WEMI stack to the semantic writer and reconcile its assigned IDs.

        See :func:`LiuXin_alpha.core.program_services.catalog_writes.catalog_wemi_create`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_wemi_create(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime exposing the Catalog's semantic WEMI writer.
        :param command: Command with work, expression, manifestation, optional items, origin, and work_id.
        :return: Reconciled integer work_id/expression_id/manifestation_id and list of integer item_ids.
        """
        ...

    def catalog_wemi_link(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Link two WEMI entities using semantic writer policy and reconcile its receipt.

        See :func:`LiuXin_alpha.core.program_services.catalog_writes.catalog_wemi_link`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_wemi_link(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime supplying semantic relationship mutation and reconciliation.
        :param command: Command with parent_level/parent_id, child_level/child_id, and optional primary, priority, and origin.
        :return: Shallow copy of the writer's link receipt passed through service reconciliation.
        """
        ...

    def catalog_wemi_unlink(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Request semantic WEMI unlinking and reconcile the writer's unmodified outcome value.

        See :func:`LiuXin_alpha.core.program_services.catalog_writes.catalog_wemi_unlink`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.catalog_wemi_unlink(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing semantic relationship removal and reconciliation.
        :param command: Command specifying parent_level/parent_id and child_level/child_id.
        :return: Reconciled endpoint identifiers and writer result as unlinked, without boolean coercion.
        """
        ...

    def metadata_get(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Hydrate Item metadata and expose its mapping with optional related and legacy fields.

        See :func:`LiuXin_alpha.core.program_services.catalog_graph.metadata_get`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.metadata_get(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose selected read source supplies WEMI metadata.
        :param query: Query with item_id and optional include_related/include_legacy switches.
        :return: Shallow dictionary copy of the metadata container's selected mapping.
        """
        ...

    def metadata_opf_export(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Hydrate an Item and serialize its metadata to OPF bytes without writing a file.

        See :func:`LiuXin_alpha.core.program_services.catalog_graph.metadata_opf_export`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.metadata_opf_export(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing the metadata hydration read source.
        :param query: Query with item_id and optional default_lang for OPF serialization.
        :return: Item ID and serialized OPF content; hydration/serialization errors propagate.
        """
        ...


class StorageFileHandlers(Protocol):
    """
    Require the Store and stored-file methods consumed by their endpoint provider.

    The implementations live in ``program_services.storage_files``; field
    declarations belong to the provider.

    Example:
        >>> from LiuXin_alpha.core.program_endpoints import storage_files
        >>> storage_files.install_queries(implementation, runtime)  # doctest: +SKIP
    """

    def storage_file_delete(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Delete a managed replica through the library and report whether bytes or registration were removed.

        See :func:`LiuXin_alpha.core.program_services.storage_files.storage_file_delete`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_file_delete(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime whose library owns managed replica deletion policy.
        :param command: Command containing a required integer replica_id.
        :return: Replica ID, combined deleted flag, and the library's detailed deletion report.
        """
        ...

    def storage_file_locate(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Locate one managed Asset with an optional Store preference and describe its selected location.

        See :func:`LiuXin_alpha.core.program_services.storage_files.storage_file_locate`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_file_locate(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose library resolves managed Assets and Store preferences.
        :param query: Query with required asset_id and optional store_uuid selector.
        :return: Dictionary containing the selected location's labels and best-effort stat fields.
        """
        ...

    def storage_file_put(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Decode strict base64 content, add a managed file, and report its resolved replica and location.

        See :func:`LiuXin_alpha.core.program_services.storage_files.storage_file_put`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_file_put(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing library file addition and storage replica resolution.
        :param command: Command with content_base64 and optional metadata, store_uuid, name, original_name, and media_type.
        :return: Created asset value, selected replica_id, best-effort location, and decoded content size in bytes.
        :raises CoreDispatchError: If base64, metadata, or Store selector validation fails.
        """
        ...

    def storage_file_read(self, runtime: CoreRuntime, query: CoreQuery) -> object:
        """
        Locate a managed Asset and read at most one MiB of complete content.

        See :func:`LiuXin_alpha.core.program_services.storage_files.storage_file_read`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_file_read(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing library location and content-reading operations.
        :param query: Query with asset_id and optional UUID/exact-name store_uuid preference.
        :return: Best-effort location record and the library's read_file content value.
        """
        ...

    def storage_files_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Return one page of the managed files, in Asset ID order.

        See :func:`LiuXin_alpha.core.program_services.storage_files.storage_files_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_files_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose library provides page_files().
        :param query: Query carrying optional limit and offset page bounds.
        :return: Raw file/asset values in files, pre-page total_count, limit, and offset.
        """
        ...

    def storage_refresh(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Rebuild or extend library storage registration according to truth-tested refresh switches.

        See :func:`LiuXin_alpha.core.program_services.storage_files.storage_refresh`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_refresh(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime whose library owns Store discovery and refresh lifecycle.
        :param command: Command with optional startup_on_add, include_offline, clear_existing, and strict switches.
        :return: Library refresh report and refreshed=True after successful delegation.
        """
        ...

    def storage_store_save(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Save a Store row through the library and reconcile the returned administrative receipt.

        See :func:`LiuXin_alpha.core.program_services.storage_files.storage_store_save`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_store_save(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime exposing Store-row persistence and read-side reconciliation.
        :param command: Command containing a required Mapping store payload.
        :return: Reconciled receipt containing the library's saved Store-row value.
        """
        ...

    def storage_stores_list(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Describe all library Stores in iteration order, optionally refreshing each status.

        See :func:`LiuXin_alpha.core.program_services.storage_files.storage_stores_list`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.storage_stores_list(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose library enumerates configured Stores.
        :param query: Query with optional truth-tested refresh switch, defaulting to False.
        :return: Store description list and its count after all descriptions succeed.
        """
        ...


class CacheHandlers(Protocol):
    """
    Require the cache and read-source methods consumed by their endpoint provider.

    The implementations live in ``program_services.cache``; field
    declarations belong to the provider.

    Example:
        >>> from LiuXin_alpha.core.program_endpoints import cache
        >>> cache.install_queries(implementation, runtime)  # doctest: +SKIP
    """

    def cache_reload(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Reload the configured cache and then describe its current service status.

        See :func:`LiuXin_alpha.core.program_services.cache.cache_reload`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.cache_reload(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime providing the optional cache and composed service description.
        :param command: Unused command envelope; no payload fields are consumed.
        :return: Shallow cache-description dictionary after reload returns.
        :raises CoreDispatchError: If no cache is configured.
        """
        ...

    def cache_status(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Return the cache section of the composed services' description without reloading the cache.

        See :func:`LiuXin_alpha.core.program_services.cache.cache_status`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.cache_status(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose services supply the description mapping.
        :param query: Unused query envelope; no payload fields are consumed.
        :return: Shallow cache-description dictionary, including unconfigured-cache status.
        """
        ...

    def read_source_refresh(
        self, runtime: CoreRuntime, command: CoreCommand
    ) -> Mapping[str, object]:
        """
        Ask services to refresh the selected read source and report its resulting type name.

        See :func:`LiuXin_alpha.core.program_services.cache.read_source_refresh`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.read_source_refresh(runtime, command)  # doctest: +SKIP


        :param runtime: Runtime whose services own read-source refresh and selection.
        :param command: Unused command envelope; refresh accepts no payload options here.
        :return: Boolean refreshed outcome and the current read source's class name.
        """
        ...


class BrowseHandlers(Protocol):
    """
    Require the browse and acquisition methods consumed by their endpoint provider.

    The implementations live in ``program_services.browse`` and
    ``program_services.acquisition``; field declarations belong to the provider.

    Example:
        >>> from LiuXin_alpha.core.program_endpoints import browse
        >>> browse.install_queries(implementation, runtime)  # doctest: +SKIP
    """

    def acquisition_cover(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        List directly related image rows as cover candidates with MIME and acquisition-resolution hints.

        See :func:`LiuXin_alpha.core.program_services.acquisition.acquisition_cover`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.acquisition_cover(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing Work/image relationships and stored-location resolution.
        :param query: Query with required integer work_id.
        :return: work_id and cover candidate dictionaries containing image ID, display name, MIME, and resolution.
        """
        ...

    def acquisition_formats(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        List a Work's legacy files and managed Replicas, adding a current resolution hint for each resource.

        See :func:`LiuXin_alpha.core.program_services.acquisition.acquisition_formats`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.acquisition_formats(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime supplying Work/file relationships, managed resource rows, and Store/path resolution.
        :param query: Query with required integer work_id.
        :return: work_id and ordered format dictionaries augmented in place with resolution hints or None.
        """
        ...

    def acquisition_read(self, runtime: CoreRuntime, query: CoreQuery) -> object:
        """
        Resolve one resource and, when marked readable, load its entire content for outer Core wire encoding.

        See :func:`LiuXin_alpha.core.program_services.acquisition.acquisition_read`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.acquisition_read(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing resource resolution and whole-byte acquisition reads.
        :param query: Query with normalized supported kind and required integer id.
        :return: Resource resolution plus raw bytes content, or that read left for dispatch to finish outside the command lock.
        :raises CoreDispatchError: For missing/unknown resources, unreadable resolution, or exhausted acquisition read paths.
        """
        ...

    def acquisition_read_range(self, runtime: CoreRuntime, query: CoreQuery) -> object:
        """
        Read one bounded byte range of a resolved acquisition resource.

        See :func:`LiuXin_alpha.core.program_services.acquisition.acquisition_read_range`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.acquisition_read_range(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime resolving the resource and holding the content-reader slots.
        :param query: Query with kind and id, and optional offset, length (default 1 MiB) and if_version.
        :return: The resolved resource plus the chunk receipt from ``acquisition_ranges.read_range``.
        :raises CoreDispatchError: If the resource is unknown, needs a redirect, or every reader is busy.
        """
        ...

    def acquisition_resolve(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Normalize kind/ID, require the resource row, and return its redirect/Core/unavailable delivery hint.

        See :func:`LiuXin_alpha.core.program_services.acquisition.acquisition_resolve`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.acquisition_resolve(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing resource-row lookup and Store/local-path resolution.
        :param query: Query with kind (legacy-file/image/replica, stripped/lowercased) and required integer id.
        :return: Resource identity/name and delivery/readable fields, plus location or Store/key details when applicable.
        :raises CoreDispatchError: For unknown kinds or acquisition_not_found when the row/lookup capability is absent.
        """
        ...

    def browse_categories(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Return category counts and their authoritative entity-table selections.

        See :func:`LiuXin_alpha.core.program_services.browse.browse_categories`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.browse_categories(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime whose read source supplies the category tables and counts.
        :param query: Query with an optional category name selecting one category.
        :return: Category counts with each category's authoritative entity-table selection.
        """
        ...

    def browse_category_items(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Page Works or category entities, each entity with its number of Works.

        See :func:`LiuXin_alpha.core.program_services.browse.browse_category_items`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.browse_category_items(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing full category/Work reads, relationship counts, and summary projection.
        :param query: Query with required category (all/newest/authors/tags/series), optional limit/offset/sort, boolean ascending, and optional case-insensitive text label filter.
        :return: Category, paged records, full projected total_count, normalized pagination, and end-of-result complete flag.
        :raises CoreDispatchError: If the stripped/lowercased category token is unknown; conversion/backend failures may also propagate.
        """
        ...

    def browse_work(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Project one Work with nonempty related-table rows, associated Item IDs, and unresolved file/Replica listings.

        See :func:`LiuXin_alpha.core.program_services.browse.browse_work`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.browse_work(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing Work lookup, relationship introspection, and legacy/managed file metadata.
        :param query: Query with required integer work_id, excluding None/bool.
        :return: work=None alone for absence; otherwise work summary, related mapping, sorted Item IDs, and format listings.
        """
        ...

    def browse_works(
        self, runtime: CoreRuntime, query: CoreQuery
    ) -> Mapping[str, object]:
        """
        Page Work summaries selected by category identity and raw-row text, then sorted by title or numeric ID.

        See :func:`LiuXin_alpha.core.program_services.browse.browse_works`
        for the maintained implementation's validation and failure boundaries.

        Example:
            >>> result = handler.browse_works(runtime, query)  # doctest: +SKIP


        :param runtime: Runtime providing Work/category reads, relationship lookup, and summary projection.
        :param query: Query with optional category/category_id/text/sort/ascending and int-coerced limit/offset (defaults 100/0, clamped to 0..1,000/nonnegative).
        :return: Paged Work records, full post-text-filter count, pagination values, and end-of-result complete flag.
        :raises CoreDispatchError: For unknown category or invalid required entity ID; lower-level read/conversion errors propagate.
        """
        ...


class ProgramEndpointHandlers(
    PluginPreferenceHandlers,
    PluginHandlers,
    ProviderHandlers,
    NativeFieldHandlers,
    BackupMaintenanceHandlers,
    CatalogSearchHandlers,
    ContentWorkflowsHandlers,
    DatabaseSchemaHandlers,
    StorageHandlers,
    SystemJobsHandlers,
    DatabaseSemanticsHandlers,
    StorageGraphHandlers,
    RowHandlers,
    CatalogEntityHandlers,
    StorageFileHandlers,
    CacheHandlers,
    BrowseHandlers,
    Protocol,
):
    """
    Combine all endpoint-family handler requirements for type-checked program installation.

    A complete CoreProgramAPI satisfies this structural contract. Inheritance
    collects the named methods without adding registration, request validation,
    workflow state, or runtime protocol checks.

    Example:
        >>> from LiuXin_alpha.core.program_endpoints import install_program_endpoints
        >>> install_program_endpoints(implementation, runtime)  # doctest: +SKIP
    """

#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
VENV_DIR="${REPO_ROOT}/.venv"
VENV_PYTHON="${VENV_DIR}/bin/python"
PYTHON_BIN="${PYTHON_BIN:-python3}"
CREATE_VENV=0
RECREATE_VENV=0
INSTALL=0
DRY_RUN=0
RUN_BASEDPYRIGHT=1
RUN_MYPY=1
TOOL_ARGS=()

usage() {
    cat <<'EOF'
Usage: scripts/run_type_checks.sh [options] [-- <tool args>]

Run the repo's modern formatting, lint, architecture, and typing quality gates.

Options:
  --basedpyright          Run only basedpyright
  --mypy                  Run only mypy
  --all                   Run both basedpyright and mypy (default)
  --create-venv           Create/reuse .venv via scripts/create_venv.sh first
  --new-venv              Recreate .venv via scripts/create_venv.sh first
  --python <path>         Python interpreter for --create-venv/--new-venv
  --install               Install/update the typing extra before checking
  --skip-install          Compatibility alias for the offline default
  --dry-run               Print commands without executing them
  -h, --help              Show this help

Extra tool args after "--" are allowed only when a single checker is selected.

Examples:
  scripts/run_type_checks.sh
  scripts/run_type_checks.sh --create-venv
  scripts/run_type_checks.sh --install
  scripts/run_type_checks.sh --basedpyright -- --verbose
  scripts/run_type_checks.sh --mypy -- --show-traceback
EOF
}

print_cmd() {
    printf '%q ' "$@"
    printf '\n'
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --basedpyright)
            RUN_BASEDPYRIGHT=1
            RUN_MYPY=0
            shift
            ;;
        --mypy)
            RUN_BASEDPYRIGHT=0
            RUN_MYPY=1
            shift
            ;;
        --all)
            RUN_BASEDPYRIGHT=1
            RUN_MYPY=1
            shift
            ;;
        --create-venv)
            CREATE_VENV=1
            shift
            ;;
        --new-venv)
            CREATE_VENV=1
            RECREATE_VENV=1
            shift
            ;;
        --python)
            if [[ $# -lt 2 ]]; then
                echo "Missing value for $1" >&2
                usage >&2
                exit 2
            fi
            PYTHON_BIN="$2"
            shift 2
            ;;
        --skip-install)
            INSTALL=0
            shift
            ;;
        --install)
            INSTALL=1
            shift
            ;;
        --dry-run)
            DRY_RUN=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        --)
            shift
            TOOL_ARGS=("$@")
            break
            ;;
        *)
            echo "Unknown argument: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

if [[ ${RUN_BASEDPYRIGHT} -eq 1 && ${RUN_MYPY} -eq 1 && ${#TOOL_ARGS[@]} -gt 0 ]]; then
    echo 'Extra tool args require selecting exactly one checker with --basedpyright or --mypy.' >&2
    exit 2
fi

CREATE_VENV_CMD=("bash" "${SCRIPT_DIR}/create_venv.sh" "--python" "${PYTHON_BIN}" "--extras" "typing")
if [[ ${RECREATE_VENV} -eq 1 ]]; then
    CREATE_VENV_CMD+=("--recreate")
fi

PIP_INSTALL_CMD=("${VENV_PYTHON}" -m pip install -e ".[typing]")
BASEDPYRIGHT_CMD=("${VENV_DIR}/bin/basedpyright")
MYPY_CMD=("${VENV_DIR}/bin/mypy")
RUFF_CMD=(
    "${VENV_DIR}/bin/ruff"
    "check"
    "scripts/run_core_long_tests.py"
    "scripts/run_core_torture_tests.py"
    "src/LiuXin_alpha/core/acquisition_ranges.py"
    "src/LiuXin_alpha/core/command_recovery.py"
    "src/LiuXin_alpha/core/content.py"
    "src/LiuXin_alpha/core/event_delivery.py"
    "src/LiuXin_alpha/core/execution_bounds.py"
    "src/LiuXin_alpha/core/program_services/storage_recreation.py"
    "src/LiuXin_alpha/core/submissions.py"
    "src/LiuXin_alpha/core/transport/bounds.py"
    "src/LiuXin_alpha/core/transport/encoding.py"
    "tests/core/test_concurrency_torture.py"
    "tests/core/test_shared_core_progress.py"
    "src/LiuXin_alpha/core/job_waits.py"
    "tests/core/test_response_encoding.py"
    "src/LiuXin_alpha/core/workflow_context.py"
    "src/LiuXin_alpha/core/workflow_delivery.py"
    "src/LiuXin_alpha/core/workflow_operations.py"
    "src/LiuXin_alpha/databases/command_journal.py"
    "src/LiuXin_alpha/databases/command_outbox.py"
    "src/LiuXin_alpha/databases/entity_sources.py"
    "src/LiuXin_alpha/databases/database_driver_plugins/PostgreSQL/language_upgrade.py"
    "src/LiuXin_alpha/databases/language_constants.py"
    "src/LiuXin_alpha/file_formats/conversion/publication.py"
    "src/LiuXin_alpha/ingest/native_disk.py"
    "src/LiuXin_alpha/jobs/execution_guard.py"
    "src/LiuXin_alpha/jobs/recovery.py"
    "src/LiuXin_alpha/storage/backup/recovery.py"
    "src/LiuXin_alpha/storage/operation_context.py"
    "src/LiuXin_alpha/storage/workflows/recreation.py"
    "tests/core/test_acquisition_ranges.py"
    "tests/core/test_command_recovery.py"
    "tests/core/test_command_recovery_postgres_live.py"
    "tests/core/test_command_recovery_processes.py"
    "tests/core/test_event_delivery.py"
    "tests/core/test_event_recovery.py"
    "tests/core/test_legacy_read_bounds.py"
    "tests/core/test_native_disk_completion.py"
    "tests/core/test_observed_commands.py"
    "tests/core/test_resource_bounds.py"
    "tests/core/test_runtime_load_long.py"
    "tests/core/test_workflow_delivery.py"
    "tests/core/test_workflow_operations.py"
    "tests/databases/test_bulk_read_transaction.py"
    "tests/databases/test_language_upgrade.py"
    "tests/jobs/test_execution_deadlines.py"
    "tests/jobs/test_guarded_recovery.py"
    "tests/jobs/test_history_pages.py"
    "tests/storage/backup/test_backup_recovery_proof.py"
    "tests/storage/test_operation_cancellation.py"
    "tests/storage/workflows/test_recreation.py"
    "src/LiuXin_alpha/databases/providers.py"
    "tests/databases/test_database_providers.py"
    "src/LiuXin_alpha/core/store_registration.py"
    "src/LiuXin_alpha/surfaces/cli/store_registration.py"
    "tests/core/test_store_registration.py"
    "tests/surfaces/test_cli_store_registration.py"
    "src/LiuXin_alpha/caches/cache_plugins/database_backed/query_view.py"
    "tests/databases/caches/test_live_query_capture.py"
    "src/LiuXin_alpha/catalog/api/metadata_access.py"
    "src/LiuXin_alpha/catalog/api/metadata_search.py"
    "src/LiuXin_alpha/catalog/search/metadata_requests.py"
    "src/LiuXin_alpha/caches/metadata"
    "tests/databases/caches/test_metadata_search.py"
    "src/LiuXin_alpha/catalog/api/metadata_payloads.py"
    "src/LiuXin_alpha/catalog/api/metadata_results.py"
    "src/LiuXin_alpha/catalog/api/metadata_revisions.py"
    "src/LiuXin_alpha/catalog/api/metadata_shared.py"
    "src/LiuXin_alpha/catalog/api/metadata_shared_values.py"
    "src/LiuXin_alpha/catalog/api/metadata_trees.py"
    "src/LiuXin_alpha/catalog/api/metadata_relationships.py"
    "src/LiuXin_alpha/catalog/record_queries.py"
    "src/LiuXin_alpha/catalog/api/repositories/hierarchy.py"
    "src/LiuXin_alpha/catalog/hierarchy.py"
    "src/LiuXin_alpha/catalog/repositories/hierarchy.py"
    "src/LiuXin_alpha/catalog/api/metadata_fields.py"
    "src/LiuXin_alpha/catalog/metadata_revisions.py"
    "src/LiuXin_alpha/core/program_services/native_metadata"
    "tests/core/test_contract_corrections.py"
    "tests/core/test_configuration_scope.py"
    "tests/core/test_configuration_connections.py"
    "tests/core/test_configuration_workers.py"
    "tests/core/test_native_metadata_completion.py"
    "tests/core/test_native_metadata_shared_boundary.py"
    "tests/core/test_native_metadata_validation.py"
    "tests/core/test_native_metadata_atomicity.py"
    "tests/core/test_native_metadata_postgres_live.py"
    "src/LiuXin_alpha/caches/read_cache.py"
    "tests/databases/caches/test_refresh_schema_scope.py"
    "tests/databases/caches/test_refresh_schema_scope_postgres_live.py"
    "tests/databases/caches/test_metadata_extensions.py"
    "tests/databases/caches/test_metadata_core_records.py"
    "tests/databases/caches/test_metadata_trees.py"
    "tests/databases/caches/test_metadata_ergonomics.py"
    "tests/databases/caches/test_metadata_ergonomics_long.py"
    "tests/databases/caches/test_metadata_ergonomics_postgres_live.py"
    "tests/databases/caches/test_metadata_trees_long.py"
    "tests/databases/caches/test_metadata_workflow.py"
    "tests/databases/caches/test_metadata_extensions_postgres_live.py"
    "tests/databases/caches/test_metadata_api.py"
    "src/LiuXin_alpha/caches/cache_plugins/registry.py"
    "src/LiuXin_alpha/catalog/write/column_update.py"
    "tests/databases/caches/test_small_invalidation.py"
    "tests/databases/caches/test_membership_mutations.py"
    "tests/databases/caches/test_cache_registry_lifecycle.py"
    "tests/databases/caches/test_write_route_recovery.py"
    "tests/databases/caches/test_writer_lifecycle.py"
    "src/LiuXin_alpha/databases/database_driver_plugins/PostgreSQL/catalog_upgrade.py"
    "scripts/upgrade_postgres_catalog.py"
    "scripts/benchmark_metadata_workflows.py"
    "tests/databases/test_catalog_upgrade_postgres_live.py"
    "tests/databases/caches/test_writer_transactions.py"
    "scripts/benchmark_cache_invalidation.py"
    "src/LiuXin_alpha/caches/query.py"
    "tests/databases/caches/test_query_paging.py"
    "scripts/benchmark_cache_paging.py"
    "src/LiuXin_alpha/caches/predicates.py"
    "src/LiuXin_alpha/caches/projection.py"
    "src/LiuXin_alpha/caches/query_contracts.py"
    "src/LiuXin_alpha/catalog/compatibility/search_projection.py"
    "src/LiuXin_alpha/utils/calibre_compat/caches/search/adapter.py"
    "src/LiuXin_alpha/utils/calibre_compat/caches/search/formatter_support.py"
    "src/LiuXin_alpha/utils/calibre_compat/caches/search/upstream.py"
    "src/LiuXin_alpha/utils/calibre_compat/caches/search/upstream_parser.py"
    "src/LiuXin_alpha/utils/calibre_compat/caches/search/upstream_formatter.py"
    "src/LiuXin_alpha/utils/calibre_compat/caches/search/upstream_functions.py"
    "src/LiuXin_alpha/utils/calibre_compat/caches/search/upstream_support.py"
    "tests/databases/caches/test_predicate_queries.py"
    "tests/databases/caches/test_calibre_search_adapter.py"
    "tests/catalog/test_cache_search_execution.py"
    "tests/catalog/test_cache_search_differential.py"
    "tests/databases/caches/test_search_stress.py"
    "tests/databases/caches/test_calibre_search_stress.py"
    "tests/databases/caches/test_search_differential_postgres_live.py"
    "scripts/benchmark_metadata_search_matrix.py"
    "scripts/benchmark_schema_discovery.py"
    "scripts/run_cache_long_tests.py"
    "tests/support/cache_long_runs.py"
    "tests/databases/caches/test_search_long.py"
    "tests/databases/caches/test_search_long_database.py"
    "tests/scripts/test_cache_long_runner.py"
    "tests/databases/test_schema_discovery_postgres_live.py"
    "src/LiuXin_alpha/catalog/custom_fields.py"
    "src/LiuXin_alpha/caches/custom_fields.py"
    "src/LiuXin_alpha/caches/field_metadata.py"
    "tests/databases/caches/test_native_field_metadata.py"
    "tests/databases/caches/test_compatibility_boundary.py"
    "src/LiuXin_alpha/databases/transaction_participants.py"
    "src/LiuXin_alpha/utils/calibre_compat/custom_columns"
    "src/LiuXin_alpha/databases/custom_columns/native_api.py"
    "src/LiuXin_alpha/databases/custom_columns/native_dependencies.py"
    "src/LiuXin_alpha/databases/custom_columns/native_migrations.py"
    "src/LiuXin_alpha/databases/custom_columns/native_queries.py"
    "src/LiuXin_alpha/databases/custom_columns/native_repository.py"
    "src/LiuXin_alpha/databases/custom_columns/native_service.py"
    "src/LiuXin_alpha/databases/custom_columns/native_types.py"
    "src/LiuXin_alpha/databases/custom_columns/native_values.py"
    "tests/databases/test_native_custom_fields.py"
    "tests/databases/test_native_custom_fields_postgres_live.py"
    "tests/databases/test_custom_column_followup_repairs.py"
    "tests/databases/test_custom_column_followup_postgres_live.py"
    "tests/databases/test_custom_column_repairs.py"
    "tests/databases/test_custom_column_unification.py"
    "src/LiuXin_alpha/databases/database_driver_plugins/SQL/database_generator_frbr/database_generator.py"
    "src/LiuXin_alpha/databases/database_driver_plugins/SQL/database_generator_frbr/vocabulary.py"
    "src/LiuXin_alpha/databases/database_driver_plugins/SQL/database_generator_frbr/sql_resources.py"
    "src/LiuXin_alpha/databases/database_driver_plugins/SQL/database_generator_frbr/link_plan.py"
    "src/LiuXin_alpha/databases/database_driver_plugins/SQL/link_columns.py"
    "src/LiuXin_alpha/databases/database/_driver_binding.py"
    "src/LiuXin_alpha/databases/database/_state.py"
    "tests/databases/test_database_facade_repairs.py"
    "tests/databases/test_database_facade_followup.py"
    "tests/databases/test_database_facade_followup_postgres_live.py"
    "tests/databases/test_database_driver_rebinding.py"
    "tests/databases/test_database_lifecycle_repairs.py"
    "tests/databases/test_database_lifecycle_repairs_postgres_live.py"
    "tests/databases/test_database_handle_shutdown.py"
    "tests/databases/test_database_handle_shutdown_postgres_live.py"
    "tests/databases/test_custom_field_identity_lifetimes.py"
    "tests/databases/test_custom_field_identity_lifetimes_postgres_live.py"
    "tests/databases/test_custom_field_writer_reservations_postgres_live.py"
    "tests/databases/test_database_facade_repairs_postgres_live.py"
    "tests/databases/test_frbr_build_plan.py"
    "tests/databases/test_frbr_generator_integrity.py"
    "src/LiuXin_alpha/databases/sql_statements.py"
    "src/LiuXin_alpha/databases/database_driver_plugins/SQL/databasedriver/write_result.py"
    "src/LiuXin_alpha/databases/database_driver_plugins/PostgreSQL/sql_tokens.py"
    "src/LiuXin_alpha/databases/database_driver_plugins/SQL/databasedriver/sqlite_files.py"
    "src/LiuXin_alpha/databases/database_driver_plugins/SQL/databasedriver/sqlite_dump.py"
    "tests/databases/test_driver_value_preservation.py"
    "tests/databases/test_driver_value_parity.py"
    "tests/databases/test_driver_plugin_sqlite_safety.py"
    "tests/databases/test_driver_plugin_sqlite_restore.py"
    "tests/databases/test_driver_plugin_postgres_safety.py"
    "tests/databases/test_driver_completion_boundaries.py"
    "src/LiuXin_alpha/databases/driver_wrapper"
    "src/LiuXin_alpha/databases/api/driver_wrapper_api"
    "src/LiuXin_alpha/databases/db_types/driver_types.py"
    "src/LiuXin_alpha/databases/db_types/backend_capabilities.py"
    "src/LiuXin_alpha/databases/db_types/query_observation.py"
    "src/LiuXin_alpha/databases/schema_readers.py"
    "src/LiuXin_alpha/databases/table_pages.py"
    "src/LiuXin_alpha/databases/view_reads.py"
    "src/LiuXin_alpha/databases/database_driver_plugins/SQL/databasedriver/physical_schema.py"
    "src/LiuXin_alpha/databases/database_driver_plugins/PostgreSQL/physical_schema.py"
    "tests/databases/test_driver_wrapper_boundaries.py"
    "tests/databases/test_driver_wrapper_features.py"
    "tests/databases/test_driver_wrapper_features_postgres_live.py"
    "tests/databases/test_physical_schema_sqlite.py"
    "tests/databases/test_driver_wrapper_review.py"
    "tests/databases/test_driver_wrapper_review_postgres_live.py"
    "src/LiuXin_alpha/databases/creation.py"
    "src/LiuXin_alpha/databases/preferences.py"
    "src/LiuXin_alpha/databases/schema_revision.py"
    "src/LiuXin_alpha/databases/sqlite_uri.py"
    "src/LiuXin_alpha/databases/rebuild_search_indexes.py"
    "tests/databases/test_database_rereview_contracts.py"
    "tests/databases/test_database_rereview_postgres_live.py"
    "src/LiuXin_alpha/databases/sqlite_values.py"
    "tests/databases/test_database_review_contracts.py"
    "tests/databases/test_database_review_concurrency.py"
    "tests/databases/test_database_review_postgres_live.py"
    "src/LiuXin_alpha/databases/transactions.py"
    "tests/databases/test_transaction_ownership.py"
    "tests/databases/test_transaction_ownership_postgres_live.py"
    "tests/core/test_transport_authorization.py"
    "tests/core/test_job_wait_dispatch.py"
    "tests/core/test_storage_record_ownership.py"
    "tests/core/test_storage_policy_ownership.py"
    "tests/core/test_storage_composite_ownership.py"
    "tests/storage/backup/test_frbr_index_ownership.py"
    "tests/core/test_durable_storage_audit.py"
    "src/LiuXin_alpha/core/durable_jobs.py"
    "src/LiuXin_alpha/core/storage_audit_jobs.py"
    "src/LiuXin_alpha/core/storage_policy_mutations.py"
    "src/LiuXin_alpha/core/storage_composite_mutations.py"
    "src/LiuXin_alpha/jobs/api.py"
    "src/LiuXin_alpha/jobs/models.py"
    "src/LiuXin_alpha/jobs/repository.py"
    "src/LiuXin_alpha/jobs/handler_api.py"
    "src/LiuXin_alpha/jobs/worker.py"
    "tests/jobs/test_durable_job_claims.py"
    "tests/jobs/test_job_submissions.py"
    "tests/jobs/test_jobs_repository.py"
    "tests/jobs/test_existing_drive_backup_job_handler.py"
    "tests/storage/test_deletion_policy.py"
    "tests/storage/test_deletion_policy_durable.py"
    "src/LiuXin_alpha/plugins/application.py"
    "src/LiuXin_alpha/plugins/loading.py"
    "tests/plugins/test_application_plugins.py"
    "tests/plugins/test_package_structure.py"
    "src/LiuXin_alpha/configuration.py"
    "src/LiuXin_alpha/configuration_defaults.py"
    "src/LiuXin_alpha/core/settings.py"
    "src/LiuXin_alpha/core/payloads.py"
    "src/LiuXin_alpha/core/connections.py"
    "src/LiuXin_alpha/metadata/ratings.py"
    "tests/metadata/test_rating_values.py"
    "tests/catalog/test_rating_validation.py"
    "src/LiuXin_alpha/catalog/retrieval/selection.py"
    "src/LiuXin_alpha/catalog/retrieval/bundles.py"
    "tests/catalog/retrieval/test_wemi_selection.py"
    "src/LiuXin_alpha/core/authorization.py"
    "src/LiuXin_alpha/core/readonly.py"
    "src/LiuXin_alpha/surfaces/terminal/browser.py"
    "src/LiuXin_alpha/surfaces/terminal/browser_components"
    "src/LiuXin_alpha/surfaces/terminal/windowed_ui.py"
    "src/LiuXin_alpha/surfaces/terminal/windowed_components"
    "tests/surfaces/test_terminal_component_ownership.py"
    "tests/surfaces/test_terminal_component_behavior.py"
    "src/LiuXin_alpha/surfaces/terminal/__init__.py"
    "src/LiuXin_alpha/surfaces/terminal/app.py"
    "src/LiuXin_alpha/surfaces/terminal/database_creation.py"
    "src/LiuXin_alpha/surfaces/terminal/presentation.py"
    "src/LiuXin_alpha/surfaces/terminal/commands/base.py"
    "src/LiuXin_alpha/surfaces/terminal/plugins/base.py"
    "tests/surfaces/test_terminal_dependency_contracts.py"
    "src/LiuXin_alpha/surfaces/cli/__init__.py"
    "src/LiuXin_alpha/surfaces/cli/app.py"
    "src/LiuXin_alpha/surfaces/cli/ingest_web.py"
    "src/LiuXin_alpha/surfaces/cli/completion.py"
    "src/LiuXin_alpha/surfaces/cli/parser_types.py"
    "src/LiuXin_alpha/surfaces/cli/parsers.py"
    "src/LiuXin_alpha/surfaces/cli/squashfs_commands.py"
    "src/LiuXin_alpha/surfaces/cli/squashfs_parsers.py"
    "tests/surfaces/test_cli_dependency_contracts.py"
    "src/LiuXin_alpha/surfaces/presentation.py"
    "src/LiuXin_alpha/surfaces/acquisition_types.py"
    "tests/surfaces/test_shared_surface_dependencies.py"
    "tests/surfaces/test_read_model_failure_contracts.py"
    "tests/surfaces/test_surface_read_errors.py"
    "tests/surfaces/test_read_model_transport_errors.py"
    "tests/databases/caches/test_writer_dependencies.py"
    "src/LiuXin_alpha/core/commands.py"
    "src/LiuXin_alpha/core/queries.py"
    "src/LiuXin_alpha/core/program_endpoints"
    "src/LiuXin_alpha/core/program_api.py"
    "src/LiuXin_alpha/core/program_services"
    "src/LiuXin_alpha/surfaces/cli/storage_commands"
    "src/LiuXin_alpha/ingest/mixed_application.py"
    "src/LiuXin_alpha/ingest/resource_monitor.py"
    "src/LiuXin_alpha/ingest/resource_probes.py"
    "src/LiuXin_alpha/ingest/source_mount.py"
    "src/LiuXin_alpha/ingest/web"
    "src/LiuXin_alpha/ingest/embedded_metadata"
    "src/LiuXin_alpha/ingest/provider_records.py"
    "src/LiuXin_alpha/surfaces/terminal/commands/ingest_metadata.py"
    "src/LiuXin_alpha/ingest/source_detection.py"
    "src/LiuXin_alpha/ingest/source_mount_paths.py"
    "src/LiuXin_alpha/ingest/source_loop.py"
    "src/LiuXin_alpha/ingest/source_filesystem_mount.py"
    "src/LiuXin_alpha/catalog/write/host_api.py"
    "src/LiuXin_alpha/catalog/api/metadata_tools_api/facades.py"
    "src/LiuXin_alpha/storage/storage_manager/manager.py"
    "src/LiuXin_alpha/storage/storage_manager/mixins"
    "scripts/check_modern_import_cycles.py"
    "scripts/check_layer_direction.py"
    "scripts/check_import_footprint.py"
    "scripts/check_internal_type_contracts.py"
    "scripts/run_format_checks.py"
    "tests/scripts/test_run_format_checks.py"
    "tests/scripts/test_internal_type_contracts.py"
    "tests/scripts/test_workflow_ownership.py"
    "tests/core/test_evacuation_workflow.py"
    "tests/core/test_program_workflow_facade.py"
    "tests/scripts/test_check_modern_import_cycles.py"
    "tests/scripts/test_check_layer_direction.py"
    "tests/scripts/test_check_import_footprint.py"
    "tests/scripts/test_public_documentation_boundaries.py"
    "scripts/audit_project_docstrings.py"
    "scripts/normalize_docstrings.py"
    "tests/scripts/test_docstring_migration.py"
    "tests/scripts/test_ci_workflow_contracts.py"
    "tests/scripts/test_developer_documentation_links.py"
    "tests/scripts/test_run_type_checks.py"
    "scripts/release_checks.py"
    "tests/scripts/test_release_checks.py"
    "tests/storage/api/test_storage_manager_composition.py"
    "tests/storage/api/test_storage_manager_docstrings.py"
)
FILE_FORMAT_ANNOTATION_CMD=(
    "${VENV_PYTHON}"
    "${REPO_ROOT}/scripts/annotate_file_formats.py"
    "--check"
)
FORMAT_CMD=(
    "${VENV_PYTHON}"
    "${REPO_ROOT}/scripts/run_format_checks.py"
)
IMPORT_CYCLE_CMD=(
    "${VENV_PYTHON}"
    "${REPO_ROOT}/scripts/check_modern_import_cycles.py"
)
LAYER_DIRECTION_CMD=(
    "${VENV_PYTHON}"
    "${REPO_ROOT}/scripts/check_layer_direction.py"
)
IMPORT_FOOTPRINT_CMD=(
    "${VENV_PYTHON}"
    "${REPO_ROOT}/scripts/check_import_footprint.py"
)
INTERNAL_CONTRACT_CMD=(
    "${VENV_PYTHON}"
    "${REPO_ROOT}/scripts/check_internal_type_contracts.py"
)
MODERN_COMPLEXITY_CMD=(
    "${VENV_DIR}/bin/ruff"
    "check"
    "--select"
    "C901"
    "--config"
    "lint.mccabe.max-complexity=10"
    "src/LiuXin_alpha/surfaces/terminal/browser.py"
    "src/LiuXin_alpha/surfaces/terminal/browser_components"
    "src/LiuXin_alpha/surfaces/terminal/windowed_ui.py"
    "src/LiuXin_alpha/surfaces/terminal/windowed_components"
    "src/LiuXin_alpha/surfaces/terminal/presentation.py"
    "src/LiuXin_alpha/surfaces/terminal/__init__.py"
    "src/LiuXin_alpha/surfaces/terminal/app.py"
    "src/LiuXin_alpha/surfaces/terminal/database_creation.py"
    "src/LiuXin_alpha/surfaces/terminal/commands/base.py"
    "src/LiuXin_alpha/surfaces/terminal/plugins/base.py"
    "src/LiuXin_alpha/surfaces/cli/__init__.py"
    "src/LiuXin_alpha/surfaces/cli/app.py"
    "src/LiuXin_alpha/surfaces/cli/ingest_web.py"
    "src/LiuXin_alpha/surfaces/cli/completion.py"
    "src/LiuXin_alpha/surfaces/cli/parser_types.py"
    "src/LiuXin_alpha/surfaces/cli/parsers.py"
    "src/LiuXin_alpha/surfaces/cli/squashfs_commands.py"
    "src/LiuXin_alpha/surfaces/cli/squashfs_parsers.py"
    "src/LiuXin_alpha/surfaces/presentation.py"
    "src/LiuXin_alpha/surfaces/acquisition_types.py"
    "src/LiuXin_alpha/core/program_endpoints"
    "src/LiuXin_alpha/core/program_api.py"
    "src/LiuXin_alpha/core/program_services"
    "src/LiuXin_alpha/ingest/mixed_application.py"
    "src/LiuXin_alpha/ingest/resource_monitor.py"
    "src/LiuXin_alpha/ingest/resource_probes.py"
    "src/LiuXin_alpha/ingest/source_mount.py"
    "src/LiuXin_alpha/ingest/web"
    "src/LiuXin_alpha/ingest/embedded_metadata"
    "src/LiuXin_alpha/ingest/provider_records.py"
    "src/LiuXin_alpha/surfaces/terminal/commands/ingest_metadata.py"
    "src/LiuXin_alpha/ingest/source_detection.py"
    "src/LiuXin_alpha/ingest/source_mount_paths.py"
    "src/LiuXin_alpha/ingest/source_loop.py"
    "src/LiuXin_alpha/ingest/source_filesystem_mount.py"
    "src/LiuXin_alpha/catalog/write/host_api.py"
    "src/LiuXin_alpha/catalog/api/metadata_tools_api/facades.py"
    "src/LiuXin_alpha/surfaces/cli/storage_commands"
    "scripts/check_modern_import_cycles.py"
    "scripts/check_layer_direction.py"
    "scripts/check_import_footprint.py"
    "scripts/run_format_checks.py"
)
STORAGE_MANAGER_COMPLEXITY_CMD=(
    "${VENV_DIR}/bin/ruff"
    "check"
    "--select"
    "C901"
    "--config"
    "lint.mccabe.max-complexity=15"
    "src/LiuXin_alpha/storage/storage_manager/manager.py"
    "src/LiuXin_alpha/storage/storage_manager/mixins"
)

if [[ ${RUN_BASEDPYRIGHT} -eq 1 && ${RUN_MYPY} -eq 0 && ${#TOOL_ARGS[@]} -gt 0 ]]; then
    BASEDPYRIGHT_CMD+=("${TOOL_ARGS[@]}")
elif [[ ${RUN_MYPY} -eq 1 && ${RUN_BASEDPYRIGHT} -eq 0 && ${#TOOL_ARGS[@]} -gt 0 ]]; then
    MYPY_CMD+=("${TOOL_ARGS[@]}")
fi

printf 'Repo root: %s\n' "${REPO_ROOT}"

if [[ ${CREATE_VENV} -eq 1 ]]; then
    printf 'Venv step: '
    print_cmd "${CREATE_VENV_CMD[@]}"
fi

if [[ ${CREATE_VENV} -eq 0 && ${INSTALL} -eq 1 ]]; then
    printf 'Install step: '
    print_cmd "${PIP_INSTALL_CMD[@]}"
fi

if [[ ${RUN_BASEDPYRIGHT} -eq 1 ]]; then
    printf 'basedpyright step: '
    print_cmd "${BASEDPYRIGHT_CMD[@]}"
    printf 'internal basedpyright contract step: '
    print_cmd "${INTERNAL_CONTRACT_CMD[@]}" --checker basedpyright
fi

if [[ ${RUN_MYPY} -eq 1 ]]; then
    printf 'mypy step: '
    print_cmd "${MYPY_CMD[@]}"
    printf 'internal mypy contract step: '
    print_cmd "${INTERNAL_CONTRACT_CMD[@]}" --checker mypy
fi
printf 'modern lint step: '
print_cmd "${RUFF_CMD[@]}"
printf 'modern formatting step: '
print_cmd "${FORMAT_CMD[@]}"
printf 'file_formats annotation step: '
print_cmd "${FILE_FORMAT_ANNOTATION_CMD[@]}"
printf 'modern import-cycle step: '
print_cmd "${IMPORT_CYCLE_CMD[@]}"
printf 'layer-direction step: '
print_cmd "${LAYER_DIRECTION_CMD[@]}"
printf 'import-footprint step: '
print_cmd "${IMPORT_FOOTPRINT_CMD[@]}"
printf 'modern complexity step: '
print_cmd "${MODERN_COMPLEXITY_CMD[@]}"
printf 'storage-manager complexity step: '
print_cmd "${STORAGE_MANAGER_COMPLEXITY_CMD[@]}"

if [[ ${DRY_RUN} -eq 1 ]]; then
    exit 0
fi

cd "${REPO_ROOT}"

if [[ ${CREATE_VENV} -eq 1 ]]; then
    "${CREATE_VENV_CMD[@]}"
fi

if [[ ! -x "${VENV_PYTHON}" ]]; then
    echo "Expected venv interpreter at ${VENV_PYTHON}. Create the repo-local .venv first." >&2
    exit 1
fi

if [[ ${CREATE_VENV} -eq 0 && ${INSTALL} -eq 1 ]]; then
    "${PIP_INSTALL_CMD[@]}"
fi

if [[ ${RUN_BASEDPYRIGHT} -eq 1 && ! -x "${VENV_DIR}/bin/basedpyright" ]]; then
    echo "Expected basedpyright at ${VENV_DIR}/bin/basedpyright. Re-run with --install or create the typing venv." >&2
    exit 1
fi

if [[ ${RUN_MYPY} -eq 1 && ! -x "${VENV_DIR}/bin/mypy" ]]; then
    echo "Expected mypy at ${VENV_DIR}/bin/mypy. Re-run with --install or create the typing venv." >&2
    exit 1
fi

if [[ ! -x "${VENV_DIR}/bin/ruff" ]]; then
    echo "Expected ruff at ${VENV_DIR}/bin/ruff. Re-run with --install or create the typing venv." >&2
    exit 1
fi

STATUS=0

"${FORMAT_CMD[@]}"
"${FILE_FORMAT_ANNOTATION_CMD[@]}"
"${IMPORT_CYCLE_CMD[@]}"
"${LAYER_DIRECTION_CMD[@]}"
"${IMPORT_FOOTPRINT_CMD[@]}"
"${RUFF_CMD[@]}"
"${MODERN_COMPLEXITY_CMD[@]}"
"${STORAGE_MANAGER_COMPLEXITY_CMD[@]}"

if [[ ${RUN_BASEDPYRIGHT} -eq 1 ]]; then
    set +e
    "${BASEDPYRIGHT_CMD[@]}"
    CHECK_STATUS=$?
    if [[ ${CHECK_STATUS} -eq 0 ]]; then
        "${INTERNAL_CONTRACT_CMD[@]}" --checker basedpyright
        CHECK_STATUS=$?
    fi
    set -e
    if [[ ${CHECK_STATUS} -ne 0 ]]; then
        STATUS=${CHECK_STATUS}
    fi
fi

if [[ ${RUN_MYPY} -eq 1 ]]; then
    set +e
    "${MYPY_CMD[@]}"
    CHECK_STATUS=$?
    if [[ ${CHECK_STATUS} -eq 0 ]]; then
        "${INTERNAL_CONTRACT_CMD[@]}" --checker mypy
        CHECK_STATUS=$?
    fi
    set -e
    if [[ ${CHECK_STATUS} -ne 0 && ${STATUS} -eq 0 ]]; then
        STATUS=${CHECK_STATUS}
    fi
fi

exit "${STATUS}"

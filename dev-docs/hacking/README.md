# Contributing and tools

Source reviewed **2026-10-20**, working tree based on `fc5de7af`.

- [Local setup](../../README.md), [coding guide](<Coding Guide.md>) and
  [style guide](<Style Guide.md>): environment and conventions.
- [Testing index](testing/README.md) and [test streams](test-streams.md): select a
  focused lane, investigate failures and preserve useful diagnostics.
- [Working on Windows](windows.md): the differences which have broken things.
- [Packaging](packaging.md): installed resources, dependencies and deployment bundles.
- [Quality gates](../architectural_reviews/maintainability-quality-gates.md),
  [layer rules](../architectural_reviews/layer-direction-ratchet.md) and
  [import checks](../architectural_reviews/import-footprint-ratchet.md): active enforcement.
- [Backtracking patterns](backtracking-patterns.md): regular expressions that hang on
  hostile input, the linear-time stand-ins that replace them, and what is left.

The [docstring completion plan](project-docstrings-completion-plan.md) and
[work inventory](project-docstrings-work-units.json) record a completed campaign.
Their counts and review hashes are historical evidence, not a request to repeat
the campaign whenever source files change.

[Next tasks](next_tasks.md) owns the proposed tooling, environment and maintenance
follow-up. The completed inventory is retained as evidence, not a live backlog.

For documentation changes, follow the [navigation rules](../README.md#maintaining-navigation).
Return to the [developer index](../README.md).

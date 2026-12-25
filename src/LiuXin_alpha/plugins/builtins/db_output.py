"""
Reserve the authoring base for database dumps in multiple output formats.

This family is intended for database structure/data export, distinct from a
book catalogue exporter. The current class is a placeholder, not a registered
or executable exporter. The first proposed implementation emits SQLite SQL text;
see ``dev-docs/plugins/database-output-plan.md`` for its ownership and test plan.
"""


class DBOutputPlugin:
    """
    Represent the planned database dump/export extension point.

    Implementations will generate database dumps in declared output formats.
    Source snapshots, borrowed connection lifetime and final output publication
    require a host contract before this placeholder can become usable. This
    class is intentionally retained for implementation, rather than retired.
    """

    pass

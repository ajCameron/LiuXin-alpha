"""Read columns and check text endings on real PostgreSQL, whose SUBSTR differs."""

from tests.databases.test_column_reads import check_column_reads, check_joined_reads
from tests.databases.test_transaction_ownership_postgres_live import (
    pg_database as pg_database,
)


def test_postgres_reads_name_columns_endings_and_joins(pg_database):
    db, _, _ = pg_database
    check_column_reads(db.macros)
    check_joined_reads(db.macros)

-- =====================================================================
-- CDC setup (Change Data Capture)
-- Postgres writes every change to its Write-Ahead Log (WAL) first.
-- With wal_level=logical (set in docker-compose.yml), Debezium can READ that log
-- through a "replication slot" and turn each INSERT/UPDATE/DELETE into a Kafka event.
-- =====================================================================

-- A publication = the list of tables whose changes are published to the WAL stream.
-- We create it ourselves (instead of letting Debezium auto-create it) so the DBA
-- controls exactly what leaves the database. In a bank, that matters.
CREATE PUBLICATION dbz_publication FOR TABLE core.transactions, core.accounts, core.customers;

-- REPLICA IDENTITY FULL = UPDATE/DELETE events carry the full OLD row ("before"),
-- not just the primary key. Useful for customers/accounts, whose changes we care about.
ALTER TABLE core.customers REPLICA IDENTITY FULL;
ALTER TABLE core.accounts  REPLICA IDENTITY FULL;

-- Production note: Debezium should connect as a dedicated role with only
-- REPLICATION + SELECT on these tables, never as the superuser. We keep one
-- user here to stay simple; mention this in interviews.

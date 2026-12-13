-- Migration for an EXISTING OLTP database created before sim_created_at / sim_updated_at existed.
-- (A fresh `docker compose down -v` + bootstrap is the supported path: old rows get NULL sim_* and would never be
--  ingested, because the Landing watermark now runs on sim_updated_at. There is no backfill.)
-- MySQL 8 has no ADD COLUMN IF NOT EXISTS: run once.
--   docker compose exec -T oltp-mysql mysql -uroot -p"$OLTP_ROOT_PASSWORD" "$OLTP_DATABASE" < source/sql/migrations/001_sim_time.sql

ALTER TABLE customers      ADD COLUMN sim_created_at DATETIME(3) NULL, ADD COLUMN sim_updated_at DATETIME(3) NULL, ADD KEY idx_sim_upd (sim_updated_at);
ALTER TABLE orders         ADD COLUMN sim_created_at DATETIME(3) NULL, ADD COLUMN sim_updated_at DATETIME(3) NULL, ADD KEY idx_sim_upd (sim_updated_at);
ALTER TABLE order_items    ADD COLUMN sim_created_at DATETIME(3) NULL, ADD COLUMN sim_updated_at DATETIME(3) NULL, ADD KEY idx_sim_upd (sim_updated_at);
ALTER TABLE order_payments ADD COLUMN sim_created_at DATETIME(3) NULL, ADD COLUMN sim_updated_at DATETIME(3) NULL, ADD KEY idx_sim_upd (sim_updated_at);
ALTER TABLE order_reviews  ADD COLUMN sim_created_at DATETIME(3) NULL, ADD COLUMN sim_updated_at DATETIME(3) NULL, ADD KEY idx_sim_upd (sim_updated_at);

ALTER TABLE sim_state ADD COLUMN pending_run_id VARCHAR(255) NULL, ADD COLUMN pending_ts DATETIME NULL;

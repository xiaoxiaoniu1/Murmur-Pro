drop index if exists posts_body_lower_trgm_idx;
-- pg_trgm may predate this migration and serve other indexes.

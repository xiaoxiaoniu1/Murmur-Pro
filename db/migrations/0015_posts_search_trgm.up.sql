create extension if not exists pg_trgm;
create index if not exists posts_body_lower_trgm_idx on posts using gin (lower(body) gin_trgm_ops);

-- Shared by PostgreSQL and MySQL. Generate 10,000 rows, 100 owners and timestamp ties.
INSERT INTO lab_drafts (id, user_id, body, updated_at, published_post_id)
WITH RECURSIVE hundred(n) AS (
    SELECT 0 UNION ALL SELECT n + 1 FROM hundred WHERE n < 99
), ids AS (
    SELECT a.n * 100 + b.n + 1 AS id FROM hundred a CROSS JOIN hundred b
)
SELECT id, MOD(id, 100) + 1, CONCAT('draft ', id),
       CASE WHEN MOD(id, 3) = 0 THEN TIMESTAMP '2026-01-02 00:00:00'
            ELSE TIMESTAMP '2026-01-01 00:00:00' END,
       CASE WHEN MOD(id, 7) = 0 THEN id ELSE NULL END
FROM ids;

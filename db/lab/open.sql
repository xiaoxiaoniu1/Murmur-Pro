SELECT id, body, version
FROM lab_drafts
WHERE user_id = 42 AND published_post_id IS NULL
ORDER BY updated_at DESC, id DESC
LIMIT 50;

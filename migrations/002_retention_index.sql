-- flowqueue schema, version 2: index used by Queue#prune().
-- On a large existing table, consider running this by hand with
-- CREATE INDEX CONCURRENTLY so writes are not blocked while it builds.

CREATE INDEX IF NOT EXISTS flowqueue_jobs_finished_idx
  ON flowqueue_jobs (queue, finished_at, id)
  WHERE finished_at IS NOT NULL;

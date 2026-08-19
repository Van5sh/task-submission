DELETE FROM events e
USING events duplicate
WHERE e.id < duplicate.id
  AND e.event_id = duplicate.event_id;

DROP INDEX IF EXISTS idx_events_event_id;
CREATE UNIQUE INDEX IF NOT EXISTS idx_events_event_id ON events (event_id);

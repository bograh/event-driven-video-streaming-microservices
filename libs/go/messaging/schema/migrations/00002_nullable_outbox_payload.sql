-- +goose Up
-- Tombstones (ADR-0065): a null payload is published as a null-value record, with no event type.
ALTER TABLE outbox_events ALTER COLUMN payload DROP NOT NULL;
ALTER TABLE outbox_events ALTER COLUMN event_type DROP NOT NULL;
ALTER TABLE outbox_events ADD CONSTRAINT outbox_events_tombstone_shape
    CHECK ((payload IS NULL) = (event_type IS NULL));

-- +goose Down
ALTER TABLE outbox_events DROP CONSTRAINT outbox_events_tombstone_shape;
ALTER TABLE outbox_events ALTER COLUMN event_type SET NOT NULL;
ALTER TABLE outbox_events ALTER COLUMN payload SET NOT NULL;

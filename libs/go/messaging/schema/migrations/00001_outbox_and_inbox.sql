-- +goose Up
-- Transactional outbox (ADR-0034, ADR-0081, ADR-0084)
CREATE TABLE outbox_events (
    id           bigserial    PRIMARY KEY,
    event_id     uuid         NOT NULL UNIQUE,
    topic        text         NOT NULL,
    message_key  text         NOT NULL,
    event_type   text         NOT NULL,
    payload      bytea        NOT NULL,
    occurred_at  timestamptz  NOT NULL,
    traceparent  text,
    tracestate   text,
    created_at   timestamptz  NOT NULL DEFAULT now(),
    sent_at      timestamptz
);

-- Sweeper: unsent rows by age. Purge: sent rows by sent_at.
CREATE INDEX outbox_events_unsent_idx ON outbox_events (created_at) WHERE sent_at IS NULL;
CREATE INDEX outbox_events_sent_idx   ON outbox_events (sent_at)    WHERE sent_at IS NOT NULL;

-- Inbox for idempotent database side effects (ADR-0035, ADR-0085)
CREATE TABLE processed_events (
    consumer_group  text         NOT NULL,
    event_id        uuid         NOT NULL,
    processed_at    timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
);

CREATE INDEX processed_events_processed_at_idx ON processed_events (processed_at);

-- +goose Down
DROP TABLE processed_events;
DROP TABLE outbox_events;

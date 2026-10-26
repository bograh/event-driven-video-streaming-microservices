-- +goose Up
-- One row per video this deployable has seen (spec §5.2). attempts is committed before each attempt
-- (ADR-0044, ADR-0095).
create table jobs (
  video_id      uuid        primary key,
  video_version bigint      not null,
  source_key    text        not null,
  attempts      int         not null default 0,
  status        text        not null default 'RUNNING',
  last_error    text,
  created_at    timestamptz not null default now(),
  updated_at    timestamptz not null default now(),
  constraint jobs_status_check check (status in ('RUNNING', 'SUCCEEDED', 'FAILED'))
);

-- Deleted videos (ADR-0047), kept 35 days (ADR-0096).
create table tombstones (
  video_id   uuid        primary key,
  deleted_at timestamptz not null default now()
);
create index tombstones_deleted_at_idx on tombstones (deleted_at);

-- +goose Down
drop table tombstones;
drop table jobs;

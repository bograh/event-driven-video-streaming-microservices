-- Video service schema (spec 2026-10-23-phase-1 §4.4). The messaging library adds outbox_events and
-- processed_events itself (ADR-0087).
create table videos (
  id                    uuid primary key,
  owner_id              text             not null,
  title                 text             not null,
  description           text             not null default '',
  status                text             not null,
  version               bigint           not null,
  source_size_bytes     bigint           not null,
  content_type          text             not null,
  multipart_upload_id   text,
  thumbnail_key         text,
  master_playlist_key   text,
  renditions            jsonb            not null default '[]',
  duration_seconds      double precision,
  failure_reason        text,
  failure_detail        text,
  created_at            timestamptz      not null,
  updated_at            timestamptz      not null,
  processing_started_at timestamptz,
  constraint videos_status_check
    check (status in ('AWAITING_UPLOAD', 'PROCESSING', 'READY', 'FAILED', 'EXPIRED', 'DELETED'))
);

-- Public catalogue: READY videos, newest first (keyset on created_at, id).
create index videos_catalogue_idx on videos (status, created_at, id);
-- The owner's list.
create index videos_owner_idx on videos (owner_id, created_at, id);
-- Orphan sweeper (ADR-0101) and watchdog (ADR-0095).
create index videos_awaiting_upload_idx on videos (created_at) where status = 'AWAITING_UPLOAD';
create index videos_processing_idx on videos (processing_started_at) where status = 'PROCESSING';

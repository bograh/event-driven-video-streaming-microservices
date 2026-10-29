-- Identity's users (spec 2026-10-29-phase-2 §4.2). The messaging library adds outbox_events and
-- processed_events itself (ADR-0087).
create table users (
  id            uuid        primary key,
  -- Lower-cased by the application (ADR-0124); unique login.
  email         text        not null,
  display_name  text        not null,
  password_hash text        not null,
  roles         text[]      not null,
  version       bigint      not null,
  created_at    timestamptz not null,
  updated_at    timestamptz not null,
  constraint users_email_key unique (email)
);

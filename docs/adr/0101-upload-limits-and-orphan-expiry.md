---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# Uploads up to 2 GB in 64 MB parts; unfinished uploads expire after 24 hours

## Context and Problem Statement

ADR-0006 uses pre-signed uploads, ADR-0007 an orphan sweeper with a configured threshold, and ADR-0008 verified multipart uploads against SeaweedFS. The limits and timings were open.

## Decision Drivers

* Exercise multipart uploads
* Keep local tests fast and disk use modest
* Leave users time to finish an upload

## Considered Options

* 2 GB in 64 MB parts, expiring after 24 h
* 500 MB in a single PUT, expiring after 6 h
* 5 GB in 100 MB parts, expiring after 48 h

## Decision Outcome

Chosen option: "2 GB in 64 MB parts, expiring after 24 h". Bernard accepted the recommendation.

* The client declares the size on create. Sources larger than 2 GB are rejected.
* Video starts a multipart upload, with at most 32 parts of 64 MB (the last part may be smaller), and returns one pre-signed PUT URL per part. URLs are valid for 1 hour.
* `complete-upload` sends the part ETags. Video completes the multipart upload and verifies that the object exists (§6.1).
* The orphan sweeper runs every 15 minutes. It moves `AWAITING_UPLOAD` videos older than 24 hours to `EXPIRED`, aborts their multipart uploads and deletes any object.

### Consequences

* Good, because the multipart path is real and the limits fit local testing
* Bad, because uploads that take longer than one hour need fresh URLs (a re-issue endpoint can be added later)

## Other options

A single PUT: simpler, but fragile for large files. 5 GB: generous, but slow and heavy locally.

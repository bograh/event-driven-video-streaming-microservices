---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Phase 4 defaults and sub-phases

## Decision Outcome

Bernard accepted the proposed defaults.

* Analytics flushes every 1 second or 500 records, whichever comes first (ADR-0153).
* Engagement's and Analytics' tombstones are kept 35 days (ADR-0085, ADR-0127).
* Comments are at most 2,000 characters, listed newest first, 20 per page with a cursor.
* Consumer groups are named `engagement-*` and `analytics`, each with its DLT and redrive topics in the topic manifest (ADR-0078).
* **4a:** Engagement, its gateway routes and rate limiting, and view reporting in the dev player. **4b:** the library's batch mode, Analytics, and the end-to-end test (view, like and comment through to counts).

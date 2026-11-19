---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Engagement's view rows are kept 35 days and never store the viewer's user ID

## Context and Problem Statement

Engagement's `views` table stops duplicate reports of one playback session (ADR-0053). How long are its rows kept, and do they store who watched? (Retention was deferred to phase 4 by spec §13.2.)

## Considered Options

* 35 days, no user ID
* 35 days, with the user ID
* Forever, with the user ID

## Decision Outcome

Chosen option: "35 days, no user ID". Bernard accepted the recommendation.

* A row stores the playback session ID, the video ID and the time. A batched job purges rows older than 35 days.
* A logged-in viewer's user ID goes only into the `video-viewed` event (ADR-0052), never into the table.
* Rows are deleted with their video.

### Consequences

* Good, because Engagement holds no viewing history, so the user-deletion cascade has nothing to erase here
* Bad, because there is no watch history to build on later

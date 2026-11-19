---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Notification keeps a copy of videos built from the video state topic

## Context and Problem Statement

Engagement's events carry the video owner's ID (ADR-0129), so Notification doesn't need video data for routing. Comment and like notifications would still show the video's title, and a `video-deleted` can be handled before `video-ready`. Does Notification keep its own copy of videos?

## Considered Options

* A full copy from `video.video-state.v1`
* Tombstones only, from `video-deleted`
* Engagement's events also carry the title

## Decision Outcome

Chosen option: "A full copy". Bernard accepted the recommendation.

* Notification reads `video.video-state.v1` from offset 0 and keeps only the fields it needs (ID, owner, title, status, version), with the version guard (ADR-0032) and version-kept tombstones (ADR-0127).
* Notifications take the current title from the copy when the item is shown, and drop events about deleted videos.

### Consequences

* Good, because titles stay current, and the deleted-before-ready race is handled
* Good, because it's the first state-topic copy in Go, which phase 4 reuses
* Bad, because Notification holds one more table and one more consumer

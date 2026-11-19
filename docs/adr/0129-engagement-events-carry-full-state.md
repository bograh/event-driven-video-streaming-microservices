---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Engagement's events carry the video owner, the comment body, the full state with a version, and a deletion reason

## Context and Problem Statement

ADR-0061 settles which events Engagement publishes, and ADR-0062 their keys. Their fields are still open. Notification needs to find the recipient and skip notifications to the actor about their own action (ADR-0063). Consumers need versions for the version guard (ADR-0032). The deletion cascade (ADR-0066) produces deletions that some consumers may treat differently. Which fields do the events carry, beyond the IDs of the comment or like, the video and the acting user?

## Considered Options

Each was decided separately:

* The video owner's ID
* The comment body in `comment-added`
* The full comment state and a per-comment version on comment events
* A reason on `comment-deleted` and `video-unliked`

## Decision Outcome

All four are included. Bernard accepted the recommendation.

* **Video owner ID** on all four events. Notification routes without needing its own copy of videos for this.
* **Comment body** on `comment-added`, so the inbox can show a snippet.
* **Full state and version** on comment events, like Video's and Identity's events (event-carried state). Likes carry the state of the like.
* **Deletion reason** on `comment-deleted` and `video-unliked`: removed by the author, by the video owner, or because of user deletion.
* Engagement publishes no compacted state topic of its own (ADR-0065 left this open).

### Consequences

* Good, because consumers act on the event alone, with no lookups (ADR-0026)
* Good, because the pattern matches Video and Identity
* Bad, because comment text is copied into Kafka and Notification, so it stays in topics until retention expires and Notification must delete it in the cascade (ADR-0066)
* Bad, because the owner ID in each event is a snapshot; video ownership never changes, so that is acceptable

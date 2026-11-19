---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# On user deletion, Video deletes the user's videos one transaction per video

## Context and Problem Statement

When Video handles `user-deleted`, how does it delete that user's videos? Each deletion goes through the normal path, with outbox events and cleanup by each service (ADR-0047, ADR-0066), and the handler must finish well within the retry window (ADR-0036).

## Considered Options

* One transaction per video
* Batches of N per transaction
* All in one transaction

## Decision Outcome

Chosen option: "One transaction per video". Bernard accepted the recommendation.

The handler lists the user's videos that aren't yet deleted and deletes each one through the existing delete path, in its own transaction. If it fails part-way, redelivery finds only the remaining videos. The `user-deleted` record is marked processed (ADR-0035) after the last one.

### Consequences

* Good, because the existing delete path is reused unchanged, and redelivery resumes naturally
* Bad, because a user with many videos takes many transactions; a very large count could still approach the retry window

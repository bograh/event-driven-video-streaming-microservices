---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Engagement events use the default entity-ID partition key (comment ID; `videoId:userId` for likes)

## Context and Problem Statement

Engagement publishes `comment-added`, `comment-deleted`, `video-liked` and `video-unliked` (ADR-0061). ADR-0033 makes the entity ID the default partition key and requires an ADR for exceptions. Two orderings matter: a user's like followed by their unlike, and a comment's addition followed by its deletion. What partition key do engagement events use?

## Decision Drivers

* Keep the orderings that matter (like/unlike per user and video; add/delete per comment)
* Avoid hot partitions for popular videos or creators
* Follow ADR-0033 unless there's a reason not to

## Considered Options

* The default entity ID
* The video ID for all four events
* The video owner's ID

## Decision Outcome

Chosen option: "The default entity ID".

* Comment events are keyed by the **comment ID**, so a comment's add and delete stay in order.
* Like events are keyed by **`videoId:userId`**. A like *is* the (user, video) pair, so that pair is its entity ID, and a user's like and unlike on a video stay in order.
* This follows ADR-0033; it is not an exception. It is recorded to fix the composite entity ID for likes.

### Consequences

* Good, because the orderings that matter are preserved.
* Good, because a viral video's likes and comments spread across partitions.
* Good, because no exception to ADR-0033 is needed.
* Bad, because events about one video aren't ordered relative to each other. No current consumer needs that: Notification handles each fact independently and counts live in Engagement. A future consumer that needs per-video order would need its own decision.
* Neutral, because the composite key must be built identically in every producer (`<videoId>:<userId>`, both UUIDs in canonical lowercase form).

## Pros and Cons of the Options

### Default entity ID

* Good, because it keeps the needed orderings and spreads load.
* Bad, because there's no per-video ordering.

### Video ID for all four

* Good, because all of a video's engagement arrives in order on one partition.
* Bad, because a popular video becomes a hot partition, and it's an exception to ADR-0033 for ordering no consumer needs.

### Video owner's ID

* Good, because it groups notifications per recipient.
* Bad, because it couples partitioning to one consumer's needs, and popular creators become hot partitions.

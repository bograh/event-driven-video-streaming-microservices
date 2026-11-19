---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# A comment can be deleted by its author or by the video's owner, and is removed outright

## Context and Problem Statement

Who can delete a comment, and is it removed or kept as a placeholder?

## Considered Options

* The author or the video owner; hard delete
* The author only; hard delete
* The author, the owner or an admin; hard delete
* The author or the owner; soft delete

## Decision Outcome

Chosen option: "The author or the video owner; hard delete". Bernard accepted the recommendation.

* Engagement checks the owner against its video copy. The `comment-deleted` reason (ADR-0129) says which of the two deleted it.
* The row is removed and the comment count adjusted in the same transaction (ADR-0061).

### Consequences

* Good, because owners can moderate their own videos, and deleted text is really gone
* Bad, because admins can't remove a comment on someone else's video

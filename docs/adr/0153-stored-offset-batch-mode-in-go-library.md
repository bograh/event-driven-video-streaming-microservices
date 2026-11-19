---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# The Go messaging library gets a batch mode that stores offsets in Postgres, and also commits them to Kafka for visibility

## Context and Problem Statement

Analytics aggregates views in memory and writes batched count updates together with its offsets, in one Postgres transaction (ADR-0035). The Go library (ADR-0073) handles one record at a time, commits automatically to Kafka, and has no way to seek to stored offsets when partitions are assigned. Where is this consumer built?

## Considered Options

* A batch mode in the Go library, also committing to Kafka for visibility
* A batch mode in the Go library, with offsets only in Postgres
* Custom code inside Analytics

## Decision Outcome

Chosen option: "A batch mode in the Go library, also committing to Kafka". Bernard accepted the recommendation.

* The mode polls records, hands a batch to the service, and flushes on a time or size limit. The service writes its changes and the batch's offsets (for the main and redrive topics) in one transaction.
* On partition assignment it seeks to the offsets stored in Postgres; on revocation it flushes first.
* Error classification, DLT and redrive (ADR-0036, ADR-0055, ADR-0056) work as in the per-record mode. A record that fails permanently is dead-lettered and the rest of the batch proceeds.
* After each flush it also commits the offsets to Kafka. Postgres stays the source of truth; the Kafka commit only feeds Kafbat and lag metrics.

### Consequences

* Good, because the pattern is built and tested once, and lag tools keep working
* Bad, because the library gets its most complex mode, and there are two copies of each offset that can briefly disagree

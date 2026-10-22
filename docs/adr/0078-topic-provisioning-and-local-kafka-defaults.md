---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Topics are declared in a manifest and provisioned explicitly; local Kafka defaults

## Context and Problem Statement

Topics follow fixed naming (ADR-0054, ADR-0055, ADR-0056, ADR-0065) and need per-topic settings (compaction for state topics, different retention for DLTs). ADR-0033, ADR-0043 and ADR-0065 left partition counts, retention and compaction settings open. How are topics created, and with which local defaults?

## Decision Drivers

* Topic settings are reviewed in code, not created by accident
* Typos in topic names fail loudly instead of creating a new topic
* Sensible local defaults; AWS values decided in phase 7

## Considered Options

* A topic manifest in the repo, provisioned by a one-shot init job; broker auto-creation disabled
* Each service creates its own topics at startup (admin client)
* Broker auto-creation

## Decision Outcome

Chosen option: "A topic manifest, provisioned by a one-shot init job", the decision-maker's request to proceed with the recommendation.

* `deploy/compose/kafka/topics.conf` lists every topic with its partitions and config. A one-shot container runs `kafka-topics.sh --create --if-not-exists` for each line. Each phase adds its topics to the manifest.
* `auto.create.topics.enable=false` on the broker.
* **Local defaults** (single broker):

| Kind | Partitions | Replication | Config |
|---|---|---|---|
| Event topics | 3 | 1 | `retention.ms` 7 days |
| State topics | 3 | 1 | `cleanup.policy=compact`, `delete.retention.ms` 1 day, `min.compaction.lag.ms` 0 |
| DLT topics | 3 | 1 | `retention.ms` 30 days |
| Redrive topics | 3 | 1 | `retention.ms` 7 days |
| Broadcast (`notification.inbox-item-created.v1`) | 3 | 1 | `retention.ms` 6 hours |

* Three partitions allow up to three parallel transcodes (ADR-0043) and exercise rebalancing locally.
* Changing a topic's partition count later changes key-to-partition mapping, so increases are deliberate and recorded.

### Consequences

* Good, because topic settings are explicit and reviewed.
* Good, because a misspelled topic fails instead of being auto-created.
* Bad, because every new topic needs a manifest entry before it can be used.
* Neutral, because AWS values (replication 3, partition counts) are decided in phase 7.

## Pros and Cons of the Options

### Manifest plus init job

* Good, because it's explicit, reviewable and independent of service startup.
* Bad, because the manifest must be kept in sync with the code.

### Services create their own topics

* Good, because each service declares what it needs.
* Bad, because settings are scattered and consumers and producers race to create topics.

### Broker auto-creation

* Good, because there's nothing to manage.
* Bad, because typos create topics, and settings are broker defaults.

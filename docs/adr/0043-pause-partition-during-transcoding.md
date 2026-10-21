---
status: accepted
date: 2026-10-21
decision-makers: Bernard Ograh
---

# Media Processing pauses the partition while a transcoding job runs

## Context and Problem Statement

Transcoding takes minutes. A Kafka consumer that does not poll within `max.poll.interval.ms` (5 minutes by default) is removed from its group, so its partitions are reassigned and the event is processed again elsewhere. A plain "receive, transcode, commit" loop therefore breaks on long videos. ADR-0024 assumed that Kafka partition assignment acts as the lease on a job. We need to decide how Media Processing consumes long-running jobs.

## Decision Drivers

* Jobs of any length must not cause rebalances or duplicate processing
* Crashed workers' jobs must be redone automatically
* Reuse existing mechanisms (ADR-0024, ADR-0033, ADR-0036) rather than build new ones
* Learning value in core Kafka mechanics
* Parallelism sufficient for a learning project

## Considered Options

* Pause the partition while the job runs
* Job table as the work queue, with database leases
* Raise `max.poll.interval.ms` and block

## Decision Outcome

Chosen option: "Pause the partition while the job runs". This was the recommended option, and it was accepted by the decision-maker.

1. On receiving `VideoUploaded`, Media Processing inserts the job row (the unique constraint catches duplicates, ADR-0024), pauses the event's partition, and runs the transcode in a worker goroutine.
2. The consumer keeps polling. Nothing is returned for paused partitions, but the consumer stays in the group however long the job takes.
3. When the job finishes, Media Processing writes the result event to the outbox (ADR-0034), commits the offset, and resumes the partition.
4. **Crash:** the offset was never committed, so the event is redelivered. The existing job row is found and the job restarts.
5. **Rebalance:** the partition-revocation callback cancels the in-flight job (via `context`), because the partition's new owner will redo it. The consumer uses **cooperative-sticky** assignment, so only partitions that actually move are revoked and most running jobs continue.
6. S3 output keys are **deterministic per video** (e.g. `renditions/{videoId}/…`), so a redone job, or briefly overlapping work during a rebalance, overwrites the same objects instead of creating duplicates.

ADR-0024's premise (partition assignment acts as the job lease) is kept.

### Justification

* It reuses decisions already made: partition-as-lease (ADR-0024), one owner per partition (ADR-0033), and pause/resume (ADR-0036).
* The committed offset is the record of completed work, so there is no second queue to keep in sync with Kafka.
* Kafka's group membership detects failed workers, instead of hand-built lease renewal and reclaiming.
* Its limits (parallelism equals the number of partitions, head-of-line waiting on a paused partition) don't matter at learning scale, since transcoding is CPU-bound anyway.
* It teaches core Kafka mechanics: pause/resume, rebalance callbacks, commit timing and redelivery.

The following are separate decisions: partition counts (which set the maximum number of parallel transcodes), the per-job timeout, and handling of jobs that fail repeatedly or never complete.

### Consequences

* Good, because a job of any length is safe from liveness-triggered rebalances
* Good, because crashed jobs are redone automatically through redelivery
* Good, because no lease columns, renewal, or reclaim sweeper are needed
* Bad, because parallelism is capped at the number of partitions, and increasing it means adding partitions (which remaps keys, ADR-0033)
* Bad, because other videos on a paused partition wait until its current job finishes
* Bad, because rebalances (e.g. when scaling) cancel and restart jobs on partitions that move, wasting work
* Bad, because there is no job-level scheduling (priorities, delayed retries, queue visibility)

## Pros and Cons of the Options

### Job table as the work queue

* Good, because parallelism is independent of partitions, rebalances don't affect running jobs, and job-level control is possible
* Bad, because it replaces ADR-0024's premise and needs claiming, lease renewal and a reclaim sweeper

### Raise `max.poll.interval.ms` and block

* Good, because it is the simplest
* Bad, because a hung consumer goes undetected for a long time, and any job longer than the limit still breaks

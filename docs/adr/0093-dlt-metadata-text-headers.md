---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# Dead-lettered records carry project-defined text headers in both languages

## Context and Problem Statement

ADR-0036 requires every dead-lettered record to carry diagnostic metadata: the original topic, partition and offset, the error class and message, the attempt count and a timestamp. The Java library uses Spring's default `kafka_dlt-*` headers. Some of these are Java-specific binary encodings (a 4-byte int, an 8-byte long), and none of them records the attempt count. The Go library (plan 0c) and the Go replay tool (ADR-0056, ADR-0057) read and write DLT records for both languages. Which header format do dead-lettered records use?

## Decision Drivers

* One format for the replay tool and anyone inspecting a DLT
* Readable in Kafbat (ADR-0069) without decoding
* Meet ADR-0036 in full, including the attempt count
* Little Java-specific encoding leaking into Go

## Considered Options

* Project-defined text headers written by both libraries
* Spring's `kafka_dlt-*` format in both
* Each library writes its own format, and the replay tool reads both

## Decision Outcome

Chosen option: "Project-defined text headers written by both libraries". Bernard accepted the recommendation.

The original key, value and headers are kept, including `event-id` and `traceparent`. All values are UTF-8 text:

| Header | Content |
|---|---|
| `dlt-original-topic` | the topic the record was consumed from (a redrive topic, if it failed again after a redrive) |
| `dlt-original-partition` | the partition, in decimal |
| `dlt-original-offset` | the offset, in decimal |
| `dlt-consumer-group` | the consumer group |
| `dlt-error-class` | Java: the fully qualified class name of the listener's exception. Go: the `%T` type of the handler's error, with the library's permanent-error wrapper removed |
| `dlt-error-message` | the error message, truncated to 4,000 bytes |
| `dlt-attempts` | delivery attempts made: 1 for a permanent failure, otherwise the number of attempts used |
| `dlt-failed-at` | the time of dead-lettering, as ISO-8601 UTC |

* If a record already has `dlt-*` headers (it failed again after a redrive), writers replace them. Readers use the last occurrence of each header.
* Java turns off Spring's default DLT headers and adds these through the recoverer's headers function. Java has no per-record attempt counter, so it writes 1 for non-retryable exceptions and `max-attempts` otherwise. Records seen while a breaker is open are never dead-lettered.

### Consequences

* Good, because both languages and the replay tool share one readable format.
* Good, because the attempt count required by ADR-0036 is recorded.
* Bad, because the Java library must override Spring's defaults, and stack traces are no longer included.
* Neutral, because the header names are a contract owned by the two libraries, like ADR-0076's, and are not checked by `buf`.

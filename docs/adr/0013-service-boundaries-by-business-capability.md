---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Service boundaries grouped by business area

## Context and Problem Statement

ADR-0002 put nine capabilities in scope. We need to decide how they map to deployable services.

## Decision Drivers

* Enough event-driven interactions between services to learn from
* Each service owns a coherent part of the domain
* Manageable for one developer (Compose, boilerplate, CI)

## Considered Options

* One service per capability (about 9 services)
* Grouped by business area (6 services)
* Coarser grouping (3–4 services)

## Decision Outcome

Chosen option: "Grouped by business area", giving six services:

| Service | Capabilities (ADR-0002) | Responsibility |
|---|---|---|
| Identity | 6 | Users and authentication |
| Video | 1, 4, 5 | Upload sessions (pre-signed URLs, "complete upload", the orphan sweeper from ADR-0007), the video catalog and its status lifecycle, and issuing playback URLs |
| Media Processing | 2, 3 | Transcoding and thumbnail generation from the uploaded source |
| Notification | 7 | Telling users when processing finishes or fails |
| Engagement | 8 | Likes and comments |
| Analytics | 9 | Ingesting view events and aggregating counts |

The language for each service, how data is owned and stored, and the event flows between services are separate decisions.

### Consequences

* Good, because each service has a cohesive responsibility, and none is trivially thin
* Good, because there are still many interactions between services: upload → processing → catalog status → notification, and views → analytics
* Good, because transcoding and thumbnails share the same source file and FFmpeg tooling
* Bad, because Video holds three capabilities and must be kept modular inside
* Bad, because Media Processing cannot scale transcoding and thumbnails independently unless it is split later

## Pros and Cons of the Options

### One service per capability

* Good, because it gives the most interactions and the clearest single responsibilities
* Bad, because some services would be very thin, with more infrastructure and boilerplate

### Coarser grouping

* Good, because there is the least infrastructure
* Bad, because there are fewer interactions between services, so less microservices learning

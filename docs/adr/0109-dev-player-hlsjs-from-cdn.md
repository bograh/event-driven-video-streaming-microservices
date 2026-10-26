---
status: accepted
date: 2026-10-26
decision-makers: Bernard Ograh
---

# The dev player loads hls.js from a CDN, pinned with Subresource Integrity

## Context and Problem Statement

The dev-only HLS test player (ADR-0100) needs hls.js. Where does the page get it from?

## Considered Options

* jsDelivr, with an exact version and an `integrity` hash
* A copy vendored into the gateway's resources

## Decision Outcome

Chosen option: "jsDelivr, with an exact version and an `integrity` hash". Bernard accepted the recommendation.

* The page loads `https://cdn.jsdelivr.net/npm/hls.js@1.7.3/dist/hls.min.js` with `integrity="sha384-…"` and `crossorigin="anonymous"`.
* Upgrading means changing the version and the hash together.

### Consequences

* Good, because no third-party file is committed to the repository
* Good, because SRI stops a changed file from running
* Bad, because opening the player needs internet access
* Neutral, because the player is removed in phase 6 (ADR-0100)

## Other options

Vendored: works offline, but a ~400 KB third-party file sits in the repo and has to be kept up to date.

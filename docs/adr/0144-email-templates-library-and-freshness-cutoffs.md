---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Email uses embedded Go templates and go-mail; video-outcome and welcome emails expire after 24 hours

## Context and Problem Statement

How does Notification write and send email, and what freshness cutoffs (ADR-0125) do its emails use? (Templates were deferred to phase 3 by spec §13.2.)

## Decision Outcome

Bernard accepted the proposed defaults.

* Templates are Go `text/template` and `html/template` files embedded in the binary. Each email is sent as multipart text and HTML. There is no translation.
* Failure reasons (ADR-0094) map to fixed text.
* Email is sent with `github.com/wneessen/go-mail`, which handles multipart messages and TLS for the AWS provider in phase 7. Mailpit catches it locally (ADR-0030).
* Links are built from a configured public base URL. Until the SPA exists, they point at the gateway's pages.
* Cutoffs: 24 hours for `video-ready`, `video-processing-failed` and the welcome email. A verification email uses its token's expiry (ADR-0132).

### Consequences

* Good, because templates ship with the code and need no extra service
* Bad, because changing wording needs a deploy

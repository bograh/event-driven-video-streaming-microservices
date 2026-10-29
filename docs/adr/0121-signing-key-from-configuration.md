---
status: accepted
date: 2026-10-29
decision-makers: Bernard Ograh
---

# Identity signs tokens with an RSA key from configuration, identified by a key ID

## Context and Problem Statement

Identity signs JWTs, and the gateway checks them through JWKS (ADR-0015, ADR-0028). Where does the signing key come from?

## Considered Options

* An RSA key pair from configuration, with a key ID
* A key generated at startup
* Keys stored in Postgres and rotated on a schedule

## Decision Outcome

Chosen option: "An RSA key pair from configuration, with a key ID". Bernard accepted the recommendation.

* The key is a PKCS#8 PEM private key, given by a file path (`streaming.identity.signing-key.location`) and a key ID (`streaming.identity.signing-key.id`). The public key is derived from it.
* A dev key pair is checked into `deploy/compose/identity/` and marked as dev-only. Deployed environments mount their own key.
* The JWKS can publish more than one key. Rotation adds a second key and later removes the old one. A rotation procedure is a later ADR.
* Tokens use RS256.

### Consequences

* Good, because restarts don't invalidate tokens, and several Identity instances agree on the key
* Good, because the key ID leaves room for rotation without a redesign
* Bad, because a key is checked in. It's dev-only and never used in a deployed environment.

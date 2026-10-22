---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Admin access is authorised by an `admin` role managed by Identity

## Context and Problem Statement

Operations exposes privileged endpoints under `/admin/**` (ADR-0057), used by an admin dashboard and the replay CLI (ADR-0056). Replay headers record who triggered a replay, so admin actions must be tied to a user. There are two auth paths: a BFF session cookie and bearer JWTs (ADR-0028). How is admin access authorised?

## Decision Drivers

* Admin actions are tied to an identified user (for the replay audit headers)
* Works on both auth paths (dashboard via session, CLI via bearer token)
* Identity remains the single authority for users (ADR-0013)
* Holds up when deployed to AWS

## Considered Options

* An `admin` role managed by Identity
* A separate admin scope on a dedicated OAuth client
* Network-only protection
* A static API key on Operations

## Decision Outcome

Chosen option: "An `admin` role managed by Identity".

* Identity stores roles with the user. `admin` is the only role beyond a normal user for now.
* Roles are issued as a claim in bearer JWTs and are available in the BFF session, so both auth paths carry them (ADR-0028).
* The gateway rejects `/admin/**` requests from users without the `admin` role and forwards the roles in the identity headers. Operations checks the forwarded role again (defence in depth).
* The first admin is assigned by seeding at startup (from configuration or a migration). There is no UI or API for granting roles initially.
* Replay audit headers record the admin's user ID.

Open: the claim and header names (part of the identity header decision); whether role changes need to revoke existing sessions or tokens immediately; a role-management UI later.

### Consequences

* Good, because admin actions are attributable to a user.
* Good, because one mechanism covers the dashboard and the CLI.
* Good, because it's the standard pattern: authentication and roles in the identity provider, enforcement at the edge and in the service.
* Bad, because a role removed from a user stays in already-issued tokens until they expire.
* Bad, because granting admin requires a seed or a database change until a management UI exists.

## Pros and Cons of the Options

### `admin` role managed by Identity

* Good, because it's user-level, works on both auth paths and keeps Identity authoritative.
* Bad, because revoking a role isn't immediate for issued tokens.

### Admin scope on a dedicated OAuth client

* Good, because only the admin client can request admin access.
* Bad, because scopes describe what a client may do, not what a user may do, so a user-level check is still needed.

### Network-only protection

* Good, because it's simple.
* Bad, because there's no real authorisation or user attribution, and it doesn't hold up in AWS.

### Static API key

* Good, because it's trivial to build.
* Bad, because it's a shared secret with no user identity, so replays can't be attributed.

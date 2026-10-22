---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# CI on GitHub Actions with path-filtered workflows per service

## Context and Problem Statement

The monorepo is hosted on GitHub and is meant to be splittable later. Integration tests use Testcontainers and need Docker (ADR-0070). Contracts are shared local packages checked with `buf` (ADR-0041). Where does CI run, and how is work split?

## Decision Drivers

* Native to where the repo lives
* Docker available for Testcontainers
* Fast feedback: only build what changed
* Contract changes must test every dependent service
* Limited free CI minutes for a private repo

## Considered Options

* GitHub Actions with path-filtered workflows per service
* One GitHub Actions workflow that builds and tests everything
* Another CI system (GitLab CI, Jenkins, CircleCI)

## Decision Outcome

Chosen option: "GitHub Actions with path-filtered workflows per service".

* One workflow per service, triggered by changes under that service's directory: build, unit tests, integration tests, Docker image build.
* A contracts workflow, triggered by `contracts/**`: `buf lint`, `buf breaking` against `main`, then the tests of every service that depends on the contracts.
* Shared CI configuration (e.g. Java and Go setup) lives in reusable workflows or composite actions, so the per-service workflows stay small.
* An end-to-end workflow runs the Compose-based suite on merges to `main` and/or nightly.

Open: where images are pushed (e.g. GitHub Container Registry or Amazon ECR, decided with the AWS phase); branch protection and required checks.

### Consequences

* Good, because CI is native to GitHub, with Docker available on hosted runners.
* Good, because only changed services are built, saving time and minutes.
* Good, because per-service workflows move cleanly if the repo is split.
* Bad, because path filters can miss cross-cutting changes (e.g. a shared CI file), so those paths must be included explicitly.
* Neutral, because end-to-end tests don't run on every push.

## Pros and Cons of the Options

### Path-filtered workflows per service

* Good, because it's fast, economical and split-friendly.
* Bad, because the path filters must be maintained.

### One workflow for everything

* Good, because it's the simplest and nothing is missed.
* Bad, because it's slow and uses many minutes as services grow.

### Another CI system

* Good, because some offer other features.
* Bad, because it's more setup for no gain while the repo is on GitHub.

---
status: accepted
date: 2026-10-13
decision-makers: Bernard Ograh
---

# Mailpit catches outgoing email in local development

## Context and Problem Statement

Notification sends email over SMTP (ADR-0027). In local development and integration tests we need somewhere to send that email without delivering it to real inboxes.

## Decision Drivers

* Exercise the real SMTP path locally
* Let integration tests check that emails were sent
* Work offline, with no accounts or credentials
* Keep supporting tooling simple

## Considered Options

* Mailpit
* A real SMTP provider's sandbox
* No mail catcher (log emails instead)

## Decision Outcome

Chosen option: "Mailpit". It runs as one container in the local environment: Notification sends to its SMTP port, developers view caught emails in its web UI, and integration tests can check sent emails through its HTTP API.

The production email provider is a separate decision for the AWS phase.

### Consequences

* Good, because the real SMTP code path runs locally
* Good, because tests can assert on the emails that were sent
* Good, because it works offline, with no account or credentials
* Bad, because it is one more container in the local environment
* Neutral, because deliverability concerns (SPF, DKIM, bounces) are not exercised until the production provider is chosen

## Pros and Cons of the Options

### Real SMTP provider sandbox

* Good, because it is closer to production
* Bad, because it needs an account and credentials, and does not work offline

### No mail catcher

* Good, because it is the simplest option
* Bad, because the SMTP path never runs locally, and tests cannot check the email

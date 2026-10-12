---
status: superseded by ADR-0008
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Local-first development with Docker Compose and LocalStack

## Context and Problem Statement

We need to decide where the system runs during development. The aim is to learn (ADR-0001) while keeping AWS costs low.

## Decision Drivers

* Near-zero running cost
* A fast feedback loop
* Use of real AWS APIs (S3, Lambda, messaging) via the AWS SDKs

## Considered Options

* Local first (Docker Compose + LocalStack), deploy to AWS later
* Real AWS from day one
* Hybrid: services run locally against real AWS resources
* Local Kubernetes (kind / minikube)

## Decision Outcome

Chosen option: "Local first". Services run in Docker Compose. AWS services are emulated with LocalStack. Deploying to real AWS is optional and comes later.

### Consequences

* Good, because it costs almost nothing and nothing in the cloud is always on
* Good, because the environment is reproducible and can be reset at will
* Bad, because LocalStack is not perfectly faithful (for example IAM enforcement and some service behaviours), and some features need the paid tier. Each AWS service we pick must be checked against what LocalStack supports.
* Bad, because real-AWS concerns such as IAM, networking and quotas are learned later

## Pros and Cons of the Options

### Real AWS from day one

* Good, because it is the most realistic
* Bad, because always-on resources (Fargate, NAT, ALB, managed brokers) have an ongoing cost

### Hybrid

* Good, because AWS behaviour is real
* Bad, because it needs an internet connection and AWS credentials, and there is still some cost

### Local Kubernetes

* Good, because you also learn Kubernetes
* Bad, because it adds a second large learning curve to an already broad project

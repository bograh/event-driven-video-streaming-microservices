---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Delivery order before phase 3, and the sub-phases of phases 3 and 5

## Decision Outcome

Bernard accepted the recommendation. Each item is its own plan, branch and PR.

**Before phase 3:**

1. The failing Go messaging consumer tests are fixed, and the disabled CI workflows are re-enabled and green on `main`.
2. The shared messaging metrics in both libraries (ADR-0130).
3. Engagement's contracts and topics (ADR-0128).

**Phase 3:**

* **3a:** Notification's contracts and topics; the service with its user and video copies, the startup barrier (ADR-0137), the inbox, email (including the welcome email), the inbox API, and its reactions to user and video deletion.
* **3b:** email verification in Identity (ADR-0132, ADR-0133), the `email_verified` claim and the gateway check (ADR-0136).
* **3c:** live push, the broadcast fan-out, the gateway routes (ADR-0143), and the end-to-end test with two replicas.

**Phase 4:** as ADR-0156.

**Phase 5:**

* **5a:** Video's `user-deleted` consumer (ADR-0158) and the cascade end-to-end test (ADR-0160).
* **5b:** the Operations service, the replay component and the CLI (ADR-0162, ADR-0163, ADR-0164).
* **5c:** lag metrics, alerts, the dashboard, log export and the failure suite (ADR-0165 to ADR-0168).

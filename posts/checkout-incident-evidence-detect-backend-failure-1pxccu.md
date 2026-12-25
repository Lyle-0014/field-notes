# Checkout Incident Evidence: Detect Backend Failures Through Error Logs API Polling

Detect backend failures by polling the error logs API and retaining a regional checkout incident record before sending a webhook notification. The deciding constraint is evidence quality: a noisy alert that cannot distinguish a failed payment attempt from a repeated report of that attempt provides a weak basis for answering a customer's question.

TL;DR: For a Node.js backend, use an external poller to read error logs, commit the evidence and a notification intent together, and let a separate worker deliver a redacted Slack webhook message. The Go example below describes the poller's storage boundary through interfaces; it assumes an application-owned logs adapter, rather than a particular logs API or an undocumented endpoint.

This decision record takes an incident-reconstruction angle. Its proposed system is an e-commerce checkout with US and EU processing partitions, where support needs to establish which attempt failed, what evidence remains available, and whether the payment outcome still requires reconciliation. Notification volume is a secondary concern until those questions have durable answers.

## How should error logs API polling detect backend failures without losing checkout evidence?

An error message is an observation. It does not, by itself, establish the final state of a payment or ledger entry. In this design, an event saying that a checkout request failed should open an investigation record associated with an opaque attempt identifier; determining whether funds moved remains the responsibility of reconciliation against the authoritative payment and ledger records. The incident record should point to that process without claiming an outcome it cannot establish.

Preserve the distinction.

Consider a hypothetical incident with 3 error observations: 2 carry the same event identifier because a page was fetched again, while the third has a distinct event identifier but belongs to the same checkout attempt. The desired result is 2 retained observations and 1 incident candidate. Those counts describe a design example, not measured production behavior. Suppressing the second observation merely because its text resembles the first would discard potentially useful evidence; counting the repeated event as another customer failure would exaggerate impact.

Maintain separate identities for ingestion, investigation, and notification. The ingestion identity is a region-qualified source event ID; the investigation identity associates observations with a checkout attempt and an error category; the notification identity represents a particular incident state transition. A category should be stable enough to resist volatile request values, while retaining the distinction between a payment authorization error and a later ledger-posting error. Grouping documentation in Reference 1 describes how event fingerprints affect grouping, but it supplies no basis for treating a group as a financial transaction. That boundary matters.

For each retained observation, this design keeps a source event ID, opaque attempt reference, region, event timestamp, observation timestamp, release identifier, and a sanitized error category. These are proposed fields, not claims about a provider's response schema. The incident record also records the grouping-policy version and the reason a notification was created or suppressed, so a later policy change does not erase the explanation for an earlier decision. In the hypothetical replay above, support should be able to inspect both retained observations, see that they refer to the same attempt, and understand why the duplicate source event produced no additional incident transition. If reconciliation later establishes the payment outcome, append that determination with its provenance instead of rewriting the original error observation as though it had contained the answer all along. This preserves the distinction between evidence captured during the failure and knowledge acquired during investigation, which is necessary for evaluating the original alert decision fairly.

## Decision: preserve invariants across polling and delivery

The first invariant is that an acknowledged page has durable evidence. The second is that reprocessing the same regional event does not create another observation or another notification for the same incident transition. The third is that notification failure cannot silently discard a customer incident. Together, these define an exactly-once mindset within the transaction boundary, while leaving delivery uncertainty explicit.

The storage adapter must atomically apply event deduplication, incident updates, notification-intent insertion, and cursor advancement. Its unique constraints must enforce the event and notification identities; an in-memory set cannot establish those invariants after a restart.

Scope a cursor to its source, region, and query definition, and require the storage adapter to reject a competing update against an unexpected prior cursor. A filter change needs an explicit checkpoint migration or a new checkpoint namespace. Otherwise, the cursor's apparent continuity can conceal a change in what the poller was asking to see.

A cursor needs a contract.

The example requires the logs adapter to provide replayable pages with stable event IDs and a continuation position that accounts for records arriving late. If the actual source offers only timestamp filtering, the implementation needs a documented lateness bound and an overlapping reread with deduplication; without such a bound, it cannot promise complete reconstruction. Test that assumption before choosing the adapter. Sorting by an event timestamp alone does not satisfy the proposed contract.

Notification delivery has a separate failure boundary. If the receiving endpoint accepts a message and the worker crashes before recording the receipt, a retry can repeat the message unless the receiver offers a suitable deduplication contract. The local transaction cannot settle that remote ambiguity. Record delivery attempts and outcomes, include an opaque incident reference in each message, and avoid describing webhook delivery as exactly once. The payment operation's idempotency contract must remain separate from the alert worker's retry policy.

For regional handling, this design keeps evidence, checkpoints, and pending notifications in the originating partition, then allows only an approved summary to cross the messaging boundary. That is a proposed control, not a conclusion that US or EU processing is legally compliant. Reference 2 establishes a right to erasure with conditions and exceptions; a regional storage label or an audit requirement alone cannot determine whether a particular retained field may lawfully remain. The retention policy needs a documented purpose, deletion behavior, and review of applicable obligations.

## Options judged by signal quality and retained context

The decision favors a durable incident projection because the job is to reconstruct a customer incident. It accepts additional state and operational work in exchange for keeping the evidence needed to explain a notification.

| Option | Signal quality | Reconstruction boundary | Operational trade-off |
| --- | --- | --- | --- |
| Forward every matching log directly | Repeated observations can produce repeated notifications | Context depends on what remains in the source logs | Small delivery path; weak separation between ingestion and notification |
| Group errors and send a periodic count | Reduces repeated messages within the chosen grouping policy | Counts alone cannot recover individual checkout attempts | Useful for aggregate investigation; requires separate evidence retention |
| Retain events, project incidents, and queue delivery | Separates observation counts from incident transitions | Keeps selected evidence and the explanation for notification decisions | Requires transactions, uniqueness constraints, retention rules, and worker supervision |

A count cannot explain an individual checkout attempt.

A periodic count can be a good operational signal, but its value depends on what question the responder needs to answer. For this checkout workflow, the minimum useful message identifies the incident, its region, the affected operation, and whether reconciliation is pending; the detail needed to inspect a particular customer's attempt belongs in an access-controlled investigation record.

## Critical path: commit evidence before advancing the cursor

The following Go code specifies the core polling boundary. It is intentionally an interface-level example: implement the logs adapter against the chosen source's documented pagination contract, and implement CommitPage as one database transaction. It does not assume that a Node.js application's error output already contains the fields required by this design.

```go
package incident

import (
    "context"
    "errors"
    "time"
)

type Event struct {
    ID             string
    AttemptRef     string
    Region         string
    Category       string
    Release        string
    OccurredAt     time.Time
    ObservedAt     time.Time
}

type Page struct {
    Events []Event
    Next   string
}

type Logs interface {
    // Read must satisfy the documented replay and lateness contract.
    Read(context.Context, string, string) (Page, error)
}

type Store interface {
    // Checkpoint must initialize a missing regional checkpoint safely.
    Checkpoint(context.Context, string) (string, error)

    // CommitPage atomically deduplicates regional event IDs, updates
    // incidents, inserts unique notification intents, and advances
    // the checkpoint only if its current value equals expected.
    // It returns an error on a checkpoint conflict.
    CommitPage(ctx context.Context, region, expected, next string,
        events []Event) error
}

func PollOnce(ctx context.Context, region string, logs Logs, store Store) error {
    if region == "" {
        return errors.New("missing region")
    }
    cursor, err := store.Checkpoint(ctx, region)
    if err != nil {
        return err
    }
    page, err := logs.Read(ctx, region, cursor)
    if err != nil {
        return err
    }
    for _, event := range page.Events {
        if event.ID == "" || event.AttemptRef == "" ||
            event.Category == "" || event.Region != region {
            return errors.New("page violates incident evidence contract")
        }
    }
    return store.CommitPage(ctx, region, cursor, page.Next, page.Events)
}
```

A failed page validation leaves the checkpoint unchanged. That preserves the opportunity to investigate, but a permanently malformed event can stop forward progress; the deployment therefore needs an operator-visible quarantine procedure that records the rejected evidence, its reason, and the authorized checkpoint decision. Dropping a malformed record without a trace would undermine the audit trail the design exists to retain.

The delivery worker consumes committed notification intents and constructs an allowlisted message, excluding raw error bodies, payment credentials, and webhook secrets. Its HTTP adapter must use the receiving service's documented payload and response contract, distinguish accepted delivery from uncertain delivery, and retain retry state. This note leaves that wire format unspecified because no universal logs API or webhook payload follows from the interfaces above. It makes the boundary reviewable without inventing an integration.

Deploy by first producing incident projections with delivery disabled, then inspect representative checkout records and suppression reasons before enabling notifications for a region. This proposed review step is especially useful when a new release changes error categories: the same underlying failure should not unexpectedly become several unrelated incident groups merely because its text changed. Version the grouping policy and preserve earlier decisions.

## Rejected option and conditions for revisiting the decision

Direct forwarding of every error to a webhook is rejected for customer incident reconstruction because it couples evidence ingestion to message delivery and supplies no transaction boundary for preserving the reason an alert was emitted. It remains a valid choice for a disposable development environment where the operator only needs immediate feedback and accepts that the message history is incomplete.

Verify the chosen design with failure injection: replay a committed page, crash before its transaction commits, crash after remote delivery but before receipt storage, and present a late event under the adapter's stated contract. Also test a regional mismatch and an erasure request that reaches retained evidence and queued summaries. The expected properties are stable event counts after replay, preserved pending intents after restart, visible delivery ambiguity, and a deletion process whose documented scope includes derived records. These are acceptance criteria, not reported test results.

Monitor checkpoint age, rejected-page counts, pending-intent age, and the ratio of observations to incident transitions. A quiet notification channel can coexist with a stalled poller, so health reporting needs a path independent of the delivery queue it supervises. Storage volume and responder attention are both budgets: retain the smallest evidence set that supports the reconstruction question and the approved retention purpose, then evaluate grouping quality against real investigation outcomes.

The resulting decision is to preserve auditable checkout evidence first, derive incident transitions second, and notify from durable intent. Revisit it if the source cannot supply replayable observations, if the selected fields cannot resolve customer incidents, or if retention review disallows the proposed evidence set. A smaller, defensible record is more useful than a detailed record whose meaning or lawful retention cannot be explained.

## References

1. Event grouping and fingerprint mechanics: https://docs.sentry.io/concepts/data-management/event-grouping/
2. GDPR Article 17, right to erasure and its conditions and exceptions: https://gdpr-info.eu/art-17-gdpr/

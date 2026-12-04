# Auditable Healthtech Kill Switch Decisions (Feature Flag Rollout and Health Monitoring)

Use a feature flag kill switch that records admission decisions, and pair it with health monitoring that distinguishes stopped work from recovered service. For a small healthtech SaaS, the deciding constraint is whether the evidence can reconstruct a customer incident after containment: a quiet error graph cannot establish which reminder jobs entered the system, which were suppressed, or which remain eligible for reconciliation.

TL;DR: make disabling the feature an auditable admission boundary, retain a minimal record for each logical operation, and assess recovery independently. This note proposes that design for a failed appointment-reminder rollout; its central trade-off is signal quality versus noise, with idempotency and audit trails taking precedence over exhaustive request logging.

## Decision: preserve the admission boundary

Consider a proposed reminder service whose API schedules work and whose worker later delivers it. A customer reports that reminders behaved incorrectly during a rollout. The operational question is how to disable the broken feature quickly, but the evidentiary question is harder: did the service accept a particular operation before the switch changed, reject it afterward, or accept it twice through a retry? Treat those as different outcomes. A backend written in Node.js has the same boundary problem; the Go example below expresses the storage contract without depending on a runtime-specific flag client.

The proposed decision is to put the authoritative feature state, admission receipt, and pending-work record behind one transactional boundary. Define an operation key scoped to a tenant and the logical reminder action, and bind it to the accepted payload identity so that a reused key with different input produces a conflict. A repeated matching operation returns its existing receipt, including its original flag revision. It does not create new work.

Keep the receipt.

That receipt should contain an opaque operation key, a restricted tenant reference, the observed flag revision, the admission outcome, and a server timestamp. Record the reason for a flag transition separately, with its actor and revision, so investigators can relate control changes to operation decisions without copying an entire control-plane history into every log line. These are proposed fields, not a regulatory checklist. Their purpose is to answer a finite set of questions with a small, interpretable record.

## How should a feature flag kill switch behave during an outage?

Define the invariant narrowly: after a disable transaction commits, a new operation cannot be admitted against the old enabled revision. Enforcing that claim requires admission and flag updates to serialize through the same authority; merely reading a flag before inserting a job leaves a race in which the switch changes between the read and the write. A local cache introduces another boundary. If instances can admit from cached state, the system needs a stated staleness allowance and evidence of the revision each instance used, and it cannot promise the immediate invariant above.

Already accepted work is different.

Consider 2 concurrent transactions in a proposed failure-injection test: one admits a reminder, while the other disables admissions. If admission obtains the serialization position first, its receipt records the enabled revision and its work remains eligible for dispatch under the stated policy; if disable obtains that position first, admission records a suppressed outcome against the disabled revision. Now add a lost acknowledgment and a client retry after disable has completed. The retry must retrieve the first receipt before making a fresh gate decision, because returning a new suppressed outcome for work already accepted would hide a pending delivery from the customer and from the incident responder. This is a concrete trap in an otherwise plausible implementation: checking the current flag before looking up the idempotency key confuses the state of the service now with the outcome of an earlier operation. The proposed transaction contract therefore resolves an existing operation identity first, checks that its payload reference matches, and returns the original receipt regardless of subsequent flag changes. Only a new identity reaches the current admission decision. Reconciliation depends on that ordering.

For this design, disabling stops new admissions; it does not cancel accepted jobs or undo a delivery. If containment must also pause dispatch, define a separate dispatch gate and record its decisions. A worker can pass that gate immediately before a disable and still finish an external request afterward, so the incident record must distinguish authorization to send, an attempted send, and confirmed completion. There is no useful exactly-once claim that erases that uncertainty.

Use an exactly-once mindset for the logical operation while documenting where physical execution may repeat. When a worker loses an acknowledgment after an external side effect, reconciliation must examine the existing receipt and downstream evidence before retrying; a unique database key alone cannot make an external delivery occur exactly once. This is the same correctness concern that makes duplicate ledger entries unacceptable, applied here to customer-visible reminder actions rather than money movement.

## Compare the evidence boundaries before choosing the switch

The comparison concerns proposed deployment patterns, rather than products. Operational simplicity matters for a small team, but it must be assessed against the guarantee the incident responder will later have to defend.

| Proposed pattern | Containment boundary | Evidence and noise trade-off |
| --- | --- | --- |
| Configuration change followed by deployment | Each running process adopts the changed configuration through the release procedure | Few control changes to inspect, but deployment progress must establish which processes had changed |
| In-process flag with cached updates | Each process acts on its observed revision | Fast local decisions; revision evidence and a staleness policy are necessary to interpret disagreements |
| Transactional admission flag with durable receipts | Flag changes serialize with new admissions in the same authority | Stronger reconstruction of accepted work, at the cost of storage coupling and an admission dependency |

Choose the transactional pattern here because the job is reconstructing a customer incident, and a sampled trace cannot substitute for a complete admission history. This choice intentionally makes that authority part of availability: when it cannot commit a receipt and pending-work record, the proposed service rejects new admission rather than proceeding without evidence. The client receives an explicit failure and may retry with the same operation key.

The Twelve-Factor logging guidance treats logs as event streams. Apply that separation by emitting diagnostic events for aggregation while retaining the authoritative receipt in the transactional store; a stream consumer can fall behind without changing whether an operation was accepted. Log ingestion can also be a metered resource, as the cited pricing documentation illustrates, but the reason to avoid payload dumps is primarily evidence quality and data exposure. Price does not establish what an investigation needs.

## Critical path: commit a receipt before acknowledging acceptance

The following Go boundary sketch makes the required storage behavior explicit. The Store implementation is deliberately outside the example: its transaction must serialize with flag changes, enforce operation-key uniqueness and payload consistency, and atomically create the receipt and pending-work record only when admission is enabled. A disabled result also receives a durable receipt; an identical retry returns that result, so a deliberate later attempt requires a new operation key.

```go
package admission

import (
    "context"
    "errors"
)

var ErrEvidenceUnavailable = errors.New("admission evidence unavailable")

type Attempt struct {
    TenantRef   string
    OperationID string
    PayloadRef  string
}

type Receipt struct {
    OperationID string
    Revision    uint64
    Accepted    bool
}

type Store interface {
    // AdmitOnce serializes with flag updates and commits evidence.
    // Matching retries return the original receipt without new work.
    // Conflicting payload references return an error.
    AdmitOnce(context.Context, Attempt) (Receipt, error)
}

func Admit(ctx context.Context, store Store, attempt Attempt) (Receipt, error) {
    if attempt.TenantRef == "" || attempt.OperationID == "" || attempt.PayloadRef == "" {
        return Receipt{}, errors.New("missing admission identity")
    }
    receipt, err := store.AdmitOnce(ctx, attempt)
    if err != nil {
        return Receipt{}, errors.Join(ErrEvidenceUnavailable, err)
    }
    return receipt, nil
}
```

A successful return means that an admission decision was committed, not that a reminder was delivered. The caller must inspect Accepted. A storage error produces an unknown admission outcome from the caller's perspective, because the commit may have completed before its acknowledgment was lost; retrying the same identity lets the store resolve that ambiguity without scheduling a second job. The wrapper classifies all store errors conservatively; a production transport should separately map a payload conflict to a non-retryable response.

The important test is the interleaving. Run admission concurrently with disable, then verify that each committed receipt belongs to a valid serialization order and that no later admission uses the superseded revision. Repeat an operation after dropping the commit acknowledgment. There should still be 1 logical work record. Also rehearse a worker interruption after an external send: the expected result is a visible reconciliation case, not an unsupported assertion that delivery never happened.

An empty error graph is not a recovery criterion. Require evidence that the repaired path can complete its intended work.

## Operate for reconstruction, then document the rejected option

Health monitoring should observe the admission authority, the ordinary service path, and the reminder dispatch path separately. After a disable, declining reminder errors can mean that no reminders are being attempted. Compare admitted, suppressed, pending, completed, and unresolved operations for the affected cohort, with the flag revision available in restricted diagnostic records. Keep tenant and operation identities out of metric labels; use aggregate counters for detection and the receipt index for investigation. A healthy unrelated endpoint is insufficient evidence of reminder recovery.

Define the retention window from the incident-reporting and reconciliation workflow, then have the responsible privacy and legal owners review the data classes, access policy, and deletion behavior. This architecture does not establish HIPAA compliance or justify indefinite retention. Opaque references can remain linkable through other records, so avoid patient names, appointment descriptions, message bodies, and credentials in diagnostic events, and restrict the mapping needed for authorized reconstruction. Record access to that evidence as part of its audit trail.

Before rollout, assign an owner for disabling admissions, another explicit responsibility for resolving accepted work, and a recovery procedure that reconciles pending operations before reopening the gate. A small team may give both responsibilities to 1 person; the distinction still belongs in the runbook. Reopening should create a new control revision and follow a reviewed health check, because an absence of error events while the feature is disabled says little about whether the repaired path is ready.

The rejected option is to rely entirely on a configuration redeploy and sampled request logs. It remains reasonable for a low-impact feature whose accepted work is reconstructible from another authoritative record and whose release procedure meets the required containment delay. For this reminder scenario, however, choose the boundary that preserves explainable operation outcomes: stop new admission, account for previously accepted work, and retain enough restricted evidence to reconcile the customer's report.

## References

- The Twelve-Factor App, Logs: https://12factor.net/logs
- Log ingestion metering reference: https://aws.amazon.com/cloudwatch/pricing/

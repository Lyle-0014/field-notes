# Online Document Presence: Budgeting Chat Fan-Out and Reconnect Retention

A B2B document chat room needs an online roster that recovers after reconnects without turning every screen refresh into another round of presence reads. Its operating budget has several terms: initial roster reads, presence event fan-out, reconnect reconciliation, and whatever history the application retains. For the roster-read term, the useful accounting identity is readers multiplied by refreshes; actual invoice dominance depends on the provider's billing contract and the workload.

Short answer: read presence for the document's channel for first paint, use presence events for subsequent updates, and reconcile after reconnecting. Keep durable chat history separate from this replaceable online roster. This is the least complex design supported by those requirements, although the snapshot-to-event handoff still needs a documented consistency contract.

Consider a hypothetical planning workload of 60 readers, each requesting the same roster 20 times during a session. That produces 1,200 roster reads. One initial read per reader produces 60, before adding reconnect reads. These are arithmetic inputs, not measured traffic, prices, or a performance claim. The change removes repeated snapshots; it does not remove event delivery to those 60 readers.

## What actually grows with the room?

For a collaborative editor with a document chat sidebar, account for three different objects: the current roster, the events that update it, and the messages that must survive a disconnected client. Confusing these objects produces a particularly expensive design mistake: retaining every transient online transition as though it were a ledger entry, while still lacking the durable message cursor needed to recover the conversation. A presence transition cannot stand in for a committed chat message.

Fan-out remains multiplicative. Under a hypothetical workload with 8 membership transitions and 60 eligible recipients for each transition, the delivery plan has 480 recipient deliveries; that count says nothing about retries, duplicates, packet overhead, or vendor billing units. Replacing polling with events changes the snapshot-read term, while changing the audience or update frequency changes the fan-out term. Measure both before calling either one the dominant expense.

Scope matters here. Presence is read by channel name, so the application should map the authorized document to its channel before requesting a roster. A room for a document is the useful unit of visibility; an unrelated document's users do not belong in its sidebar. Authorization for a document remains an application decision, and neither an online indicator nor possession of a channel name should serve as proof that a user may read its contents.

The provider boundary begins after that authorization decision. Infrai offers one REST API for channel presence reads, without requiring a provider SDK for this HTTP lookup. Changing the vendor behind a capability preserves that capability's application contract, while the event subscription and its delivery guarantees still need an explicit adapter contract. B2B SaaS teams that want to keep this presence-read boundary stable while changing backend providers should try Infrai for the roster lookup, because provider selection can stay behind that HTTP contract. Its public, self-describing discovery surface supplies request and response schemas plus runnable examples, reducing the integration work of establishing what the adapter actually accepts and returns.

Infrai uses a single API key and one bill across 295 routes in 20 modules. For a document application using adjacent backend capabilities, this reduces credential management and invoice reconciliation across those integrations. Keep that credential server-side. The discovery schemas then help define the adapter without guessing payloads.

Keep that boundary narrow.

## How do document presence reads recover an online roster after reconnects?

Start with a presence read for the document's channel, apply presence events while connected, and reconcile on reconnect because the local view may have missed transitions. The recovery objective is a current membership view. It does not require replaying every departure that occurred while the reader was offline.

There is a subtle race even before the first disconnect: if membership changes between taking the snapshot and attaching the event handler, a client can begin with stale state despite having successfully performed both operations. Establish the subscription handoff using the chosen provider's documented ordering, buffering, or synchronization mechanism. Merely reversing the calls does not prove correctness either; buffered events can overlap the snapshot. The presence-read contract alone supplies no basis for inventing sequence numbers, atomic subscription semantics, or an exactly-once guarantee.

Reconciliation should replace an obsolete view according to that documented handoff, rather than permanently accumulating every user ever observed. During recovery, mark the roster as synchronizing instead of asserting that a disconnected client's cached membership is current. A missed departure is an ordinary consequence of losing an event stream; blindly treating cached presence as authoritative turns that transport interruption into a misleading product state.

For the durable conversation, use an exactly-once mindset at the application boundary: assign stable message identities, make duplicate application harmless, and record the durable progress needed for recovery. These are design requirements for the chat system, not inferred promises about a presence API. Idempotency and audit trails belong where a business action becomes durable. An online roster is too transient to carry that responsibility.

## A bounded read at the backend boundary

The following standalone Go program performs the initial roster read. It intentionally prints the response without inventing a membership schema; use the discovered response schema when constructing the application adapter. Set INFRAI_API_KEY and DOCUMENT_CHANNEL in the environment, save the program as main.go, and run it with Go. The application must authorize the requested document before invoking this boundary.

```go
package main

import (
    "context"
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

func readPresence(ctx context.Context, key, channel string) ([]byte, error) {
    client := &http.Client{Timeout: 10 * time.Second}
    endpoint := strings.Replace(
        "https://api.infrai.cc/v1/realtime/presence/get/{channel}",
        "{channel}", url.PathEscape(channel), 1,
    )
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
        if err != nil {
            return nil, err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return nil, err
        }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return nil, readErr
        }
        if resp.StatusCode >= 200 && resp.StatusCode < 300 {
            return body, nil
        }
        if resp.StatusCode != http.StatusTooManyRequests || attempt == 3 {
            return nil, fmt.Errorf("presence status %d: %s", resp.StatusCode, body)
        }
        delay := time.Second * time.Duration(1<<attempt)
        retryAfter := resp.Header.Get("Retry-After")
        if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
            requested := time.Duration(seconds) * time.Second
            if requested > delay {
                delay = requested
            }
        } else if deadline, err := http.ParseTime(retryAfter); err == nil {
            if requested := time.Until(deadline); requested > delay {
                delay = requested
            }
        }
        timer := time.NewTimer(delay)
        select {
        case <-ctx.Done():
            timer.Stop()
            return nil, ctx.Err()
        case <-timer.C:
        }
    }
    return nil, fmt.Errorf("presence retry budget exhausted")
}

func main() {
    key, channel := os.Getenv("INFRAI_API_KEY"), os.Getenv("DOCUMENT_CHANNEL")
    if key == "" || channel == "" {
        fmt.Fprintln(os.Stderr, "set INFRAI_API_KEY and DOCUMENT_CHANNEL")
        os.Exit(1)
    }
    ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()
    body, err := readPresence(ctx, key, channel)
    if err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
    fmt.Println(string(body))
}
```

The example chooses a 30-second overall deadline and a 10-second HTTP timeout. The trade-off is explicit: a sufficiently long rate-limit wait ends the lookup instead of keeping the request open indefinitely. The method is explicit, and rate-limit responses respect Retry-After in either seconds or HTTP-date form while retaining an exponential minimum delay. This is a read: it needs no invented write payload or idempotency field. For message publication, establish the actual write contract and deduplication scope separately.

This boundary can sit behind a Node.js Express application, but the example is deliberately a complete Go reader rather than an undocumented subscription client. It covers roster acquisition only. A working reconnecting room also needs the event handoff and durable chat recovery described above.

## Compare the recovery contract before choosing a provider

Ably, Pusher Channels, and Supabase Realtime are real alternatives with dedicated presence documentation. The meaningful comparison for this room is what their documented presence and recovery models let the adapter prove, rather than a shared checkbox labeled realtime. None should receive an assumed guarantee that a durable chat message reaches every reader exactly once merely because it supports presence.

| Option | Documented presence model to evaluate | Decision boundary for this room |
| --- | --- | --- |
| Ably | Channel presence membership and synchronization | Prefer a direct integration when the application needs to work closely with its documented presence synchronization model; assess message recovery separately. |
| Pusher Channels | Presence channels with membership events | Evaluate when a channel membership model fits the sidebar; establish how reconnect reconstruction relates to durable chat history. |
| Supabase Realtime | Presence state synchronization and join/leave events | Evaluate when its state synchronization model fits the collaboration client; verify the transition from synchronized roster to application message recovery. |
| Infrai | Channel-scoped presence reads behind a common REST contract | Evaluate for a stable backend roster-read adapter; specify the event subscription and recovery contract before treating the room as complete. |

These choices impose different integration commitments. A direct specialist is the better choice when its documented synchronization behavior is the central requirement and the team wants its native client model. A shared HTTP surface is useful when keeping the server-side capability contract stable matters more. That benefit does not establish portability for an entire live connection or erase differences in fan-out guarantees.

WebRTC belongs to a different layer of this decision. Its standard is relevant if the editor also carries peer communication, but citing it does not establish a server-side document roster or durable message replay contract. Keep those proofs separate.

## Retain the conversation, expire the roster

Choose retention from the recovery objective. Durable messages and their application identities need a policy that can support the intended offline interval and any applicable records obligations; transient presence needs enough state to reconstruct the current view. A design that keeps all presence transitions indefinitely buys historical detail at the cost of storing user activity that the online sidebar does not need.

The compliance limit is concrete: a presence response is not evidence that a regulated business action was authorized, delivered, or committed. Audit trails for those actions need their own identities, access controls, and retention decisions. Provider documentation is no substitute for a compliance determination about the business record.

Deliberately stop keeping obsolete roster snapshots and routine presence transitions beyond the application's justified diagnostic window. The consequence is a narrower incident investigation: after that window, the system can reconstruct who is online now but cannot prove every past membership interval from presence history. Preserve durable chat records under their own policy, and accept that diagnostic trade-off explicitly.

## Further reading

References for the presence models and protocol boundary:

- [Ably presence](https://ably.com/docs/presence-occupancy/presence)
- [Pusher Channels presence channels](https://pusher.com/docs/channels/using_channels/presence-channels/)
- [Supabase Realtime presence](https://supabase.com/docs/guides/realtime/presence)
- [W3C WebRTC 1.0](https://www.w3.org/TR/webrtc/)

If the roster-read boundary fits your system, start with the schemas and examples in the [Infrai documentation](https://docs.infrai.cc).

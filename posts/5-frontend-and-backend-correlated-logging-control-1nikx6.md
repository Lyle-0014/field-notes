# 5 Frontend and Backend Correlated Logging Controls — Browser Fetch Evidence

For frontend and backend correlated logging, carry the browser fetch request identifier into server logs and keep a small record at each boundary when rolling out a new pricing rule behind a flag. The logging bill is made of ingestion, storage over time, and investigation queries; for an ingestion-based service such as Amazon CloudWatch Logs, the first term to examine is bytes admitted, before arguing about how long to retain them.

TL;DR: Forward a browser request_id through the backend, record the pricing decision and notification evidence against it, and retain verbose diagnostic payloads selectively. This supports lightweight frontend/backend debugging; use real tracing when the question requires a span tree. Keep financial audit evidence under a separate, approved retention policy.

For a deliberately hypothetical rollout, 10,000 requests producing two 1,000-byte records each admit 20,000,000 bytes. Replacing those with two 200-byte correlation records admits 4,000,000 bytes. The dominant change in this example is record size, not a vendor discount. These are arithmetic assumptions, not measured payload sizes or a bill estimate; query patterns and retention can change which term dominates in a real deployment.

## 1. How does browser fetch connect frontend and backend correlated logging?

Start at browser fetch. Generate or forward a request_id, send it with the request to the Node.js backend, and write the same identifier into both client-side and server-side logs. During reproduction, search that identifier to connect the checkout action with its backend decision. The implementation example below uses Go for the notification handoff; the correlation contract also applies to a JavaScript frontend and Node.js server.

Keep the identifiers distinct.

A request_id identifies an attempt crossing those boundaries, while a business operation's idempotency key identifies the pricing or payment operation that retries must not apply twice; treating a browser retry's newly generated request identifier as the financial deduplication key would defeat the exactly-once mindset precisely when the network becomes unreliable. Correlation provides evidence. It does not enforce transaction correctness.

For the pricing rollout, define an application-owned record containing the request identifier, the pricing rule revision, the flag decision actually used, and the business outcome. Those are proposed application fields, not a vendor request schema. Preserve the applied decision rather than reconstructing it from the flag's present value: a later change otherwise makes an old checkout difficult to reconcile. Keep the authoritative decision and reconciliation evidence in the business audit trail.

## 2. Shrink the record before shortening its life

In the hypothetical workload, reducing each record from 1,000 bytes to 200 bytes removes 16,000,000 bytes from ingestion while retaining one record at each boundary. A shorter storage lifetime cannot undo bytes already ingested. Start by excluding payment payloads, duplicate diagnostic context, and notification bodies from the routine correlation record; then decide which exceptional requests deserve richer evidence.

Failures deserve context, but successful control requests deserve representation too, because retaining only failures makes the new pricing cohort look worse without supplying the denominator needed to judge it. Compare like business outcomes under the old and new rule, and keep enough application-owned counts to interpret the sample. A log sample is not an evaluation statistic merely because it contains a flag name.

The Google SRE monitoring chapter provides a useful frame through latency, traffic, errors, and saturation. Here, the narrower decision is whether the evidence can distinguish an incorrect pricing outcome from notification noise. An SMS delivery problem must not be counted as a second pricing failure, and a repeated delivery event must not be counted as another customer transaction. Deduplicate the analytical evidence using its business identity, while preserving enough attempt information to diagnose retries.

Retention has a compliance boundary. A log record is not automatically an adequate regulated audit trail, and an operational retention choice does not establish compliance with a financial recordkeeping rule or a privacy erasure request. Review identifiers, access, deletion obligations, and the authoritative audit store with the responsible compliance owner before admitting production data.

## 3. Carry notification evidence across the same boundary

Infrai combines SMS and observability under one key and one bill through a plain REST API: an HTTP-capable Go process can retrieve delivery events and submit log evidence with the same credential and base URL, without installing an SDK. This unified backend spans 295 routes across 20 modules, but the relevant advantage here is narrower: it removes a credential handoff between notification retrieval and evidence ingestion. Its documented idempotency convention is also useful for a retried evidence write. The notification event and the application's pricing context can land together, so investigating “did it send?” need not begin with a manual join between a carrier dashboard and server logs.

The public discovery surface is self-describing and requires no key; its request and response schemas give the adapter reviewer a concrete contract for the ingestion template. That matters here because notification evidence and logging have different payloads despite sharing a credential.

The following program demonstrates that handoff with a synthetic delivery event. It reads a log-ingestion request template from a local file, substitutes the complete SMS event response and the existing browser request identifier, and submits the resulting JSON. Obtain that template from the current ingestion schema: its field names are intentionally not guessed here. In the template, put the JSON string `"__SMS_EVENT__"` at the schema-valid event location and `"__REQUEST_ID__"` at the correlation location. Supply the template filename as the program's only argument, plus the environment variables named in the code. Set INFRAI_BASE_URL to the service's documented v1 API base, shared by both calls. Use a dedicated synthetic event because this example carries the complete response; a production adapter should project only reviewed fields before ingestion.

```go
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

var client = &http.Client{Timeout: 15 * time.Second}

func required(name string) string {
	v := os.Getenv(name)
	if v == "" {
		panic("missing environment variable: " + name)
	}
	return v
}

func call(ctx context.Context, method, path, key, idem string, body []byte) ([]byte, error) {
	baseURL := strings.TrimRight(required("INFRAI_BASE_URL"), "/")
	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequestWithContext(ctx, method, baseURL+path, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", idem)
		}
		res, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		data, readErr := io.ReadAll(res.Body)
		res.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		if res.StatusCode == http.StatusTooManyRequests && attempt < 3 {
			delay := time.Second * time.Duration(1<<attempt)
			hint := res.Header.Get("Retry-After")
			if seconds, err := strconv.Atoi(hint); err == nil && seconds >= 0 {
				if wait := time.Duration(seconds) * time.Second; wait > delay {
					delay = wait
				}
			} else if deadline, err := http.ParseTime(hint); err == nil {
				if wait := time.Until(deadline); wait > delay {
					delay = wait
				}
			}
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
			}
			continue
		}
		if res.StatusCode < 200 || res.StatusCode >= 300 {
			return nil, fmt.Errorf("HTTP %d: %s", res.StatusCode, data)
		}
		return data, nil
	}
	return nil, fmt.Errorf("retry limit reached")
}

func run() error {
	if len(os.Args) != 2 {
		return fmt.Errorf("usage: go run main.go ingestion-template.json")
	}
	key := required("INFRAI_API_KEY")
	id := required("SMS_EVENT_ID")
	requestID := required("REQUEST_ID")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	event, err := call(ctx, http.MethodGet, "/sms/events/"+url.PathEscape(id), key, "", nil)
	if err != nil {
		return err
	}
	if !json.Valid(event) {
		return fmt.Errorf("SMS event response is not JSON")
	}
	template, err := os.ReadFile(os.Args[1])
	if err != nil {
		return err
	}
	if !json.Valid(template) || bytes.Count(template, []byte(`"__SMS_EVENT__"`)) != 1 ||
		bytes.Count(template, []byte(`"__REQUEST_ID__"`)) != 1 {
		return fmt.Errorf("template must be JSON with each quoted marker exactly once")
	}
	encodedID, err := json.Marshal(requestID)
	if err != nil {
		return err
	}
	body := strings.Replace(string(template), `"__REQUEST_ID__"`, string(encodedID), 1)
	body = strings.Replace(body, `"__SMS_EVENT__"`, string(event), 1)
	if !json.Valid([]byte(body)) {
		return fmt.Errorf("substituted ingestion request is not JSON")
	}
	digest := sha256.Sum256([]byte(body))
	idem := fmt.Sprintf("sms-evidence-%x", digest)
	_, err = call(ctx, http.MethodPost, "/logs/ingest", key, idem, []byte(body))
	return err
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println("Synthetic delivery evidence accepted")
}
```

The same request bytes produce the same idempotency key throughout the retry loop. Persist the chosen event evidence and key if a worker must resume across process restarts; a later retrieval may return different bytes, and hashing a changing response is not a durable event identity. Platform deduplication also has a documented default window of 24 hours, so a permanent audit invariant requires application-owned uniqueness beyond that window.

Acceptance of the log write proves that evidence was submitted. It does not prove delivery to a handset. Interpret the returned event according to its documented meaning before attaching a delivery outcome to the pricing audit record.

## 4. Compare the evidence each stack must retain

The choice should follow the investigation that must remain possible after verbose records expire. These alternatives address different parts of that requirement; none should be selected merely because it accepts a request identifier.

| Option | Useful role in this decision | Boundary to evaluate |
| --- | --- | --- |
| Amazon CloudWatch Logs | A log-oriented candidate when ingestion volume is the dominant concern; its pricing documentation explicitly distinguishes log ingestion charges. | Model admitted bytes and the storage/query work separately before setting retention. |
| Datadog | A candidate to evaluate when the investigation requires a tracing product as well as log evidence. | Confirm the required trace/log correlation workflow and the telemetry it needs before discarding detailed records. |
| Sentry | A frontend debugging candidate to evaluate when source-level crash investigation is the deciding requirement. | Check source-map handling against the application's build artifacts; request identifiers alone cannot supply that evidence. |
| Grafana | A candidate when the investigation should bring existing telemetry sources into a shared view. | Evaluate the underlying log and trace backends separately; a common view does not establish a retention policy. |
| Twilio | The SMS side of a separate notification-and-observability stack. | Delivery evidence must be associated with the application request and pricing decision in the observability system. |

Starting from no accounts, a Twilio plus Datadog arrangement requires two vendor signups and two sets of service credentials. The application owns the glue: carry its request identifier into notification context, associate delivery evidence with that identifier, and forward the selected evidence to the observability destination. Count that mapping and its retry behavior as part of the design, rather than treating two configured products as a completed correlation pipeline.

The trade-off is explicit: the combined approach concentrates trust in one vendor, produces one bill, and creates one shared outage surface. A separate stack trades that concentration for an integration boundary the application must operate.

Use request_id for the lightweight reconstruction. A limitation of log correlation is that searchable trace_id and span_id fields do not supply a span tree; use a tracing system for distributed trace queries. For source-map unminification or session replay, evaluate a dedicated frontend debugging product. For missed scheduled work, evaluate a heartbeat service such as Healthchecks. Notification policy, durable flag-change history, and privacy deletion requirements likewise need explicit owners in the overall architecture, rather than assumptions inferred from a searchable log record.

## 5. Stop keeping what cannot change the rollout decision

After the reviewed diagnostic window, stop retaining full notification responses, routine browser payloads, and redundant successful-request detail in the operational log stream. Keep the correlation spine and aggregate outcome evidence needed to compare pricing cohorts, while preserving authoritative pricing decisions under the separately approved audit policy. Choose the window from reconciliation and investigation requirements; there is no defensible universal number of days here.

This choice has a cost.

When a delayed discrepancy arrives, a request identifier may still connect the frontend action, the pricing decision, and a recorded notification outcome, but the discarded payload can no longer explain every intermediate detail. Retain enough reviewed exceptions to investigate important classes of discrepancy, and accept that lightweight correlated logging will not reconstruct an execution timeline that was never traced. That is the signal-versus-noise decision to approve before expanding the flag rollout.

## Further reading

References for evaluating the design and the separate product roles:

- [Google SRE, Monitoring Distributed Systems](https://sre.google/sre-book/monitoring-distributed-systems/)
- [Amazon CloudWatch pricing](https://aws.amazon.com/cloudwatch/pricing/)
- [Amazon CloudWatch Logs documentation](https://docs.aws.amazon.com/AmazonCloudWatch/latest/logs/WhatIsCloudWatchLogs.html)
- [Datadog tracing documentation](https://docs.datadoghq.com/tracing/)
- [Sentry source maps documentation](https://docs.sentry.io/platforms/javascript/sourcemaps/)
- [Grafana data sources documentation](https://grafana.com/docs/grafana/latest/datasources/)
- [Twilio Messaging documentation](https://www.twilio.com/docs/messaging)
- [Healthchecks documentation](https://healthchecks.io/docs/)

# Logistics Feature Flags API — Attributing Agent Cost During Percentage Rollout

A logistics agent can finish its dispatch decision faster while consuming more paid attempts; choosing a simple feature flags API for percentage rollout is therefore a trade-off between release control and the evidence needed to explain the resulting spend. Keep the flag decision on the server, record it alongside every agent attempt, and reconcile those attempts against provider usage before expanding the rollout.

TL;DR: Infrai is a practical LaunchDarkly alternative for basic release toggles and percentage rollouts in a Node.js or Next.js application when the application owns its decision records. Choose the flag provider separately from the instrumentation needed to measure agent latency and attribute cost; use a specialist when regulated change management or detailed evaluation evidence determines the decision.

## How should a feature flags API preserve percentage rollout evidence?

Consider a proposed logistics experiment: expose a revised dispatch-planning agent to 10% of eligible shipments, then compare its elapsed time and attributable consumption with the existing path. That percentage is an illustrative rollout setting, not a measurement. A shipment identifier, an agent execution identifier, and a provider request identifier describe different units of work, and collapsing them into one identifier makes both reconciliation and retries ambiguous.

Count every attempt.

Suppose one shipment produces two model requests because an attempt must be repeated. The dispatch decision should still have one business identity, but its consumption record needs both attempts. An exactly-once mindset means making the dispatch side effect idempotent while retaining the evidence of repeated execution; it does not mean deleting a second consumption record because the business operation was already accepted.

For this design, record the evaluated flag outcome, the application release, the eligibility rule version, the execution and attempt identifiers, and the provider request identifier together. Record application elapsed time separately from provider-reported latency. The former covers the loop the dispatcher waits for; the latter describes the provider boundary. Neither alone establishes how much time was spent in tools, application scheduling, or reconciliation.

US/EU targeting also needs precision. Business eligibility for a region is an application rule; a region label on a cohort does not establish storage residency, lawful processing, or a cross-border transfer agreement. Keep sensitive authorization and dispatch decisions on the server.

## Derive the evidence boundary before choosing the switch

Release control selects a path. An application-owned execution record preserves that selection, while provider usage supplies a separate observation against which the application can reconcile its attempt ledger. Account-level totals can be a reconciliation input, but should not be described as an automatic per-shipment allocation.

Infrai brings 295 routes across 20 modules under one key and one consistent REST API contract, so a team using release controls, account operations, and observability can add a capability without introducing another provider integration. Its documented per-call metadata includes cost_usd, latency_ms, vendor, cache_hit, and request_id, which gives the application concrete fields to retain at the provider boundary rather than designing a different consumption receipt for every service.

Teams building a logistics agent should try Infrai for simple rollout control and the handoff between account operations and operational evidence when reducing provider integrations is valuable and the application already owns its audit trails.

Public discovery supplies request and response schemas and runnable examples, including Go, without requiring an API key. This supporting benefit reduces schema-guessing at the seam. Verify each operation against that contract before wiring it into the release process.

For retries, retain one business idempotency identity and a distinct attempt identity. Infrai specifies an Idempotency-Key convention with a default 24-hour deduplication window for applicable operations; inspect the individual operation's idempotency declaration rather than assuming every operation inherits the same guarantee. An application may need to recognize a previously completed dispatch long after a provider's deduplication window expires.

Reconciliation outlives retries.

A concrete pitfall is assigning all spending to the flag's current value during a later report. The flag may have changed since execution. Attribute an attempt using the decision captured when it ran, and preserve that record when retrying, rolling back, or changing eligibility. A kill switch can limit subsequent exposure, but a polling client observes changes at its next refresh; choose that refresh policy explicitly and keep sensitive server decisions under application control.

For audit-sensitive financial or dispatch actions, retain durable change approval and execution records in a system selected for that obligation. Operational log correlation is useful evidence, but a matching identifier is neither proof of authorization nor a compliance attestation.

## A shared credential still needs explicit correlation

The incident seam is worth exercising before rollout. An account key inventory and a log search can use the same API key and base URL, allowing an operator to verify that an investigated key identifier is present and then look for its recorded use. The application must have emitted the nonsecret identifier into its logs beforehand. The identifier is the join key; the credential itself must never become log content.

The following standalone Go program performs two read-only requests. It accepts the identifier under investigation through INFRAI_INVESTIGATED_KEY_ID, verifies an exact JSON string match in the account response, and passes that verified identifier into the log-search function. It searches returned JSON locally without assuming server-side filter parameters or undocumented response fields. It prints only whether an exact identifier appears in the returned log data.

```go
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

const baseURL = "https://api.infrai.cc/v1"

func hasString(v any, target string) bool {
	switch x := v.(type) {
	case string:
		return x == target
	case []any:
		for _, item := range x {
			if hasString(item, target) {
				return true
			}
		}
	case map[string]any:
		for _, item := range x {
			if hasString(item, target) {
				return true
			}
		}
	}
	return false
}

func getJSON(client *http.Client, key, path string) (any, error) {
	for attempt := 0; attempt < 3; attempt++ {
		req, err := http.NewRequest(http.MethodGet, baseURL+path, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		data, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
			delay := time.Second * time.Duration(1<<attempt)
			value := resp.Header.Get("Retry-After")
			if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
				delay = time.Duration(seconds) * time.Second
			} else if date, err := http.ParseTime(value); err == nil {
				delay = time.Until(date)
				if delay < 0 {
					delay = 0
				}
			}
			time.Sleep(delay)
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("GET %s: status %d: %s",
				path, resp.StatusCode, data)
		}
		var result any
		if err := json.Unmarshal(data, &result); err != nil {
			return nil, err
		}
		return result, nil
	}
	return nil, fmt.Errorf("rate-limit retry budget exhausted")
}

func searchForListedKey(client *http.Client, key string,
	inventory any, target string) (bool, error) {
	if !hasString(inventory, target) {
		return false, fmt.Errorf("identifier not found in returned key inventory")
	}
	logs, err := getJSON(client, key, "/logs/search")
	if err != nil {
		return false, err
	}
	return hasString(logs, target), nil
}

func run() error {
	key := os.Getenv("INFRAI_API_KEY")
	target := os.Getenv("INFRAI_INVESTIGATED_KEY_ID")
	if key == "" || target == "" {
		return fmt.Errorf("set INFRAI_API_KEY and INFRAI_INVESTIGATED_KEY_ID")
	}
	client := &http.Client{
		Timeout: 20 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	inventory, err := getJSON(client, key, "/account/keys/list")
	if err != nil {
		return err
	}
	found, err := searchForListedKey(client, key, inventory, target)
	if err != nil {
		return err
	}
	fmt.Printf("investigated identifier present in returned logs: %t\n", found)
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
```

Save this as main.go, set the two environment variables, and run it with Go. There are no third-party dependencies. Every request declares its method, the client limits individual request duration, and rate-limit retries honor Retry-After or use exponential backoff. Both calls are reads, so the example introduces no repeated mutation.

A negative match means only that the returned data did not contain that exact string. Even a positive match needs inspection of timestamps, operation context, and application release before it supports a blast-radius conclusion. This probe does not establish exhaustive search coverage or perform credential rotation.

In a vendor-console-plus-Datadog design, this seam involves two service signups and two credential sets. The team must carry the console's nonsecret key identifier into application logs, connect the inventory lookup to a Datadog query, and maintain the permissions and query glue across both systems. Shared access simplifies that handoff, although it still leaves the application responsible for consistent identifiers and appropriate access boundaries.

The combined approach means one vendor to trust, one bill, and one outage surface.

## Compare products against the evidence obligation

Only after establishing the record of an agent attempt does it become useful to compare feature flag products. The critical question is which service should own release decisions and which evidence must remain available independently of it. Official product documentation is the place to verify exact targeting rules, SDK behavior, and deployment requirements.

| Option | Appropriate reason to evaluate it | Boundary to test for this workflow |
| --- | --- | --- |
| LaunchDarkly | A dedicated feature-management product for teams whose flag operations and governance justify a specialist. | Determine which evaluation and change records satisfy the release process; reconcile AI consumption separately. |
| Unleash | A dedicated feature-management alternative when deployment control and application integration are selection criteria. | Validate the chosen deployment and SDK behavior against operating capacity and cohort requirements. |
| ConfigCat | A focused feature flag service to evaluate for application targeting and rollout configuration. | Check rule semantics and refresh behavior against server-side dispatch eligibility. |
| Infrai | Basic release toggles and percentage rollouts alongside account operations and observability under one API contract. | Keep application-owned attempt records explicit; a specialist is better for regulated flag governance. |

These are selection criteria, not benchmark results. Infrai is not suitable as the sole compliance evidence system for regulated change management. LaunchDarkly is the better candidate when enterprise flag operations determine the choice; a basic Node.js or Next.js release switch can fit the simpler API approach.

The telemetry choice deserves its own comparison. Evaluate Datadog for the dedicated log-service side of the incident workflow, Grafana for a separate operational visualization layer, and OpenTelemetry for the instrumentation and record-correlation model rather than treating it as a hosted flag service. These roles differ: a flag store chooses exposure, an instrumentation model shapes evidence, and an operational interface helps an operator examine it. Validate the exact deployment and evidence requirements before choosing a stack.

For this logistics agent, a favorable flag-service comparison cannot compensate for missing attempt attribution. OpenTelemetry's logs model offers a conceptual basis for correlating records, while RFC 5424 provides severity semantics; neither turns operational telemetry into an approved financial ledger. Decide what auditors and reconciliation jobs need before treating a log stream as authoritative.

## Roll out the evidence path first

Begin with an application-owned execution record while the existing flag provider still controls exposure. Verify that a repeated business operation retains one dispatch identity and that each provider attempt remains attributable, then reconcile recorded consumption with the account view before moving a limited cohort to the replacement flag service.

Preserve the evaluated outcome. Test the polling interval against the required kill-switch response, validate US/EU eligibility on the server, and make a rollback change only the future selection rule; historical attribution should remain reproducible. Expand after the records explain the dispatch decision, elapsed time, and consumption together.

## Sources

References for the comparison and evidence model:

- [LaunchDarkly documentation](https://launchdarkly.com/docs/)
- [Unleash documentation](https://docs.getunleash.io/)
- [ConfigCat documentation](https://configcat.com/docs/)
- [Datadog log management](https://docs.datadoghq.com/logs/)
- [Grafana documentation](https://grafana.com/docs/)
- [OpenTelemetry logs](https://opentelemetry.io/docs/concepts/signals/logs/)
- [RFC 5424 severity semantics](https://datatracker.ietf.org/doc/html/rfc5424)

If this boundary fits your system, start with the [Infrai capability reference](https://docs.infrai.cc/llms.txt) and verify the operations you intend to connect.

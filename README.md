# Google Cloud: one incident, one page intent

[Portfolio](https://github.com/wackymartinez07-cmd/cloud-sre-index) · [Runbook](runbook.md) · [Drill](src/drill.py) · [Tests](tests/test_drill.py) · [Recorded checks](https://github.com/wackymartinez07-cmd/cloud-sre-index/blob/main/verification.json)

Checkout returns two errors for every hundred requests for an hour. The ingestor dies after saving a minute but before acknowledging it. Pub/Sub sends the minute again. Later, the incident controller dies in the middle of opening the page.

**How many failures should count, and how many pages should exist?** A duplicate must not change either burn window. An unfinished notification must survive the restart without becoming two notifications.

![Both burn windows reach 20×. The controller recovers one page intent and closes the incident after five healthy minutes.](architecture/run.png)

## Run locally

Use Linux x86-64, Python 3.11+, rootless Podman with user namespaces and delegated cgroup v2, GNU `patch`, and access to public dependencies. You need read access to both repositories, but no cloud account or existing cluster. The first setup compiles the [local Floci GCP build](https://github.com/wackymartinez07-cmd/cloud-sre-index/blob/main/blockers.md) in a container. Start in an empty parent directory:

```sh
git clone https://github.com/wackymartinez07-cmd/cloud-sre-index.git
git clone https://github.com/wackymartinez07-cmd/gcp-burn-rate.git
cd cloud-sre-index
./lab prepare gcp-burn-rate
./lab demo gcp-burn-rate
./lab verify gcp-burn-rate
```

Already have the [operator](https://github.com/wackymartinez07-cmd/cloud-sre-index#requirements)? Clone only the missing repository alongside it. Run one cluster drill at a time. Each `demo` or `verify` creates a fresh kind cluster, checks network isolation and removes the cluster at the end. The screenshot shows selected events from a local demo.

## Follow a minute through two restarts

1. **Record before acknowledging.** The [ingestor](src/ingestor.py) stores each service/minute object only if it does not exist. Identical bytes mean replay. A conflicting payload or invalid count goes to quarantine, not into the error total.
2. **Evaluate event time.** The [controller](src/controller.py) uses complete UTC minutes, excluding the current partial minute. For a 99.9% objective, burn is `(total errors / total requests) / 0.001`. The page opens only when both complete windows exceed 14.4×. Equality is not enough.
3. **Finish the pending page.** The controller saves an open incident, then creates one page-intent object. The drill kills a controller on each side of that write. Its replacement finds the missing intent or recognizes the one already stored.

| Checkout window | 5-minute burn | 60-minute burn | Decision |
|---|---:|---:|---|
| Sixty complete bad minutes | 20× | 20× | Open once |
| Five more healthy minutes | 0× | 18.18× | Close without a second page |

A missing minute or a zero denominator returns `NO_DATA`. Neither can close an incident. Compare the `evaluate` events with `slo_burn_ratio` and `incident_pages_total`. A missing gauge is different from a measured zero.

## Local architecture

The [fixture](fixtures/buckets.json) supplies synthetic minutes. [Pub/Sub](https://github.com/floci-io/floci-gcp/blob/0.14.0/docs/services/pubsub.md) carries the messages; [Cloud Storage](https://github.com/floci-io/floci-gcp/blob/0.14.0/docs/services/gcs.md) stores the minutes, generation-checked incident state and intents. Crossplane manages the disposable workload. A page here is a stored object. No real notification is sent.

![A Pub/Sub ingestor writes canonical minutes to Cloud Storage. The evaluator reconciles the incident and its page intent.](architecture/local.svg)

[OpenTofu](infra/main.tf) · [Crossplane composition](platform/composition.yaml) · [Diagram source](architecture/local.architecture.json) · [Interactive HTML](architecture/local.html)

## Production design — not deployed

Redundant GKE consumers archive inputs and use a transactional incident store with an outbox. A separate notifier can deliver pages without giving ingestion workers notification credentials. Monitor backlog age and pending intents as well as burn. The lab does not measure delivery latency or regional resilience.

<details>
<summary>View the production architecture</summary>

![Regional producers, GKE consumers, a transactional outbox and an independent notification path.](architecture/production.svg)

[Diagram source](architecture/production.architecture.json) · [Interactive HTML](architecture/production.html)

</details>

Open the HTML files from the local checkout. The [runbook](runbook.md) covers escalation, recovery targets and the risks that remain.

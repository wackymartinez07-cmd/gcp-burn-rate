# Burn-rate runbook

## Detect

Look at the two `slo_burn_ratio` series and `incident_pages_total`. An incident opens only when both complete windows exceed 14.4× the error budget. If a window is absent from `/metrics`, inspect the structured `evaluate` event: `NO_DATA` means a minute is missing or the window has no requests. It does not mean the service recovered. The 5-minute and 60-minute series have only the `window` label; service and incident IDs stay out of metric labels.

## Triage

1. Run `./lab demo gcp-burn-rate` from the sibling operator checkout. Read the events for ingestion, evaluation and the two process recoveries.
2. Compare the reported numerator and denominator with the create-only minute objects in the run-owned bucket. Check that each minute belongs to the evaluated UTC window and that the current partial minute is excluded.
3. Inspect `burn-rate/quarantine/` for conflicting or invalid deliveries. A conflicting ID must not replace the canonical minute. Verify that acknowledged deliveries have a stored minute or quarantine object.
4. If an open state has `pending=true`, inspect its page-intent object. A missing intent is recoverable; an existing intent must have the same service and incident number. Do not create an unrelated page to clear the symptom.

## Mitigate and verify

Restart the ingestor after checking the durable object. The drill makes an unacknowledged message immediately eligible for actual redelivery; the replacement process must recognize the same message and acknowledge it without another minute object. Restart the controller to reconcile a pending intent. For a real service incident, repair the source of errors rather than changing the threshold or treating absent data as healthy.

Verify an open incident has exactly one intent, and then check that five complete healthy minutes close it even while the 60-minute burn is still high. Read the metric endpoint again and compare its values with stored buckets. The drill emits separate monotonic intervals for the ingestor and outbox recovery, and reports locally observed lost committed records. Run `./lab verify gcp-burn-rate` for the service-read assertions and owned-resource teardown.

Escalate if ingestion stalls, data remains missing, a conflicting delivery recurs, an intent cannot be reconciled, or error-budget burn remains high after mitigation. Preserve the affected synthetic IDs and events for investigation. Do not delete a canonical record to make an alert disappear.

## Production design — not deployed

Regional producers publish minute buckets to Pub/Sub. Redundant pull workers on regional GKE use workload identity and archive validated inputs in Cloud Storage. A transactional incident/outbox store coordinates state changes and notification intents; a separate notifier, with its own credentials, sends alerts through Cloud Monitoring and the on-call system. Production must reconcile unfinished outbox entries after worker loss and retain acknowledged inputs for replay. Alert on backlog age, stalled ingestion, missing windows, rejected data and outbox age as well as burn rate.

Restrict producer, ingestion, incident-store and notification permissions separately. Bound archive retention, metric cardinality and notification costs. Scale workers against backlog while accounting for storage transactions and replay load. This local exercise uses generation-checked objects for state and intents; it does not demonstrate production notification delivery or a multi-zone failure.

Design objectives, not observed results: 99.9% of valid buckets evaluated within two minutes, recovery time within 15 minutes, and no lost acknowledged buckets. Those objectives require production measurement, durable infrastructure, tested notification delivery and an operational retention policy.

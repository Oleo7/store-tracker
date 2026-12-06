# Contact save performance – first safe optimization

## Production baseline (read-only diagnosis)
62 POST requests to /customers/<name>/contacts from 1 December 09:30 CET
through 6 December 2026: 61 HTTP 200, one HTTP 400; median 8.128 s,
observed P95 11.082 s, max 14.650 s. 60/62 at least 5 seconds.
The longest request's main write-lock section lasted 12.606 s.
No new quota errors found in the inspected period. The current lock and
pre-contact historical semantics must remain intact.

## Changes
- Sales Coaching needs the exact historical percentile in the owner's
  active scored portfolio, not scores for every other seller. Select final
  scoring IDs using the exact same owner alias normalization as the existing
  percentile builder; retain all global source rows, identity checks, features
  and benchmarks. Legacy missing IDs fall back to full scoring.
- The private coaching projection is never published in the global read-model
  cache and skips freezing, time-bound calculation and deep-copying a full
  presentation model. It still runs before the append, within the existing
  write lock. Existing non-coaching callers retain their behavior.
- For contact/planned-activity appends, a fresh complete, unpadded header
  from the full values response is sufficient to determine the explicit
  A-based append layout. Missing/padded schemas use the old repair and reread
  path. No cached last-row index or Sheets logical-table append is introduced.
- Explicit server acknowledgement is required before showing saved. Keep
  same-payload retry on uncertain success/partial/network errors. Post-save
  view refresh is separate; its failure must not mark the saved contact as
  unsaved.
- Add contact.analytics_snapshot, contact.append and contact.append_layout
  measurements. Existing instrumented Sheets read counter is not a complete
  count of raw HTTP requests; avoid comparing it as such.

## Validation / release gate
Run existing CI (all Python, desktop/mobile browser and planning tests)
and new contact projection/append/acknowledgement tests. Compare scoped
and full pre-append scores and percentiles on identical source/time.
Existing request IDs, schema alignment, calendar completion, follow-ups,
partial save and retry contracts remain mandatory.

No production data, deployment, quotas, Redis, or rate-limiter changes.
This first PR deliberately leaves the write lock, fresh owner/identity
checks, existing cache invalidation and persistence model unchanged.
Do not move historical analysis to an after-save job or use stale scores
marked exact. The next step, only after equivalence and profiling, is to
measure real Sheets request counts and consider fresh batched reads and
version-validated work outside the critical section. Durable draft recovery
across reloads needs a separate user-scoped privacy and reconciliation design.
Production latency improvement is not yet measured. Proposed staging
acceptance: median <=3 s and P95 <=5 s with realistic cold/warm I/O and
four simultaneous distinct seller sessions, no lost/duplicated contacts,
no changed scoring or follow-up data. These are targets, not claims.

## Isolated load validation
The branch includes a PR-only GitHub Actions A/B comparison using the same
runner per scenario, exact base and head checkouts, 2 rounds of 1 or 4
independent seller sessions, 2,111 synthetic customers, 3,640 order rows,
2,476 contact rows and 1,656 planned activities. The adapter models fixed
300 ms full reads, 200 ms header reads, 150 ms metadata and 250 ms writes;
CPU-only contention is a separate scenario. Optional email and state sheets
are empty; no real Sheets or Redis traffic is permitted. Cold/warm cases,
planned completion + follow-up and identical-payload replay are checked.
Single-seller historical coaching field digests must match across revisions.
Small sample P95 is descriptive only, and real network/Redis/browser/Render
latency is not measured. Keep this separate from production SLO validation.

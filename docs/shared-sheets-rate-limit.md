# Shared Google Sheets rate limiter

This change is opt-in. The default `off` mode preserves existing behavior.
Use the same Redis database and namespace on the web service and every
scheduled job sharing the Google quota (Stockfiller, geotagging, Storepoint,
and customer master sync if used). No credentials or quota keys are logged.

## Configuration

| Environment variable | Suggested initial value |
|---|---|
| CRM_SHEETS_RATE_LIMIT_MODE | observe |
| CRM_SHEETS_RATE_LIMIT_URL | Existing shared Redis URL (or omit to reuse CRM_WRITE_LOCK_URL / PLANNING_DISTRIBUTED_LOCK_URL) |
| CRM_SHEETS_RATE_LIMIT_NAMESPACE | One identical stable identifier for the shared Google quota group |
| CRM_SHEETS_RATE_LIMIT_READS_PER_MINUTE | 50 |
| CRM_SHEETS_RATE_LIMIT_WRITES_PER_MINUTE | 50 |
| CRM_SHEETS_RATE_LIMIT_INTERACTIVE_RESERVE | 15 |

The limits must be set consistently across processes, and must leave headroom
for other consumers of the Google quotas. A quota group covering an entire
project is conservative if it has several service accounts. Do not use
different namespaces for the same credential/project. Do not raise a limit
until the corresponding Google Cloud quota (both per-user and per-project)
has been confirmed. Reserve must be nonnegative and below both caps.

## Rollout

1. Confirm a shared reachable Redis service, and verify all gspread clients
   and other consumers that share the Google quota.
2. Run root and web-app tests. Exercise real request traffic in an isolated
   staging environment, including concurrent planning and simulated quota
   and Redis failures. Never use production credentials for tests.
3. Deploy updated code to all participating services without enabling
   enforcement. Set identical configuration in observe mode everywhere.
   The observe mode counts calls and logs when the budget would have been
   reached but does not throttle traffic. Compare logs with Google quotas.
4. Before enforcing, verify all multi-step writes and cron jobs can recover
   safely from partial completion (including activity/follow-up mirrors).
   Verify client behavior, error handling and preservation of unsaved input.
   In particular, a rejected later call does not roll back earlier writes.
5. Enable enforce during a controlled release, monitor errors, successful
   writes, user activity and cron results. The limiter rejects immediately
   rather than sleeping in web threads; uncaught limiter errors return
   JSON 503 with Retry-After. Existing endpoint-specific handlers may
   translate errors to their own response.
6. Roll back by setting mode off on all services (or observe to keep
   counting); do not change namespaces to bypass the limiter. Do not replay
   uncertain writes automatically; verify by stable ID first.

A rolling 60-second Redis window has independent read and write budgets.
Scheduled jobs cannot consume the reserved interactive capacity. All
transport attempts are counted, including retries. Redis unavailability
fails closed in enforce mode and emits a warning in observe mode.
The limiter does not guarantee per-seller fairness, serve stale cache data,
queue writes durably, prevent all Google 429s, or implement an upstream
circuit breaker. These are separate resilience changes. External calls
that bypass the shared wrapper are not counted.

Reference: https://developers.google.com/workspace/sheets/api/limits

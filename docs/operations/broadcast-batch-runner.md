# Self-Managed Batch Broadcast Runner Operations Runbook

This runbook covers domain setup, canary verification, live wave operation, and cancelling the `$450/mo` Resend Marketing Broadcasts plan after migrating to the self-managed `POST /emails/batch` runner (`convex/broadcast/batchRunner.ts`).

## 1. Subdomain DNS Verification (5-Minute Setup)

Marketing broadcasts default to `WorldMonitor <news@mail.worldmonitor.app>` (overridable via `BROADCAST_FROM_EMAIL`), keeping transactional email on `noreply@worldmonitor.app` isolated on its own sending reputation.

1. In Resend Dashboard -> **Domains** -> **Add Domain**, add `mail.worldmonitor.app`.
2. In Cloudflare DNS for `worldmonitor.app`, create the records Resend provides for `mail.worldmonitor.app`:
   - **DKIM** (`TXT` records under `resend._domainkey.mail.worldmonitor.app` or as shown by Resend)
   - **SPF / Return-Path** (`MX` and `TXT` on `send.mail.worldmonitor.app`)
   - **DMARC** (`TXT` on `_dmarc.mail.worldmonitor.app`, e.g. `v=DMARC1; p=quarantine; rua=mailto:dmarc@worldmonitor.app`)
3. Click **Verify DNS Records** in Resend and confirm status is **Verified** (usually under 5 minutes on Cloudflare).
4. Confirm Convex production environment variables are set:
   - `RESEND_API_KEY`
   - `RESEND_WEBHOOK_SECRET` (matching the Resend webhook signing secret for `/resend-webhook`)
   - `EMAIL_UNSUBSCRIBE_SECRET`
   - `CONVEX_SITE_URL` (`https://...`)
   - Optional: `BROADCAST_FROM_EMAIL` (defaults to `WorldMonitor <news@mail.worldmonitor.app>`)
5. Confirm Resend webhook delivery to `/resend-webhook` is enabled for `email.delivered`, `email.bounced`, `email.complained`, `email.opened`, `email.clicked`, `email.delivery_delayed`, `email.suppressed`, `email.failed`, and (while legacy Resend Marketing opt-outs remain possible) `contact.updated`. Verify a signed test event lands in `broadcastEvents` before relying on the mid-wave kill gate, and confirm a new Resend opt-out records in `emailSuppressions` and is excluded from dry runs.
6. Before the first live canary, complete a one-time import of existing Resend Marketing opt-outs into Convex `emailSuppressions` with `reason: "unsubscribe"`: export globally unsubscribed contacts from Resend Dashboard -> **Audiences / Contacts** (filtered to `unsubscribed = true`) and record each address via `npx convex run --prod emailSuppressions:suppress '{"email": "<address>", "reason": "unsubscribe", "source": "resend-marketing-optout-import"}'`. Do **not** use `scripts/import-bounced-emails.mjs` or `reason: "bounce"`, because `bounce` blocks transactional mail. After importing, verify a previously unsubscribed address is excluded by dry-run.

## 2. Dry-Run Preview (Default Mode)

Both `startBatchBroadcast` and `resumeBatchBroadcast` default to `dryRun: true` and perform zero external Resend calls and zero Convex writes. Dry-run `startBatchBroadcast` scans the audience and validates the supplied templates; dry-run `resumeBatchBroadcast` returns the stored run status and counters without revalidating templates or recalculating remaining eligible recipients.

```bash
npx convex run --prod broadcast/batchRunner:startBatchBroadcast '{
  "campaignId": "q2_2026_launch",
  "waveId": "q2_2026_canary",
  "source": "registrations",
  "subject": "WorldMonitor Q2 Update",
  "htmlTemplate": "<p>...</p><p><a href=\"{{UNSUBSCRIBE_URL}}\">Unsubscribe</a></p><p>WorldMonitor Inc., 548 Market St, San Francisco, CA 94104</p>",
  "textTemplate": "...\nUnsubscribe: {{UNSUBSCRIBE_URL}}\nWorldMonitor Inc., 548 Market St, San Francisco, CA 94104",
  "physicalAddress": "WorldMonitor Inc., 548 Market St, San Francisco, CA 94104",
  "maxRecipients": 250
}'
```

Verify from the output:

- `from` is `WorldMonitor <news@mail.worldmonitor.app>`
- `replyTo` is `support@worldmonitor.app`
- `eligibleCount`, `skippedInvalidCount`, `skippedSuppressedCount`, `skippedDeletingCount`, and `estimatedChunks` match expectations.

## 3. Canary Verification Before Plan Downgrade

Run a small canary wave (`maxRecipients: 250` or `500`) with `"dryRun": false`:

```bash
npx convex run --prod broadcast/batchRunner:startBatchBroadcast '{
  "campaignId": "q2_2026_launch",
  "waveId": "q2_2026_canary",
  "source": "registrations",
  "subject": "WorldMonitor Q2 Update",
  "htmlTemplate": "<p>...</p><p><a href=\"{{UNSUBSCRIBE_URL}}\">Unsubscribe</a></p><p>WorldMonitor Inc., 548 Market St, San Francisco, CA 94104</p>",
  "textTemplate": "...\nUnsubscribe: {{UNSUBSCRIBE_URL}}\nWorldMonitor Inc., 548 Market St, San Francisco, CA 94104",
  "physicalAddress": "WorldMonitor Inc., 548 Market St, San Francisco, CA 94104",
  "maxRecipients": 250,
  "dryRun": false
}'
```

Confirm all five checks on the canary before sending larger waves or cancelling Resend Marketing:

1. **Sender & Auth**: Received message shows `From: news@mail.worldmonitor.app`, `Reply-To: support@worldmonitor.app`, and SPF/DKIM/DMARC `PASS`.
2. **One-Click Unsubscribe**: Message carries `List-Unsubscribe` and `List-Unsubscribe-Post: List-Unsubscribe=One-Click`. `GET /email/unsubscribe?t=...` renders the confirmation page without mutating `emailSuppressions`; `POST /email/unsubscribe?t=...` records a `reason: "unsubscribe"` row in `emailSuppressions`. Verify the token contains no email PII.
3. **Webhook Telemetry**: `broadcast/metrics:getBroadcastStats` for `broadcastId: "batch_wave:q2_2026_canary"` reports `delivered`, `bounced`, `complained`, `opened`, and `clicked` counts populated via `tags.wave_id` (namespaced under `batch_wave:` separately from legacy Resend `broadcast_id`s).
4. **Kill Gate Health**: Canary bounce rate is `< 4%` and complaint rate is `< 0.08%`.
5. **Transactional Headroom**: Concurrent transactional emails (`noreply@worldmonitor.app`) experience zero elevated 429 failures while the batch wave runs (enforced by `<= 3 req/s` pacing floor).

## 4. Operating, Pausing, and Resuming a Wave

- **Inspect status**:
  ```bash
  npx convex run --prod broadcast/batchRunner:getBatchBroadcastStatus '{"runId": "<runId>"}'
  ```
- **Manual emergency stop**:
  ```bash
  npx convex run --prod broadcast/batchRunner:stopBatchBroadcastRun '{"runId": "<runId>", "reason": "operator_pause"}'
  ```
- **Dry-run resume check** (default):
  ```bash
  npx convex run --prod broadcast/batchRunner:resumeBatchBroadcast '{"runId": "<runId>"}'
  ```
- **Resume live** (only for `paused`/`stopped`/`failed` runs; `killed` runs require investigation and a new wave):
  ```bash
  npx convex run --prod broadcast/batchRunner:resumeBatchBroadcast '{"runId": "<runId>", "dryRun": false}'
  ```
- **Single active wave**: only one batch broadcast wave may run globally across all campaigns at a time so concurrent pacers cannot exceed the `<= 3 req/s` Resend headroom budget. Starting or resuming another wave while one is `queued`, `sending`, or `paused` is rejected.
- **Resume after `needs_reconciliation` (or explicit resolution of a dispatched pending chunk)**: if `getBatchBroadcastStatus` reports `needsReconciliation: true` or `hasPendingDispatchedChunk: true` (or resume returns `needs_reconciliation:...`), inspect `failedChunk.idempotencyKey` / `failedChunk.failedIdempotencyKey` (or the pending chunk key) in Resend Logs first:
  - Pass `"reconciledChunkResolution": "already_sent"` if Resend accepted every remaining recipient in the chunk.
  - Pass `"reconciledChunkResolution": "not_sent"` if Resend never accepted any remaining recipient in the chunk (for example, after a `rejection_circuit_breaker` halt or shared validation error).
  - Pass `"reconciledChunkResolution": {"sentEmails": [...], "notSentEmails": [...]}` for mixed outcomes, accounting for every remaining recipient in the chunk with no overlap; for `failed`/`stopped` runs, `sentEmails` are stamped and `notSentEmails` are requeued under a fresh idempotency key.
  - **Killed runs**: reconciling a `killed` run settles its dispatched chunk and stamps confirmed sends (`"already_sent"` or `sentEmails`), clears the chunk without requeueing `notSentEmails`, and leaves the run permanently `killed` (`resumed: false`, `reason: "killed_reconciled:..."`). After investigating the kill-gate cause, start a new wave for the same `campaignId` with a fresh `waveId` so eligible unsent recipients are selected while confirmed sends are skipped.

## 5. Downgrading / Cancelling Resend Marketing Broadcasts

Once canary verification passes:

1. Pause the legacy daily ramp first so the cron (`runDailyRamp`) cannot schedule new `waveRuns.pickWaveAction` jobs, wait for any already-started cron invocations and queued `pickWaveAction` jobs to drain, and then confirm no legacy `waveRuns` campaigns are still in-flight (`broadcast/waveRuns` remains available for historical queries only).
2. In Resend Dashboard -> **Billing**, cancel the **Marketing / Broadcasts** `$450/mo` add-on (keeping the Transactional plan at Scale 100k `$90/mo` or 200k `$160/mo` depending on monthly volume).
3. Verify transactional sends and the next batch wave continue uninterrupted on the transactional plan.

import { v } from "convex/values";
import {
  internalAction,
  internalMutation,
  internalQuery,
  type ActionCtx,
  type MutationCtx,
  type QueryCtx,
} from "../_generated/server";
import { internal } from "../_generated/api";
import { isAccountDeleting } from "../accountDeletion/guard";
import {
  buildContactUnsubscribeUrl,
  buildUnsubscribeUrl,
  listUnsubscribeHeaders,
} from "../lib/emailUnsubscribe";
import {
  BatchPacer,
  BatchPartialSendError,
  DEFAULT_BATCH_PACING_MS,
  DEFAULT_BROADCAST_REPLY_TO,
  MIN_BATCH_PACING_MS,
  RESEND_BATCH_MAX_SIZE,
  ResendBatchTransport,
  buildChunkIdempotencyKey,
  resolveBroadcastFrom,
  sanitizeResendTagValue,
  sendChunkWithBisect,
  validateBroadcastEmail,
  type BroadcastBatchMessage,
  type BroadcastBatchTransport,
} from "./batchTransport";

export const UNSUBSCRIBE_URL_PLACEHOLDER = "{{UNSUBSCRIBE_URL}}";
export const DEFAULT_KILL_GATE_INTERVAL_CHUNKS = 10;
export const DEFAULT_BOUNCE_KILL_THRESHOLD = 0.04;
export const DEFAULT_COMPLAINT_KILL_THRESHOLD = 0.0008;
const SOURCE_PAGE_SIZE = 200;
const MAX_SCAN_PAGES_PER_MUTATION = 5;
const DEFAULT_MAX_CHUNKS_PER_INVOCATION = 50;
const LEASE_TTL_MS = 15 * 60_000;
const RESEND_IDEMPOTENCY_TTL_MS = 24 * 60 * 60_000;

function makeLeaseId(): string {
  return `lease-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}

let testTransportFactory: (() => BroadcastBatchTransport) | null = null;
let testPacingSleep: ((ms: number) => Promise<void>) | null = null;

/** Test seam: inject a mock BroadcastBatchTransport. Returns a restore function. */
export function setBatchTransportForTests(
  factory: (() => BroadcastBatchTransport) | null,
): () => void {
  const prev = testTransportFactory;
  testTransportFactory = factory;
  return () => {
    testTransportFactory = prev;
  };
}

/** Test seam: replace inter-chunk pacing sleep. Returns a restore function. */
export function setBatchPacingSleepForTests(
  sleep: ((ms: number) => Promise<void>) | null,
): () => void {
  const prev = testPacingSleep;
  testPacingSleep = sleep;
  return () => {
    testPacingSleep = prev;
  };
}

function createTransport(from: string, replyTo: string): BroadcastBatchTransport {
  if (testTransportFactory) {
    return testTransportFactory();
  }
  const apiKey = process.env.RESEND_API_KEY;
  if (!apiKey) {
    throw new Error("[batchRunner] RESEND_API_KEY not set");
  }
  return new ResendBatchTransport({
    apiKey,
    defaultFrom: from,
    defaultReplyTo: replyTo,
  });
}

function validateTemplatesAndAddress(args: {
  subject: string;
  htmlTemplate: string;
  textTemplate: string;
  physicalAddress: string;
}): void {
  if (args.subject.trim().length === 0) {
    throw new Error("[batchRunner] subject must be non-empty");
  }
  const address = args.physicalAddress.trim();
  if (
    address.length === 0 ||
    /\b(?:tbd|placeholder)\b/i.test(address)
  ) {
    throw new Error(
      "[batchRunner] physicalAddress must be a real CAN-SPAM postal address (not empty or placeholder)",
    );
  }
  if (!args.htmlTemplate.includes(UNSUBSCRIBE_URL_PLACEHOLDER)) {
    throw new Error(
      `[batchRunner] htmlTemplate must include ${UNSUBSCRIBE_URL_PLACEHOLDER}`,
    );
  }
  if (!args.textTemplate.includes(UNSUBSCRIBE_URL_PLACEHOLDER)) {
    throw new Error(
      `[batchRunner] textTemplate must include ${UNSUBSCRIBE_URL_PLACEHOLDER}`,
    );
  }
  if (!args.htmlTemplate.includes(address) || !args.textTemplate.includes(address)) {
    throw new Error(
      "[batchRunner] htmlTemplate and textTemplate must both include physicalAddress",
    );
  }
}

function maskEmailForLog(email: string): string {
  const at = email.indexOf("@");
  if (at <= 0) return "***";
  return `${email.slice(0, 1)}***${email.slice(at)}`;
}

async function isEmailSuppressedForMarketing(
  ctx: QueryCtx | MutationCtx,
  normalizedEmail: string,
): Promise<boolean> {
  const row = await ctx.db
    .query("emailSuppressions")
    .withIndex("by_normalized_email", (q) => q.eq("normalizedEmail", normalizedEmail))
    .first();
  return row !== null;
}

async function isCampaignAlreadyStamped(
  ctx: QueryCtx | MutationCtx,
  campaignId: string,
  normalizedEmail: string,
): Promise<boolean> {
  const row = await ctx.db
    .query("batchBroadcastStamps")
    .withIndex("by_campaign_email", (q) =>
      q.eq("campaignId", campaignId).eq("normalizedEmail", normalizedEmail),
    )
    .first();
  return row !== null;
}

async function isRecipientAccountDeleting(
  ctx: QueryCtx | MutationCtx,
  targetType: "user" | "registration",
  targetId: string,
  normalizedEmail: string,
): Promise<boolean> {
  if (targetType === "user") {
    return await isAccountDeleting(ctx, targetId);
  }
  const linkedUser = await ctx.db
    .query("users")
    .withIndex("by_normalizedEmail", (q) => q.eq("normalizedEmail", normalizedEmail))
    .first();
  if (!linkedUser) return false;
  return await isAccountDeleting(ctx, linkedUser.userId);
}

async function doesSourceRecipientExist(
  ctx: QueryCtx | MutationCtx,
  targetType: "user" | "registration",
  targetId: string,
): Promise<boolean> {
  if (targetType === "registration") {
    const docId = ctx.db.normalizeId("registrations", targetId);
    if (!docId) return false;
    return (await ctx.db.get(docId)) !== null;
  }
  const user = await ctx.db
    .query("users")
    .withIndex("by_userId", (q) => q.eq("userId", targetId))
    .first();
  return user !== null;
}

type CandidateRecipient = {
  normalizedEmail: string;
  targetType: "user" | "registration";
  targetId: string;
};

async function readSourcePage(
  ctx: QueryCtx | MutationCtx,
  source: "registrations" | "users",
  cursor: string | null,
  numItems: number,
): Promise<{
  rows: Array<{ rawEmail: string; targetType: "user" | "registration"; targetId: string }>;
  isDone: boolean;
  continueCursor: string;
}> {
  if (source === "registrations") {
    const page = await ctx.db
      .query("registrations")
      .paginate({ cursor, numItems });
    return {
      rows: page.page.map((doc) => ({
        rawEmail: doc.normalizedEmail || doc.email,
        targetType: "registration" as const,
        targetId: doc._id,
      })),
      isDone: page.isDone,
      continueCursor: page.continueCursor,
    };
  }
  const page = await ctx.db
    .query("users")
    .paginate({ cursor, numItems });
  return {
    rows: page.page.map((doc) => ({
      rawEmail: doc.normalizedEmail || doc.email || "",
      targetType: "user" as const,
      targetId: doc.userId,
    })),
    isDone: page.isDone,
    continueCursor: page.continueCursor,
  };
}

export const _scanDryRunPage = internalQuery({
  args: {
    campaignId: v.string(),
    source: v.union(v.literal("registrations"), v.literal("users")),
    cursor: v.union(v.string(), v.null()),
    remainingCap: v.optional(v.number()),
  },
  handler: async (ctx, args) => {
    const page = await readSourcePage(ctx, args.source, args.cursor, SOURCE_PAGE_SIZE);
    let eligible = 0;
    let skippedInvalid = 0;
    let skippedSuppressed = 0;
    let skippedDeleting = 0;
    let skippedDuplicate = 0;
    const seenEmails: string[] = [];

    for (const row of page.rows) {
      const validated = validateBroadcastEmail(row.rawEmail);
      if (!validated.ok) {
        skippedInvalid++;
        continue;
      }
      if (await isCampaignAlreadyStamped(ctx, args.campaignId, validated.normalizedEmail)) {
        skippedDuplicate++;
        continue;
      }
      if (await isEmailSuppressedForMarketing(ctx, validated.normalizedEmail)) {
        skippedSuppressed++;
        continue;
      }
      if (
        await isRecipientAccountDeleting(
          ctx,
          row.targetType,
          row.targetId,
          validated.normalizedEmail,
        )
      ) {
        skippedDeleting++;
        continue;
      }
      eligible++;
      seenEmails.push(validated.normalizedEmail);
    }

    return {
      eligible,
      skippedInvalid,
      skippedSuppressed,
      skippedDeleting,
      skippedDuplicate,
      seenEmails,
      isDone: page.isDone,
      continueCursor: page.continueCursor,
    };
  },
});

export const _createBatchRun = internalMutation({
  args: {
    runId: v.string(),
    leaseId: v.string(),
    campaignId: v.string(),
    waveId: v.string(),
    source: v.union(v.literal("registrations"), v.literal("users")),
    from: v.string(),
    replyTo: v.string(),
    subject: v.string(),
    htmlTemplate: v.string(),
    textTemplate: v.string(),
    physicalAddress: v.string(),
    chunkSize: v.number(),
    pacingMs: v.number(),
    killGateCheckIntervalChunks: v.number(),
    bounceKillThreshold: v.number(),
    complaintKillThreshold: v.number(),
    maxRecipients: v.optional(v.number()),
  },
  handler: async (ctx, args) => {
    const existing = await ctx.db
      .query("batchBroadcastRuns")
      .withIndex("by_runId", (q) => q.eq("runId", args.runId))
      .first();
    if (existing) {
      throw new Error(`[batchRunner] runId already exists: ${args.runId}`);
    }
    const existingWave = await ctx.db
      .query("batchBroadcastRuns")
      .withIndex("by_waveId", (q) => q.eq("waveId", args.waveId))
      .first();
    if (existingWave) {
      throw new Error(
        `[batchRunner] waveId already used by run ${existingWave.runId}: ${args.waveId}`,
      );
    }
    for (const activeStatus of ["queued", "sending", "paused"] as const) {
      const activeRun = await ctx.db
        .query("batchBroadcastRuns")
        .withIndex("by_campaign_status", (q) =>
          q.eq("campaignId", args.campaignId).eq("status", activeStatus),
        )
        .first();
      if (activeRun) {
        throw new Error(
          `[batchRunner] campaign ${args.campaignId} already has active run ${activeRun.runId} (${activeStatus})`,
        );
      }
    }
    const failedRuns = await ctx.db
      .query("batchBroadcastRuns")
      .withIndex("by_campaign_status", (q) =>
        q.eq("campaignId", args.campaignId).eq("status", "failed"),
      )
      .collect();
    const unreconciledRun = failedRuns.find((r) => r.needsReconciliation === true);
    if (unreconciledRun) {
      throw new Error(
        `[batchRunner] campaign ${args.campaignId} has an unreconciled failed run (${unreconciledRun.runId}); reconcile it before starting a new wave`,
      );
    }
    const now = Date.now();
    const { leaseId, ...runFields } = args;
    await ctx.db.insert("batchBroadcastRuns", {
      ...runFields,
      status: "queued",
      stopRequested: false,
      nextChunkIndex: 0,
      sourceExhausted: false,
      sentCount: 0,
      skippedInvalidCount: 0,
      skippedSuppressedCount: 0,
      skippedDeletingCount: 0,
      skippedDuplicateCount: 0,
      rejectedCount: 0,
      chunksProcessed: 0,
      activeLeaseId: leaseId,
      activeLeaseExpiresAt: now + LEASE_TTL_MS,
      createdAt: now,
      updatedAt: now,
    });
    return { runId: args.runId };
  },
});

export const _markChunkDispatched = internalMutation({
  args: {
    runId: v.string(),
    leaseId: v.string(),
    chunkDocId: v.id("batchBroadcastChunks"),
  },
  handler: async (ctx, { runId, leaseId, chunkDocId }) => {
    const run = await ctx.db
      .query("batchBroadcastRuns")
      .withIndex("by_runId", (q) => q.eq("runId", runId))
      .first();
    if (!run || run.activeLeaseId !== leaseId) {
      return { ok: false as const, reason: "lease_lost" as const };
    }
    if (run.stopRequested || run.status === "stopped") {
      await ctx.db.patch(run._id, {
        status: "stopped",
        activeLeaseId: undefined,
        activeLeaseExpiresAt: undefined,
        updatedAt: Date.now(),
      });
      return { ok: false as const, reason: "stopped" as const };
    }
    const chunk = await ctx.db.get(chunkDocId);
    if (!chunk || chunk.status !== "pending") {
      return { ok: false as const, reason: "stopped" as const };
    }
    if (chunk.dispatchedAt === undefined) {
      await ctx.db.patch(chunkDocId, { dispatchedAt: Date.now() });
    }
    return { ok: true as const };
  },
});

export const _prepareOrLoadNextChunk = internalMutation({
  args: { runId: v.string(), leaseId: v.string() },
  handler: async (ctx, { runId, leaseId }) => {
    const run = await ctx.db
      .query("batchBroadcastRuns")
      .withIndex("by_runId", (q) => q.eq("runId", runId))
      .first();
    if (!run) {
      return { action: "missing" as const };
    }
    const now = Date.now();
    if (run.stopRequested || run.status === "stopped") {
      if (run.status !== "stopped") {
        await ctx.db.patch(run._id, {
          status: "stopped",
          activeLeaseId: undefined,
          activeLeaseExpiresAt: undefined,
          updatedAt: now,
        });
      }
      return { action: "stopped" as const, reason: run.stopReason ?? "stop_requested" };
    }
    if (run.status === "killed" || run.status === "completed") {
      return { action: "terminal" as const, status: run.status };
    }
    if (run.activeLeaseId !== leaseId) {
      return { action: "lease_lost" as const };
    }

    await ctx.db.patch(run._id, {
      ...(run.status === "queued" || run.status === "paused" ? { status: "sending" as const } : {}),
      activeLeaseExpiresAt: now + LEASE_TTL_MS,
      updatedAt: now,
    });

    // Resume an already-persisted pending chunk first (crash/retry safety).
    // Re-check emailSuppressions, accountDeletions, source existence, and stamps right before send.
    const pendingChunk = await ctx.db
      .query("batchBroadcastChunks")
      .withIndex("by_runId_status", (q) => q.eq("runId", runId).eq("status", "pending"))
      .first();

    if (pendingChunk) {
      const filtered: CandidateRecipient[] = [];
      let newlySuppressed = 0;
      let newlyDeleting = 0;
      let newlyDuplicate = 0;

      for (const recipient of pendingChunk.recipients) {
        if (await isCampaignAlreadyStamped(ctx, run.campaignId, recipient.normalizedEmail)) {
          newlyDuplicate++;
          continue;
        }
        if (await isEmailSuppressedForMarketing(ctx, recipient.normalizedEmail)) {
          newlySuppressed++;
          continue;
        }
        if (
          (await isRecipientAccountDeleting(
            ctx,
            recipient.targetType,
            recipient.targetId,
            recipient.normalizedEmail,
          )) ||
          !(await doesSourceRecipientExist(ctx, recipient.targetType, recipient.targetId))
        ) {
          newlyDeleting++;
          continue;
        }
        filtered.push(recipient);
      }

      const dispatchExpired =
        pendingChunk.dispatchedAt !== undefined &&
        now - pendingChunk.dispatchedAt >= RESEND_IDEMPOTENCY_TTL_MS;
      const recipientsChanged =
        newlySuppressed > 0 ||
        newlyDeleting > 0 ||
        newlyDuplicate > 0 ||
        pendingChunk.scrubbedAfterDispatch === true;

      if (pendingChunk.dispatchedAt !== undefined && (recipientsChanged || dispatchExpired)) {
        // Chunk was already dispatched to Resend before an unknown crash, and
        // either its recipients changed or Resend's 24h idempotency window
        // expired. Halt and require explicit operator reconciliation before
        // resuming so we never double-send or silently skip recipients.
        const reason = dispatchExpired
          ? `ambiguous_chunk_idempotency_expired: chunk ${pendingChunk.chunkIndex} dispatched >24h ago; reconcile in Resend before resuming`
          : `ambiguous_chunk_with_opt_out: chunk ${pendingChunk.chunkIndex} was already dispatched before recipients changed; reconcile in Resend before resuming`;
        await ctx.db.patch(pendingChunk._id, {
          status: "failed",
          recipients: filtered,
          completedAt: now,
        });
        await ctx.db.patch(run._id, {
          status: "failed",
          needsReconciliation: true,
          lastError: reason,
          activeLeaseId: undefined,
          activeLeaseExpiresAt: undefined,
          skippedSuppressedCount: run.skippedSuppressedCount + newlySuppressed,
          skippedDeletingCount: run.skippedDeletingCount + newlyDeleting,
          skippedDuplicateCount: run.skippedDuplicateCount + newlyDuplicate,
          updatedAt: now,
        });
        return { action: "terminal" as const, status: "failed" as const };
      }

      if (newlySuppressed > 0 || newlyDeleting > 0 || newlyDuplicate > 0) {
        const nextRecheckSeq = (pendingChunk.recheckSeq ?? 0) + 1;
        const baseKey = buildChunkIdempotencyKey(runId, pendingChunk.chunkIndex);
        const derivedKey = `${baseKey}:r${nextRecheckSeq}`;
        await ctx.db.patch(run._id, {
          skippedSuppressedCount: run.skippedSuppressedCount + newlySuppressed,
          skippedDeletingCount: run.skippedDeletingCount + newlyDeleting,
          skippedDuplicateCount: run.skippedDuplicateCount + newlyDuplicate,
          updatedAt: now,
        });
        if (filtered.length === 0) {
          await ctx.db.patch(pendingChunk._id, {
            recipients: [],
            status: "sent",
            sentCount: pendingChunk.sentCount,
            completedAt: now,
            recheckSeq: nextRecheckSeq,
          });
          return { action: "continue" as const };
        }
        await ctx.db.patch(pendingChunk._id, {
          recipients: filtered,
          idempotencyKey: derivedKey,
          recheckSeq: nextRecheckSeq,
        });
        return {
          action: "send_chunk" as const,
          chunkDocId: pendingChunk._id,
          chunkIndex: pendingChunk.chunkIndex,
          idempotencyKey: derivedKey,
          recipients: filtered,
          runSnapshot: {
            campaignId: run.campaignId,
            waveId: run.waveId,
            from: run.from,
            replyTo: run.replyTo,
            subject: run.subject,
            htmlTemplate: run.htmlTemplate,
            textTemplate: run.textTemplate,
            pacingMs: run.pacingMs,
            killGateCheckIntervalChunks: run.killGateCheckIntervalChunks,
            bounceKillThreshold: run.bounceKillThreshold,
            complaintKillThreshold: run.complaintKillThreshold,
            chunksProcessed: run.chunksProcessed,
            sentCount: run.sentCount,
          },
        };
      }

      if (pendingChunk.recipients.length === 0) {
        await ctx.db.patch(pendingChunk._id, {
          status: "sent",
          completedAt: now,
        });
        return { action: "continue" as const };
      }

      return {
        action: "send_chunk" as const,
        chunkDocId: pendingChunk._id,
        chunkIndex: pendingChunk.chunkIndex,
        idempotencyKey: pendingChunk.idempotencyKey,
        recipients: pendingChunk.recipients,
        runSnapshot: {
          campaignId: run.campaignId,
          waveId: run.waveId,
          from: run.from,
          replyTo: run.replyTo,
          subject: run.subject,
          htmlTemplate: run.htmlTemplate,
          textTemplate: run.textTemplate,
          pacingMs: run.pacingMs,
          killGateCheckIntervalChunks: run.killGateCheckIntervalChunks,
          bounceKillThreshold: run.bounceKillThreshold,
          complaintKillThreshold: run.complaintKillThreshold,
          chunksProcessed: run.chunksProcessed,
          sentCount: run.sentCount,
        },
      };
    }

    const totalScheduledSoFar = run.sentCount + run.rejectedCount;
    const remainingCap =
      run.maxRecipients !== undefined
        ? Math.max(0, run.maxRecipients - totalScheduledSoFar)
        : undefined;

    if (run.sourceExhausted || (remainingCap !== undefined && remainingCap === 0)) {
      await ctx.db.patch(run._id, {
        status: "completed",
        updatedAt: Date.now(),
      });
      return { action: "completed" as const };
    }

    const targetChunkSize = Math.min(
      run.chunkSize,
      RESEND_BATCH_MAX_SIZE,
      remainingCap ?? RESEND_BATCH_MAX_SIZE,
    );

    const picked: CandidateRecipient[] = [];
    const seenInChunk = new Set<string>();
    let cursor: string | null = run.sourceCursor ?? null;
    let sourceExhausted = false;
    let skippedInvalid = 0;
    let skippedSuppressed = 0;
    let skippedDeleting = 0;
    let skippedDuplicate = 0;

    for (let pageNum = 0; pageNum < MAX_SCAN_PAGES_PER_MUTATION; pageNum++) {
      const needed = targetChunkSize - picked.length;
      if (needed <= 0) break;

      // Read a bounded page sized so we don't drop leftover rows past the cursor.
      const page = await readSourcePage(
        ctx,
        run.source,
        cursor,
        Math.min(needed, SOURCE_PAGE_SIZE),
      );
      cursor = page.continueCursor;
      sourceExhausted = page.isDone;

      for (const row of page.rows) {
        const validated = validateBroadcastEmail(row.rawEmail);
        if (!validated.ok) {
          skippedInvalid++;
          continue;
        }
        if (seenInChunk.has(validated.normalizedEmail)) {
          skippedDuplicate++;
          continue;
        }
        if (await isCampaignAlreadyStamped(ctx, run.campaignId, validated.normalizedEmail)) {
          skippedDuplicate++;
          continue;
        }
        if (await isEmailSuppressedForMarketing(ctx, validated.normalizedEmail)) {
          skippedSuppressed++;
          continue;
        }
        if (
          await isRecipientAccountDeleting(
            ctx,
            row.targetType,
            row.targetId,
            validated.normalizedEmail,
          )
        ) {
          skippedDeleting++;
          continue;
        }
        seenInChunk.add(validated.normalizedEmail);
        picked.push({
          normalizedEmail: validated.normalizedEmail,
          targetType: row.targetType,
          targetId: row.targetId,
        });
      }

      if (sourceExhausted) break;
    }

    if (picked.length === 0) {
      await ctx.db.patch(run._id, {
        sourceCursor: cursor ?? undefined,
        sourceExhausted,
        skippedInvalidCount: run.skippedInvalidCount + skippedInvalid,
        skippedSuppressedCount: run.skippedSuppressedCount + skippedSuppressed,
        skippedDeletingCount: run.skippedDeletingCount + skippedDeleting,
        skippedDuplicateCount: run.skippedDuplicateCount + skippedDuplicate,
        status: sourceExhausted ? "completed" : "sending",
        ...(sourceExhausted
          ? { activeLeaseId: undefined, activeLeaseExpiresAt: undefined }
          : {}),
        updatedAt: now,
      });
      return sourceExhausted
        ? { action: "completed" as const }
        : { action: "continue" as const };
    }

    const chunkIndex = run.nextChunkIndex;
    const idempotencyKey = buildChunkIdempotencyKey(runId, chunkIndex);
    const chunkDocId = await ctx.db.insert("batchBroadcastChunks", {
      runId,
      chunkIndex,
      idempotencyKey,
      status: "pending",
      recipients: picked,
      sentCount: 0,
      rejectedCount: 0,
      createdAt: now,
    });

    await ctx.db.patch(run._id, {
      nextChunkIndex: chunkIndex + 1,
      sourceCursor: cursor ?? undefined,
      sourceExhausted,
      skippedInvalidCount: run.skippedInvalidCount + skippedInvalid,
      skippedSuppressedCount: run.skippedSuppressedCount + skippedSuppressed,
      skippedDeletingCount: run.skippedDeletingCount + skippedDeleting,
      skippedDuplicateCount: run.skippedDuplicateCount + skippedDuplicate,
      updatedAt: now,
    });

    return {
      action: "send_chunk" as const,
      chunkDocId,
      chunkIndex,
      idempotencyKey,
      recipients: picked,
      runSnapshot: {
        campaignId: run.campaignId,
        waveId: run.waveId,
        from: run.from,
        replyTo: run.replyTo,
        subject: run.subject,
        htmlTemplate: run.htmlTemplate,
        textTemplate: run.textTemplate,
        pacingMs: run.pacingMs,
        killGateCheckIntervalChunks: run.killGateCheckIntervalChunks,
        bounceKillThreshold: run.bounceKillThreshold,
        complaintKillThreshold: run.complaintKillThreshold,
        chunksProcessed: run.chunksProcessed,
        sentCount: run.sentCount,
      },
    };
  },
});

export const _isRunActive = internalQuery({
  args: {
    runId: v.string(),
    leaseId: v.string(),
    recipients: v.array(
      v.object({
        normalizedEmail: v.string(),
        targetType: v.union(v.literal("user"), v.literal("registration")),
        targetId: v.string(),
      }),
    ),
  },
  handler: async (ctx, { runId, leaseId, recipients }) => {
    const run = await ctx.db
      .query("batchBroadcastRuns")
      .withIndex("by_runId", (q) => q.eq("runId", runId))
      .first();
    if (!run || run.activeLeaseId !== leaseId) return false;
    if (run.stopRequested || (run.status !== "queued" && run.status !== "sending")) {
      return false;
    }
    for (const recipient of recipients) {
      if (await isEmailSuppressedForMarketing(ctx, recipient.normalizedEmail)) {
        return false;
      }
      if (
        (await isRecipientAccountDeleting(
          ctx,
          recipient.targetType,
          recipient.targetId,
          recipient.normalizedEmail,
        )) ||
        !(await doesSourceRecipientExist(ctx, recipient.targetType, recipient.targetId))
      ) {
        return false;
      }
    }
    return true;
  },
});

export const _completeBatchChunk = internalMutation({
  args: {
    runId: v.string(),
    leaseId: v.string(),
    chunkDocId: v.id("batchBroadcastChunks"),
    sentEmails: v.array(v.string()),
    rejectedEmails: v.array(v.string()),
    withdrawn: v.boolean(),
    failureError: v.optional(v.string()),
  },
  handler: async (ctx, args) => {
    const run = await ctx.db
      .query("batchBroadcastRuns")
      .withIndex("by_runId", (q) => q.eq("runId", args.runId))
      .first();
    if (!run || run.activeLeaseId !== args.leaseId) return;
    const chunk = await ctx.db.get(args.chunkDocId);
    if (!chunk || chunk.status !== "pending") return;
    const now = Date.now();

    const activeRecipientByEmail = new Map(
      chunk.recipients.map((r) => [r.normalizedEmail, r]),
    );
    const handled = new Set<string>();
    for (const email of args.sentEmails) {
      const normalizedEmail = email.trim().toLowerCase();
      handled.add(normalizedEmail);
      // Do not recreate stamps for recipients erased while the batch POST was in flight.
      const currentRecipient = activeRecipientByEmail.get(normalizedEmail);
      if (!currentRecipient) continue;
      if (
        await isRecipientAccountDeleting(
          ctx,
          currentRecipient.targetType,
          currentRecipient.targetId,
          normalizedEmail,
        )
      ) {
        continue;
      }
      const existingStamp = await ctx.db
        .query("batchBroadcastStamps")
        .withIndex("by_campaign_email", (q) =>
          q.eq("campaignId", run.campaignId).eq("normalizedEmail", normalizedEmail),
        )
        .first();
      if (!existingStamp) {
        await ctx.db.insert("batchBroadcastStamps", {
          campaignId: run.campaignId,
          normalizedEmail,
          waveId: run.waveId,
          runId: run.runId,
          sentAt: now,
        });
      }
    }

    for (const email of args.rejectedEmails) {
      const normalizedEmail = email.trim().toLowerCase();
      handled.add(normalizedEmail);
      const currentRecipient = activeRecipientByEmail.get(normalizedEmail);
      if (!currentRecipient) continue;
      if (
        await isRecipientAccountDeleting(
          ctx,
          currentRecipient.targetType,
          currentRecipient.targetId,
          normalizedEmail,
        )
      ) {
        continue;
      }
      const existing = await ctx.db
        .query("emailSuppressions")
        .withIndex("by_normalized_email", (q) => q.eq("normalizedEmail", normalizedEmail))
        .first();
      if (!existing) {
        await ctx.db.insert("emailSuppressions", {
          normalizedEmail,
          reason: "bounce",
          suppressedAt: now,
          source: `batch-422-bisect:${run.runId}`,
        });
      } else if (existing.reason === "unsubscribe") {
        await ctx.db.patch(existing._id, {
          reason: "bounce",
          suppressedAt: now,
          source: `batch-422-bisect:${run.runId}`,
        });
      }
    }

    const remainingRecipients = chunk.recipients.filter(
      (r) => !handled.has(r.normalizedEmail),
    );
    const totalChunkSent = chunk.sentCount + args.sentEmails.length;
    const totalChunkRejected = chunk.rejectedCount + args.rejectedEmails.length;

    if (args.failureError !== undefined) {
      await ctx.db.patch(args.chunkDocId, {
        status: remainingRecipients.length > 0 ? "failed" : "sent",
        recipients: remainingRecipients,
        sentCount: totalChunkSent,
        rejectedCount: totalChunkRejected,
        completedAt: now,
      });
      await ctx.db.patch(run._id, {
        status: "failed",
        needsReconciliation: remainingRecipients.length > 0 ? true : undefined,
        lastError: args.failureError,
        sentCount: run.sentCount + args.sentEmails.length,
        rejectedCount: run.rejectedCount + args.rejectedEmails.length,
        chunksProcessed:
          remainingRecipients.length === 0 ? run.chunksProcessed + 1 : run.chunksProcessed,
        activeLeaseId: undefined,
        activeLeaseExpiresAt: undefined,
        updatedAt: now,
      });
      return;
    }

    if (args.withdrawn && remainingRecipients.length > 0) {
      const nextRecheckSeq = (chunk.recheckSeq ?? 0) + 1;
      const baseKey = buildChunkIdempotencyKey(args.runId, chunk.chunkIndex);
      await ctx.db.patch(args.chunkDocId, {
        status: "pending",
        recipients: remainingRecipients,
        sentCount: totalChunkSent,
        rejectedCount: totalChunkRejected,
        recheckSeq: nextRecheckSeq,
        idempotencyKey: `${baseKey}:r${nextRecheckSeq}`,
        dispatchedAt: undefined,
      });
      await ctx.db.patch(run._id, {
        sentCount: run.sentCount + args.sentEmails.length,
        rejectedCount: run.rejectedCount + args.rejectedEmails.length,
        status: "stopped",
        activeLeaseId: undefined,
        activeLeaseExpiresAt: undefined,
        updatedAt: now,
      });
      return;
    }

    const chunkStatus = totalChunkRejected > 0 ? "partial" : "sent";
    const stopping = args.withdrawn || run.stopRequested;

    await ctx.db.patch(args.chunkDocId, {
      status: chunkStatus,
      recipients: [],
      sentCount: totalChunkSent,
      rejectedCount: totalChunkRejected,
      completedAt: now,
    });

    await ctx.db.patch(run._id, {
      sentCount: run.sentCount + args.sentEmails.length,
      rejectedCount: run.rejectedCount + args.rejectedEmails.length,
      chunksProcessed: run.chunksProcessed + 1,
      status: stopping ? "stopped" : run.status,
      ...(stopping
        ? { activeLeaseId: undefined, activeLeaseExpiresAt: undefined }
        : { activeLeaseExpiresAt: now + LEASE_TTL_MS }),
      updatedAt: now,
    });
  },
});

export const _markRunKilled = internalMutation({
  args: { runId: v.string(), reason: v.string() },
  handler: async (ctx, { runId, reason }) => {
    const run = await ctx.db
      .query("batchBroadcastRuns")
      .withIndex("by_runId", (q) => q.eq("runId", runId))
      .first();
    if (!run) return;
    await ctx.db.patch(run._id, {
      status: "killed",
      killGateReason: reason,
      activeLeaseId: undefined,
      activeLeaseExpiresAt: undefined,
      updatedAt: Date.now(),
    });
  },
});

export const _markRunFailed = internalMutation({
  args: { runId: v.string(), error: v.string() },
  handler: async (ctx, { runId, error }) => {
    const run = await ctx.db
      .query("batchBroadcastRuns")
      .withIndex("by_runId", (q) => q.eq("runId", runId))
      .first();
    if (!run) return;
    await ctx.db.patch(run._id, {
      status: "failed",
      lastError: error.slice(0, 500),
      activeLeaseId: undefined,
      activeLeaseExpiresAt: undefined,
      updatedAt: Date.now(),
    });
  },
});

export const _prepareResumeRun = internalMutation({
  args: {
    runId: v.string(),
    leaseId: v.string(),
    reconciledChunkResolution: v.optional(
      v.union(v.literal("already_sent"), v.literal("not_sent")),
    ),
  },
  handler: async (ctx, { runId, leaseId, reconciledChunkResolution }) => {
    const run = await ctx.db
      .query("batchBroadcastRuns")
      .withIndex("by_runId", (q) => q.eq("runId", runId))
      .first();
    if (!run) {
      throw new Error(`[batchRunner] unknown runId: ${runId}`);
    }
    if (run.status === "completed") {
      return { resumable: false as const, reason: "already_completed" };
    }
    if (run.status === "killed") {
      return {
        resumable: false as const,
        reason: `killed:${run.killGateReason ?? "kill_gate_tripped"}`,
      };
    }
    const now = Date.now();
    if (run.needsReconciliation && !reconciledChunkResolution) {
      return {
        resumable: false as const,
        reason: `needs_reconciliation:${run.lastError ?? "manual_reconciliation_required"}`,
      };
    }
    for (const activeStatus of ["queued", "sending", "paused"] as const) {
      const otherRuns = await ctx.db
        .query("batchBroadcastRuns")
        .withIndex("by_campaign_status", (q) =>
          q.eq("campaignId", run.campaignId).eq("status", activeStatus),
        )
        .collect();
      const conflict = otherRuns.find((other) => other.runId !== runId);
      if (conflict) {
        return {
          resumable: false as const,
          reason: `campaign_already_active:${conflict.runId}`,
        };
      }
    }
    if (!run.needsReconciliation) {
      const failedRuns = await ctx.db
        .query("batchBroadcastRuns")
        .withIndex("by_campaign_status", (q) =>
          q.eq("campaignId", run.campaignId).eq("status", "failed"),
        )
        .collect();
      const unreconciledPeer = failedRuns.find(
        (other) => other.runId !== runId && other.needsReconciliation === true,
      );
      if (unreconciledPeer) {
        return {
          resumable: false as const,
          reason: `campaign_has_unreconciled_run:${unreconciledPeer.runId}`,
        };
      }
    }
    if (
      run.status === "sending" &&
      run.activeLeaseExpiresAt !== undefined &&
      run.activeLeaseExpiresAt > now
    ) {
      return { resumable: false as const, reason: "already_sending" };
    }
    let reconciledSentCount = 0;
    let reconciledChunksProcessed = 0;
    if (run.needsReconciliation) {
      const failedChunk = await ctx.db
        .query("batchBroadcastChunks")
        .withIndex("by_runId_status", (q) => q.eq("runId", runId).eq("status", "failed"))
        .first();
      if (failedChunk) {
        if (reconciledChunkResolution === "already_sent") {
          reconciledSentCount = failedChunk.recipients.length;
          reconciledChunksProcessed = 1;
          for (const recipient of failedChunk.recipients) {
            if (
              await isRecipientAccountDeleting(
                ctx,
                recipient.targetType,
                recipient.targetId,
                recipient.normalizedEmail,
              )
            ) {
              continue;
            }
            const existingStamp = await ctx.db
              .query("batchBroadcastStamps")
              .withIndex("by_campaign_email", (q) =>
                q
                  .eq("campaignId", run.campaignId)
                  .eq("normalizedEmail", recipient.normalizedEmail),
              )
              .first();
            if (!existingStamp) {
              await ctx.db.insert("batchBroadcastStamps", {
                campaignId: run.campaignId,
                normalizedEmail: recipient.normalizedEmail,
                waveId: run.waveId,
                runId: run.runId,
                sentAt: now,
              });
            }
          }
          await ctx.db.patch(failedChunk._id, {
            status: "sent",
            sentCount: failedChunk.sentCount + reconciledSentCount,
            recipients: [],
            completedAt: now,
          });
        } else {
          const nextRecheckSeq = (failedChunk.recheckSeq ?? 0) + 1;
          const baseKey = buildChunkIdempotencyKey(runId, failedChunk.chunkIndex);
          await ctx.db.patch(failedChunk._id, {
            status: "pending",
            idempotencyKey: `${baseKey}:r${nextRecheckSeq}`,
            recheckSeq: nextRecheckSeq,
            dispatchedAt: undefined,
            scrubbedAfterDispatch: undefined,
            completedAt: undefined,
          });
        }
      }
    }
    await ctx.db.patch(run._id, {
      status: "sending",
      stopRequested: false,
      lastError: undefined,
      needsReconciliation: undefined,
      sentCount: run.sentCount + reconciledSentCount,
      chunksProcessed: run.chunksProcessed + reconciledChunksProcessed,
      activeLeaseId: leaseId,
      activeLeaseExpiresAt: now + LEASE_TTL_MS,
      updatedAt: now,
    });
    return { resumable: true as const };
  },
});

export const stopBatchBroadcastRun = internalMutation({
  args: {
    runId: v.string(),
    reason: v.optional(v.string()),
  },
  handler: async (ctx, { runId, reason }) => {
    const run = await ctx.db
      .query("batchBroadcastRuns")
      .withIndex("by_runId", (q) => q.eq("runId", runId))
      .first();
    if (!run) {
      throw new Error(`[batchRunner] unknown runId: ${runId}`);
    }
    const now = Date.now();
    const immediateStop = run.status === "queued" || run.status === "paused";
    await ctx.db.patch(run._id, {
      stopRequested: true,
      stopReason: reason ?? "operator_stopped",
      ...(immediateStop ? { status: "stopped" as const } : {}),
      updatedAt: now,
    });
    return { runId, status: immediateStop ? "stopped" : run.status, stopRequested: true };
  },
});

export const getBatchBroadcastStatus = internalQuery({
  args: { runId: v.string() },
  handler: async (ctx, { runId }) => {
    const run = await ctx.db
      .query("batchBroadcastRuns")
      .withIndex("by_runId", (q) => q.eq("runId", runId))
      .first();
    if (!run) return null;
    const pendingChunk = await ctx.db
      .query("batchBroadcastChunks")
      .withIndex("by_runId_status", (q) => q.eq("runId", runId).eq("status", "pending"))
      .first();
    return {
      runId: run.runId,
      campaignId: run.campaignId,
      waveId: run.waveId,
      source: run.source,
      status: run.status,
      stopRequested: run.stopRequested,
      stopReason: run.stopReason ?? null,
      from: run.from,
      replyTo: run.replyTo,
      sentCount: run.sentCount,
      rejectedCount: run.rejectedCount,
      skippedInvalidCount: run.skippedInvalidCount,
      skippedSuppressedCount: run.skippedSuppressedCount,
      skippedDeletingCount: run.skippedDeletingCount,
      skippedDuplicateCount: run.skippedDuplicateCount,
      chunksProcessed: run.chunksProcessed,
      nextChunkIndex: run.nextChunkIndex,
      sourceExhausted: run.sourceExhausted,
      pendingChunkIndex: pendingChunk?.chunkIndex ?? null,
      killGateReason: run.killGateReason ?? null,
      lastError: run.lastError ?? null,
    };
  },
});

async function checkMidWaveKillGate(
  ctx: ActionCtx,
  args: {
    waveId: string;
    sentCount: number;
    bounceKillThreshold: number;
    complaintKillThreshold: number;
  },
): Promise<{ tripped: false } | { tripped: true; reason: string }> {
  const stats = await ctx.runAction(internal.broadcast.metrics.getBroadcastStats, {
    broadcastId: args.waveId,
  });
  const bouncedCount = stats.counts["email.bounced"] ?? 0;
  const complainedCount = stats.counts["email.complained"] ?? 0;
  // When no email.delivered webhooks have landed yet, bound the rate by total
  // emails already sent so a single early bounce cannot falsely kill a healthy
  // wave, while an all-bounce wave still trips once bounces exceed the threshold.
  const fallbackDenominator = Math.max(args.sentCount, bouncedCount);
  const effectiveBounceRate =
    stats.bounceRate !== null
      ? stats.bounceRate
      : bouncedCount > 0 && fallbackDenominator > 0
        ? bouncedCount / fallbackDenominator
        : null;
  if (effectiveBounceRate !== null && effectiveBounceRate > args.bounceKillThreshold) {
    return {
      tripped: true,
      reason: `bounce_rate_${(effectiveBounceRate * 100).toFixed(2)}%_exceeded_${(args.bounceKillThreshold * 100).toFixed(2)}%`,
    };
  }
  const effectiveComplaintRate =
    stats.complaintRate !== null
      ? stats.complaintRate
      : complainedCount > 0 && args.sentCount > 0
        ? complainedCount / args.sentCount
        : null;
  if (effectiveComplaintRate !== null && effectiveComplaintRate > args.complaintKillThreshold) {
    return {
      tripped: true,
      reason: `complaint_rate_${(effectiveComplaintRate * 100).toFixed(3)}%_exceeded_${(args.complaintKillThreshold * 100).toFixed(3)}%`,
    };
  }
  return { tripped: false };
}

async function buildBatchMessages(args: {
  recipients: readonly CandidateRecipient[];
  campaignId: string;
  waveId: string;
  from: string;
  replyTo: string;
  subject: string;
  htmlTemplate: string;
  textTemplate: string;
}): Promise<BroadcastBatchMessage[]> {
  const tags = [
    { name: "campaign_id", value: sanitizeResendTagValue(args.campaignId) },
    { name: "wave_id", value: sanitizeResendTagValue(args.waveId) },
  ];
  const messages: BroadcastBatchMessage[] = [];
  for (const recipient of args.recipients) {
    const unsubscribeUrl =
      recipient.targetType === "user"
        ? await buildUnsubscribeUrl(recipient.targetId, "marketing")
        : await buildContactUnsubscribeUrl("registration", recipient.targetId, "marketing");
    if (!unsubscribeUrl) {
      throw new Error(
        "[batchRunner] EMAIL_UNSUBSCRIBE_SECRET and https CONVEX_SITE_URL must be configured before sending",
      );
    }
    const headers = listUnsubscribeHeaders(unsubscribeUrl);
    messages.push({
      from: args.from,
      to: recipient.normalizedEmail,
      replyTo: args.replyTo,
      subject: args.subject,
      html: args.htmlTemplate.split(UNSUBSCRIBE_URL_PLACEHOLDER).join(unsubscribeUrl),
      text: args.textTemplate.split(UNSUBSCRIBE_URL_PLACEHOLDER).join(unsubscribeUrl),
      headers,
      tags,
    });
  }
  return messages;
}

async function runChunkLoop(
  ctx: ActionCtx,
  runId: string,
  leaseId: string,
  maxChunksPerInvocation: number,
): Promise<{
  status: string;
  chunksSentThisInvocation: number;
  scheduledContinuation: boolean;
}> {
  let chunksSentThisInvocation = 0;
  let pacer: BatchPacer | null = null;
  let transport: BroadcastBatchTransport | null = null;

  for (let step = 0; step < maxChunksPerInvocation; step++) {
    const next = await ctx.runMutation(
      internal.broadcast.batchRunner._prepareOrLoadNextChunk,
      { runId, leaseId },
    );

    if (next.action === "missing") {
      return { status: "missing", chunksSentThisInvocation, scheduledContinuation: false };
    }
    if (next.action === "lease_lost") {
      return { status: "lease_lost", chunksSentThisInvocation, scheduledContinuation: false };
    }
    if (next.action === "stopped") {
      return { status: "stopped", chunksSentThisInvocation, scheduledContinuation: false };
    }
    if (next.action === "completed") {
      return { status: "completed", chunksSentThisInvocation, scheduledContinuation: false };
    }
    if (next.action === "terminal") {
      return { status: next.status, chunksSentThisInvocation, scheduledContinuation: false };
    }
    if (next.action === "continue") {
      continue;
    }

    const { runSnapshot } = next;
    const shouldCheckKillGate =
      runSnapshot.chunksProcessed > 0 &&
      runSnapshot.chunksProcessed % runSnapshot.killGateCheckIntervalChunks === 0;

    if (shouldCheckKillGate) {
      const gate = await checkMidWaveKillGate(ctx, {
        waveId: runSnapshot.waveId,
        sentCount: runSnapshot.sentCount,
        bounceKillThreshold: runSnapshot.bounceKillThreshold,
        complaintKillThreshold: runSnapshot.complaintKillThreshold,
      });
      if (gate.tripped) {
        await ctx.runMutation(internal.broadcast.batchRunner._markRunKilled, {
          runId,
          reason: gate.reason,
        });
        console.warn(`[batchRunner] run=${runId} halted by mid-wave kill gate: ${gate.reason}`);
        return { status: "killed", chunksSentThisInvocation, scheduledContinuation: false };
      }
    }

    pacer ??= new BatchPacer({
      pacingMs: runSnapshot.pacingMs,
      ...(testPacingSleep ? { sleep: testPacingSleep } : {}),
    });

    try {
      transport ??= createTransport(runSnapshot.from, runSnapshot.replyTo);
      const messages = await buildBatchMessages({
        recipients: next.recipients,
        campaignId: runSnapshot.campaignId,
        waveId: runSnapshot.waveId,
        from: runSnapshot.from,
        replyTo: runSnapshot.replyTo,
        subject: runSnapshot.subject,
        htmlTemplate: runSnapshot.htmlTemplate,
        textTemplate: runSnapshot.textTemplate,
      });

      const dispatchClaim = await ctx.runMutation(
        internal.broadcast.batchRunner._markChunkDispatched,
        { runId, leaseId, chunkDocId: next.chunkDocId },
      );
      if (!dispatchClaim.ok) {
        return {
          status: dispatchClaim.reason,
          chunksSentThisInvocation,
          scheduledContinuation: false,
        };
      }

      const result = await sendChunkWithBisect({
        transport,
        messages,
        baseIdempotencyKey: next.idempotencyKey,
        pacer,
        stillWanted: () =>
          ctx.runQuery(internal.broadcast.batchRunner._isRunActive, {
            runId,
            leaseId,
            recipients: next.recipients,
          }),
      });

      for (const rejected of result.rejected) {
        console.warn(
          `[batchRunner] run=${runId} isolated ${rejected.status} recipient ${maskEmailForLog(rejected.email)}`,
        );
      }

      await ctx.runMutation(internal.broadcast.batchRunner._completeBatchChunk, {
        runId,
        leaseId,
        chunkDocId: next.chunkDocId,
        sentEmails: result.sent.map((entry) => entry.email),
        rejectedEmails: result.rejected.map((entry) => entry.email),
        withdrawn: result.withdrawn,
      });

      chunksSentThisInvocation++;
      if (result.withdrawn) {
        return { status: "stopped", chunksSentThisInvocation, scheduledContinuation: false };
      }
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      if (
        err instanceof BatchPartialSendError &&
        (err.sent.length > 0 || err.rejected.length > 0)
      ) {
        await ctx.runMutation(internal.broadcast.batchRunner._completeBatchChunk, {
          runId,
          leaseId,
          chunkDocId: next.chunkDocId,
          sentEmails: err.sent.map((entry) => entry.email),
          rejectedEmails: err.rejected.map((entry) => entry.email),
          withdrawn: false,
          failureError: message,
        });
      } else {
        await ctx.runMutation(internal.broadcast.batchRunner._markRunFailed, {
          runId,
          error: message,
        });
      }
      throw err;
    }
  }

  // More work may remain; schedule continuation cleanly within Convex action budget.
  await ctx.scheduler.runAfter(
    0,
    internal.broadcast.batchRunner.processBatchWaveChunks,
    { runId, leaseId, maxChunksPerInvocation },
  );
  return { status: "sending", chunksSentThisInvocation, scheduledContinuation: true };
}

export const processBatchWaveChunks = internalAction({
  args: {
    runId: v.string(),
    leaseId: v.string(),
    maxChunksPerInvocation: v.optional(v.number()),
  },
  handler: async (ctx, args) => {
    const limit = Math.max(1, args.maxChunksPerInvocation ?? DEFAULT_MAX_CHUNKS_PER_INVOCATION);
    return await runChunkLoop(ctx, args.runId, args.leaseId, limit);
  },
});

export const startBatchBroadcast = internalAction({
  args: {
    campaignId: v.string(),
    waveId: v.string(),
    source: v.union(v.literal("registrations"), v.literal("users")),
    subject: v.string(),
    htmlTemplate: v.string(),
    textTemplate: v.string(),
    physicalAddress: v.string(),
    from: v.optional(v.string()),
    replyTo: v.optional(v.string()),
    chunkSize: v.optional(v.number()),
    pacingMs: v.optional(v.number()),
    killGateCheckIntervalChunks: v.optional(v.number()),
    bounceKillThreshold: v.optional(v.number()),
    complaintKillThreshold: v.optional(v.number()),
    maxRecipients: v.optional(v.number()),
    maxChunksPerInvocation: v.optional(v.number()),
    dryRun: v.optional(v.boolean()),
  },
  handler: async (ctx, args) => {
    validateTemplatesAndAddress({
      subject: args.subject,
      htmlTemplate: args.htmlTemplate,
      textTemplate: args.textTemplate,
      physicalAddress: args.physicalAddress,
    });

    const dryRun = args.dryRun ?? true;
    const from = resolveBroadcastFrom(args.from);
    const replyTo = args.replyTo?.trim() || DEFAULT_BROADCAST_REPLY_TO;
    const chunkSize = Math.min(
      Math.max(1, Math.floor(args.chunkSize ?? RESEND_BATCH_MAX_SIZE)),
      RESEND_BATCH_MAX_SIZE,
    );
    const pacingMs = Math.max(args.pacingMs ?? DEFAULT_BATCH_PACING_MS, MIN_BATCH_PACING_MS);
    const killGateCheckIntervalChunks = Math.max(
      1,
      Math.floor(args.killGateCheckIntervalChunks ?? DEFAULT_KILL_GATE_INTERVAL_CHUNKS),
    );
    const bounceKillThreshold = args.bounceKillThreshold ?? DEFAULT_BOUNCE_KILL_THRESHOLD;
    const complaintKillThreshold = args.complaintKillThreshold ?? DEFAULT_COMPLAINT_KILL_THRESHOLD;
    const canonicalCampaignId = sanitizeResendTagValue(args.campaignId);
    const canonicalWaveId = sanitizeResendTagValue(args.waveId);
    const sampleTags = [
      { name: "campaign_id", value: canonicalCampaignId },
      { name: "wave_id", value: canonicalWaveId },
    ];

    if (dryRun) {
      let cursor: string | null = null;
      let eligibleCount = 0;
      let skippedInvalidCount = 0;
      let skippedSuppressedCount = 0;
      let skippedDeletingCount = 0;
      let skippedDuplicateCount = 0;
      const seen = new Set<string>();

      for (let guard = 0; guard < 10_000; guard++) {
        const remainingCap =
          args.maxRecipients !== undefined
            ? Math.max(0, args.maxRecipients - eligibleCount)
            : undefined;
        if (remainingCap !== undefined && remainingCap === 0) break;

        const page: {
          eligible: number;
          skippedInvalid: number;
          skippedSuppressed: number;
          skippedDeleting: number;
          skippedDuplicate: number;
          seenEmails: string[];
          isDone: boolean;
          continueCursor: string;
        } = await ctx.runQuery(internal.broadcast.batchRunner._scanDryRunPage, {
          campaignId: canonicalCampaignId,
          source: args.source,
          cursor,
          remainingCap,
        });

        skippedInvalidCount += page.skippedInvalid;
        skippedSuppressedCount += page.skippedSuppressed;
        skippedDeletingCount += page.skippedDeleting;
        skippedDuplicateCount += page.skippedDuplicate;
        for (const email of page.seenEmails) {
          if (args.maxRecipients !== undefined && eligibleCount >= args.maxRecipients) {
            break;
          }
          if (seen.has(email)) {
            skippedDuplicateCount++;
          } else {
            seen.add(email);
            eligibleCount++;
          }
        }
        if (
          page.isDone ||
          (args.maxRecipients !== undefined && eligibleCount >= args.maxRecipients)
        ) {
          break;
        }
        cursor = page.continueCursor;
      }

      return {
        dryRun: true as const,
        campaignId: canonicalCampaignId,
        waveId: canonicalWaveId,
        source: args.source,
        from,
        replyTo,
        chunkSize,
        pacingMs,
        eligibleCount,
        skippedInvalidCount,
        skippedSuppressedCount,
        skippedDeletingCount,
        skippedDuplicateCount,
        estimatedChunks: Math.ceil(eligibleCount / chunkSize),
        sampleTags,
      };
    }

    const runId = `batch-${canonicalCampaignId.slice(0, 32)}-${canonicalWaveId.slice(0, 32)}-${Date.now()}`;
    const leaseId = makeLeaseId();
    await ctx.runMutation(internal.broadcast.batchRunner._createBatchRun, {
      runId,
      leaseId,
      campaignId: canonicalCampaignId,
      waveId: canonicalWaveId,
      source: args.source,
      from,
      replyTo,
      subject: args.subject,
      htmlTemplate: args.htmlTemplate,
      textTemplate: args.textTemplate,
      physicalAddress: args.physicalAddress,
      chunkSize,
      pacingMs,
      killGateCheckIntervalChunks,
      bounceKillThreshold,
      complaintKillThreshold,
      maxRecipients: args.maxRecipients,
    });

    const loopResult = await runChunkLoop(
      ctx,
      runId,
      leaseId,
      Math.max(1, args.maxChunksPerInvocation ?? DEFAULT_MAX_CHUNKS_PER_INVOCATION),
    );
    return {
      dryRun: false as const,
      runId,
      ...loopResult,
    };
  },
});

export type BatchStatusSnapshot = {
  runId: string;
  campaignId: string;
  waveId: string;
  source: "registrations" | "users";
  status:
    | "queued"
    | "sending"
    | "paused"
    | "stopped"
    | "killed"
    | "completed"
    | "failed";
  stopRequested: boolean;
  stopReason: string | null;
  from: string;
  replyTo: string;
  sentCount: number;
  rejectedCount: number;
  skippedInvalidCount: number;
  skippedSuppressedCount: number;
  skippedDeletingCount: number;
  skippedDuplicateCount: number;
  chunksProcessed: number;
  nextChunkIndex: number;
  sourceExhausted: boolean;
  pendingChunkIndex: number | null;
  killGateReason: string | null;
  lastError: string | null;
};

export type ResumeBatchBroadcastResult =
  | ({ dryRun: true } & BatchStatusSnapshot)
  | {
      dryRun: false;
      runId: string;
      status: string;
      resumed: false;
      reason: string;
    }
  | {
      dryRun: false;
      runId: string;
      resumed: true;
      status: string;
      chunksSentThisInvocation: number;
      scheduledContinuation: boolean;
    };

export const resumeBatchBroadcast = internalAction({
  args: {
    runId: v.string(),
    dryRun: v.optional(v.boolean()),
    maxChunksPerInvocation: v.optional(v.number()),
    reconciledChunkResolution: v.optional(
      v.union(v.literal("already_sent"), v.literal("not_sent")),
    ),
  },
  handler: async (ctx, args): Promise<ResumeBatchBroadcastResult> => {
    const dryRun = args.dryRun ?? true;
    const status: BatchStatusSnapshot | null = await ctx.runQuery(
      internal.broadcast.batchRunner.getBatchBroadcastStatus,
      { runId: args.runId },
    );
    if (!status) {
      throw new Error(`[batchRunner] unknown runId: ${args.runId}`);
    }
    if (dryRun) {
      return {
        dryRun: true as const,
        ...status,
      };
    }
    const leaseId = makeLeaseId();
    const prep: { resumable: true } | { resumable: false; reason: string } =
      await ctx.runMutation(internal.broadcast.batchRunner._prepareResumeRun, {
        runId: args.runId,
        leaseId,
        reconciledChunkResolution: args.reconciledChunkResolution,
      });
    if (!prep.resumable) {
      return {
        dryRun: false as const,
        runId: args.runId,
        status: status.status,
        resumed: false,
        reason: prep.reason,
      };
    }
    const loopResult = await runChunkLoop(
      ctx,
      args.runId,
      leaseId,
      Math.max(1, args.maxChunksPerInvocation ?? DEFAULT_MAX_CHUNKS_PER_INVOCATION),
    );
    return {
      dryRun: false as const,
      runId: args.runId,
      resumed: true,
      ...loopResult,
    };
  },
});

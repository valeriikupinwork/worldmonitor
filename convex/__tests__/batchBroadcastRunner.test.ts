import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { convexTest } from "convex-test";
import schema from "../schema";
import { internal } from "../_generated/api";
import {
  setBatchPacingSleepForTests,
  setBatchTransportForTests,
} from "../broadcast/batchRunner";
import type {
  BroadcastBatchMessage,
  BroadcastBatchSendOptions,
  BroadcastBatchSendOutcome,
  BroadcastBatchTransport,
} from "../broadcast/batchTransport";
import { ResendSendError } from "../lib/resendEmail";
import { verifyUnsubscribeToken } from "../lib/emailUnsubscribe";

const modules = import.meta.glob([
  "../**/*.ts",
  "!../**/*.test.ts",
  "!../__tests__/**",
]);

const PHYSICAL_ADDRESS = "WorldMonitor Inc., 548 Market St, San Francisco, CA 94104";
const HTML_TEMPLATE = `<p>Big update!</p><p><a href="{{UNSUBSCRIBE_URL}}">Unsubscribe</a></p><p>${PHYSICAL_ADDRESS}</p>`;
const TEXT_TEMPLATE = `Big update!\nUnsubscribe: {{UNSUBSCRIBE_URL}}\n${PHYSICAL_ADDRESS}`;

function createRecordingTransport(
  impl?: (
    messages: readonly BroadcastBatchMessage[],
    options: BroadcastBatchSendOptions,
  ) => Promise<BroadcastBatchSendOutcome>,
) {
  const calls: Array<{
    messages: readonly BroadcastBatchMessage[];
    options: BroadcastBatchSendOptions;
  }> = [];

  const transport: BroadcastBatchTransport = {
    name: "test-mock",
    maxBatchSize: 100,
    async sendBatch(messages, options) {
      calls.push({ messages, options });
      if (impl) return await impl(messages, options);
      return {
        status: "sent",
        ids: messages.map((_, idx) => `msg_${calls.length}_${idx}`),
      };
    },
  };

  return { transport, calls };
}

describe("batchBroadcastRunner", () => {
  const originalEnv = { ...process.env };
  let restoreTransport: (() => void) | null = null;
  let restoreSleep: (() => void) | null = null;

  beforeEach(() => {
    process.env.EMAIL_UNSUBSCRIBE_SECRET = "test-batch-runner-secret-32-chars!!";
    process.env.CONVEX_SITE_URL = "https://convex.worldmonitor.app";
    delete process.env.BROADCAST_FROM_EMAIL;
    restoreSleep = setBatchPacingSleepForTests(async () => {});
  });

  afterEach(() => {
    restoreTransport?.();
    restoreTransport = null;
    restoreSleep?.();
    restoreSleep = null;
    process.env = { ...originalEnv };
    vi.restoreAllMocks();
  });

  it("defaults to dryRun: true with zero Resend calls and zero DB writes", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    await t.run(async (ctx) => {
      const now = Date.now();
      await ctx.db.insert("registrations", {
        email: "Alice@RealDomain.com",
        normalizedEmail: "alice@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("registrations", {
        email: "bad@example.com",
        normalizedEmail: "bad@example.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("registrations", {
        email: "suppressed@realdomain.com",
        normalizedEmail: "suppressed@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("emailSuppressions", {
        normalizedEmail: "suppressed@realdomain.com",
        reason: "unsubscribe",
        suppressedAt: now,
        source: "test",
      });
    });

    const result = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "q2_launch",
      waveId: "wave_1",
      source: "registrations",
      subject: "WorldMonitor Q2 Launch",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
    });

    expect(result.dryRun).toBe(true);
    if (!result.dryRun) throw new Error("expected dryRun");
    expect(result.eligibleCount).toBe(1);
    expect(result.skippedInvalidCount).toBe(1);
    expect(result.skippedSuppressedCount).toBe(1);
    expect(result.from).toBe("WorldMonitor <news@mail.worldmonitor.app>");
    expect(result.replyTo).toBe("support@worldmonitor.app");
    expect(result.sampleTags).toEqual([
      { name: "campaign_id", value: "q2_launch" },
      { name: "wave_id", value: "wave_1" },
    ]);
    expect(calls).toHaveLength(0);

    const dbState = await t.run(async (ctx) => ({
      runs: await ctx.db.query("batchBroadcastRuns").collect(),
      chunks: await ctx.db.query("batchBroadcastChunks").collect(),
      stamps: await ctx.db.query("batchBroadcastStamps").collect(),
    }));
    expect(dbState.runs).toHaveLength(0);
    expect(dbState.chunks).toHaveLength(0);
    expect(dbState.stamps).toHaveLength(0);
  });

  it("sends live wave to registrations, skips suppressed/deleting/invalid, stamps recipients, and prevents double-send", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    await t.run(async (ctx) => {
      const now = Date.now();
      await ctx.db.insert("registrations", {
        email: "alice@realdomain.com",
        normalizedEmail: "alice@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("registrations", {
        email: "bob@realdomain.com",
        normalizedEmail: "bob@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("registrations", {
        email: "deleting@realdomain.com",
        normalizedEmail: "deleting@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("users", {
        userId: "user_deleting_1",
        email: "deleting@realdomain.com",
        normalizedEmail: "deleting@realdomain.com",
        firstSeenAt: now,
        lastSeenAt: now,
      });
      await ctx.db.insert("accountDeletions", {
        userId: "user_deleting_1",
        userIdHash: "hash_deleting_1",
        source: "self",
        status: "pending",
        step: "follows",
        startedAt: now,
        updatedAt: now,
      });
      await ctx.db.insert("registrations", {
        email: "qa@foo.test",
        normalizedEmail: "qa@foo.test",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("registrations", {
        email: "unsub-live@realdomain.com",
        normalizedEmail: "unsub-live@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("emailSuppressions", {
        normalizedEmail: "unsub-live@realdomain.com",
        reason: "unsubscribe",
        suppressedAt: now,
        source: "one-click-unsubscribe:marketing:registration",
      });
    });

    const first = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "q2_launch",
      waveId: "wave_1",
      source: "registrations",
      subject: "WorldMonitor Q2 Launch",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      dryRun: false,
    });

    expect(first.dryRun).toBe(false);
    if (first.dryRun) throw new Error("expected live run");
    expect(first.status).toBe("completed");
    expect(calls).toHaveLength(1);
    expect(calls[0]!.messages.map((m) => m.to)).toEqual([
      "alice@realdomain.com",
      "bob@realdomain.com",
    ]);
    expect(calls[0]!.options.idempotencyKey).toBe(`wm-batch:${first.runId}:0`);

    // Verify RFC 8058 headers + zero-PII v2 token + tags
    const firstMsg = calls[0]!.messages[0]!;
    expect(firstMsg.from).toBe("WorldMonitor <news@mail.worldmonitor.app>");
    expect(firstMsg.headers?.["List-Unsubscribe-Post"]).toBe("List-Unsubscribe=One-Click");
    const listUnsub = firstMsg.headers?.["List-Unsubscribe"] ?? "";
    const urlMatch = listUnsub.match(/^<(https:\/\/convex\.worldmonitor\.app\/email\/unsubscribe\?t=([^>]+))>$/);
    expect(urlMatch).not.toBeNull();
    expect(urlMatch![1]).not.toContain("alice@realdomain.com");
    const verified = await verifyUnsubscribeToken(urlMatch![2]!);
    expect(verified).toMatchObject({ targetTable: "registration", list: "marketing" });
    expect(firstMsg.html).toContain(urlMatch![1]!);
    expect(firstMsg.text).toContain(urlMatch![1]!);
    expect(firstMsg.tags).toEqual([
      { name: "campaign_id", value: "q2_launch" },
      { name: "wave_id", value: "wave_1" },
    ]);

    const status = await t.query(internal.broadcast.batchRunner.getBatchBroadcastStatus, {
      runId: first.runId,
    });
    expect(status?.sentCount).toBe(2);
    expect(status?.skippedInvalidCount).toBe(1);
    expect(status?.skippedSuppressedCount).toBe(1);
    expect(status?.skippedDeletingCount).toBe(1);

    // Second wave for the same campaignId must not double-send stamped recipients
    const second = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "q2_launch",
      waveId: "wave_2",
      source: "registrations",
      subject: "WorldMonitor Q2 Launch",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      dryRun: false,
    });
    expect(second.dryRun).toBe(false);
    expect(calls).toHaveLength(1);
  });

  it("bisects 422 chunk failures, delivers valid recipients, and suppresses the offending address", async () => {
    const t = convexTest(schema, modules);
    const { transport } = createRecordingTransport(async (messages) => {
      if (messages.some((m) => m.to === "poison@realdomain.com")) {
        throw new ResendSendError(422, "Invalid recipient");
      }
      return { status: "sent", ids: messages.map((_, i) => `ok_${i}`) };
    });
    restoreTransport = setBatchTransportForTests(() => transport);

    await t.run(async (ctx) => {
      const now = Date.now();
      for (const email of ["good1@realdomain.com", "poison@realdomain.com", "good2@realdomain.com"]) {
        await ctx.db.insert("registrations", {
          email,
          normalizedEmail: email,
          source: "waitlist",
          registeredAt: now,
        });
      }
    });

    const result = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "bisect_campaign",
      waveId: "wave_bisect",
      source: "registrations",
      subject: "Bisect Test",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      dryRun: false,
    });

    if (result.dryRun) throw new Error("expected live run");
    expect(result.status).toBe("completed");

    const state = await t.run(async (ctx) => ({
      stamps: await ctx.db.query("batchBroadcastStamps").collect(),
      suppressions: await ctx.db.query("emailSuppressions").collect(),
    }));
    expect(state.stamps.map((s) => s.normalizedEmail).sort()).toEqual([
      "good1@realdomain.com",
      "good2@realdomain.com",
    ]);
    expect(state.suppressions).toHaveLength(1);
    expect(state.suppressions[0]?.normalizedEmail).toBe("poison@realdomain.com");
    expect(state.suppressions[0]?.reason).toBe("unsubscribe");
    expect(state.suppressions[0]?.source).toContain("batch-422-bisect:");
    const blockedTransactional = await t.query(internal.emailSuppressions.isEmailSuppressed, {
      email: "poison@realdomain.com",
      purpose: "transactional",
    });
    const blockedMarketing = await t.query(internal.emailSuppressions.isEmailSuppressed, {
      email: "poison@realdomain.com",
      purpose: "marketing",
    });
    expect(blockedTransactional).toBe(false);
    expect(blockedMarketing).toBe(true);
  });

  it("aborts mid-wave when bounce rate exceeds 4% on broadcastEvents kill gate", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    await t.run(async (ctx) => {
      const now = Date.now();
      for (let i = 0; i < 6; i++) {
        await ctx.db.insert("registrations", {
          email: `user${i}@realdomain.com`,
          normalizedEmail: `user${i}@realdomain.com`,
          source: "waitlist",
          registeredAt: now,
        });
      }
      // Seed 100 delivered and 5 bounced (5% > 4% threshold) under batch_wave:wave_kill_1
      for (let i = 0; i < 100; i++) {
        await ctx.db.insert("broadcastEvents", {
          webhookEventId: `del_${i}`,
          broadcastId: "batch_wave:wave_kill_1",
          eventType: "email.delivered",
          occurredAt: now,
        });
      }
      for (let i = 0; i < 5; i++) {
        await ctx.db.insert("broadcastEvents", {
          webhookEventId: `bnc_${i}`,
          broadcastId: "batch_wave:wave_kill_1",
          eventType: "email.bounced",
          occurredAt: now,
        });
      }
    });

    const result = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "kill_gate_campaign",
      waveId: "wave_kill_1",
      source: "registrations",
      subject: "Kill Gate Test",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 2,
      killGateCheckIntervalChunks: 1,
      dryRun: false,
    });

    if (result.dryRun) throw new Error("expected live run");
    expect(result.status).toBe("killed");
    // Chunk 0 sent (chunksProcessed becomes 1); before chunk 1 kill gate fires and halts!
    expect(calls).toHaveLength(1);

    const status = await t.query(internal.broadcast.batchRunner.getBatchBroadcastStatus, {
      runId: result.runId,
    });
    expect(status?.status).toBe("killed");
    expect(status?.killGateReason).toContain("bounce_rate_5.00%");

    // Resume defaults to dryRun: true and refuses live resume on a killed run
    const dryResume = await t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
      runId: result.runId,
    });
    expect(dryResume.dryRun).toBe(true);

    const liveResume = await t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
      runId: result.runId,
      dryRun: false,
    });
    expect(liveResume.dryRun).toBe(false);
    if (!liveResume.dryRun) {
      expect(liveResume.resumed).toBe(false);
    }
  });

  it("supports mid-wave manual stop and durable resume without double-sending", async () => {
    const t = convexTest(schema, modules);
    let currentRunId = "";
    const { transport, calls } = createRecordingTransport(async (messages) => {
      if (calls.length === 1 && currentRunId) {
        await t.mutation(internal.broadcast.batchRunner.stopBatchBroadcastRun, {
          runId: currentRunId,
          reason: "operator_pause",
        });
      }
      return { status: "sent", ids: messages.map((_, i) => `s_${i}`) };
    });
    restoreTransport = setBatchTransportForTests(() => transport);

    await t.run(async (ctx) => {
      const now = Date.now();
      for (let i = 0; i < 4; i++) {
        await ctx.db.insert("registrations", {
          email: `resume${i}@realdomain.com`,
          normalizedEmail: `resume${i}@realdomain.com`,
          source: "waitlist",
          registeredAt: now,
        });
      }
    });

    // Trigger run via manual create + process so we know runId before first send
    currentRunId = "batch-manual-stop-test";
    const leaseId = "lease-manual-stop-test";
    await t.mutation(internal.broadcast.batchRunner._createBatchRun, {
      runId: currentRunId,
      leaseId,
      campaignId: "resume_campaign",
      waveId: "wave_resume",
      source: "registrations",
      from: "WorldMonitor <news@mail.worldmonitor.app>",
      replyTo: "support@worldmonitor.app",
      subject: "Resume Test",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 2,
      pacingMs: 400,
      killGateCheckIntervalChunks: 10,
      bounceKillThreshold: 0.04,
      complaintKillThreshold: 0.0008,
    });

    const stopped = await t.action(internal.broadcast.batchRunner.processBatchWaveChunks, {
      runId: currentRunId,
      leaseId,
    });
    expect(stopped.status).toBe("stopped");
    expect(calls).toHaveLength(1);

    const resumed = await t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
      runId: currentRunId,
      dryRun: false,
    });
    expect(resumed.dryRun).toBe(false);
    if (!resumed.dryRun) {
      expect(resumed.status).toBe("completed");
    }
    expect(calls).toHaveLength(2);
    const allSent = calls.flatMap((c) => c.messages.map((m) => m.to)).sort();
    expect(allSent).toEqual([
      "resume0@realdomain.com",
      "resume1@realdomain.com",
      "resume2@realdomain.com",
      "resume3@realdomain.com",
    ]);
  });

  it("re-checks suppressions on a pending chunk after crash and derives a fresh idempotency key", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    const runId = "batch-crash-recovery-test";
    await t.run(async (ctx) => {
      const now = Date.now();
      const reg1 = await ctx.db.insert("registrations", {
        email: "keep@realdomain.com",
        normalizedEmail: "keep@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      const reg2 = await ctx.db.insert("registrations", {
        email: "unsubbed@realdomain.com",
        normalizedEmail: "unsubbed@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("batchBroadcastRuns", {
        runId,
        campaignId: "crash_campaign",
        waveId: "wave_crash",
        source: "registrations",
        status: "failed",
        stopRequested: false,
        from: "WorldMonitor <news@mail.worldmonitor.app>",
        replyTo: "support@worldmonitor.app",
        subject: "Crash Recovery",
        htmlTemplate: HTML_TEMPLATE,
        textTemplate: TEXT_TEMPLATE,
        physicalAddress: PHYSICAL_ADDRESS,
        chunkSize: 100,
        pacingMs: 400,
        killGateCheckIntervalChunks: 10,
        bounceKillThreshold: 0.04,
        complaintKillThreshold: 0.0008,
        nextChunkIndex: 1,
        sourceExhausted: true,
        sentCount: 0,
        skippedInvalidCount: 0,
        skippedSuppressedCount: 0,
        skippedDeletingCount: 0,
        skippedDuplicateCount: 0,
        rejectedCount: 0,
        chunksProcessed: 0,
        createdAt: now,
        updatedAt: now,
      });
      await ctx.db.insert("batchBroadcastChunks", {
        runId,
        chunkIndex: 0,
        idempotencyKey: `wm-batch:${runId}:0`,
        status: "pending",
        recipients: [
          { normalizedEmail: "keep@realdomain.com", targetType: "registration", targetId: reg1 },
          { normalizedEmail: "unsubbed@realdomain.com", targetType: "registration", targetId: reg2 },
        ],
        sentCount: 0,
        rejectedCount: 0,
        createdAt: now,
      });
      // Recipient unsubscribed between crash and resume
      await ctx.db.insert("emailSuppressions", {
        normalizedEmail: "unsubbed@realdomain.com",
        reason: "unsubscribe",
        suppressedAt: now + 10,
        source: "one-click-unsubscribe:marketing:registration",
      });
    });

    const resumed = await t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
      runId,
      dryRun: false,
    });
    expect(resumed.dryRun).toBe(false);
    expect(calls).toHaveLength(1);
    expect(calls[0]!.messages.map((m) => m.to)).toEqual(["keep@realdomain.com"]);
    expect(calls[0]!.options.idempotencyKey).toBe(`wm-batch:${runId}:0:r1`);
  });

  it("rejects templates missing unsubscribe placeholder or real physical address", async () => {
    const t = convexTest(schema, modules);
    await expect(
      t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
        campaignId: "bad_tpl",
        waveId: "w1",
        source: "registrations",
        subject: "Test",
        htmlTemplate: "<p>No unsub link</p>",
        textTemplate: TEXT_TEMPLATE,
        physicalAddress: PHYSICAL_ADDRESS,
      }),
    ).rejects.toThrow("{{UNSUBSCRIBE_URL}}");

    await expect(
      t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
        campaignId: "bad_addr",
        waveId: "w1",
        source: "registrations",
        subject: "Test",
        htmlTemplate: HTML_TEMPLATE,
        textTemplate: TEXT_TEMPLATE,
        physicalAddress: "TBD",
      }),
    ).rejects.toThrow("physicalAddress");
  });

  it("preserves unsent recipients when a chunk is withdrawn mid-send and delivers them on resume", async () => {
    const t = convexTest(schema, modules);
    const sentEmails: string[] = [];
    let currentRunId = "batch-withdrawn-chunk-test";
    const leaseId = "lease-withdrawn-test";
    let callNum = 0;

    restoreTransport = setBatchTransportForTests(() => ({
      name: "withdraw-mid-bisect-mock",
      maxBatchSize: 100,
      async sendBatch(messages) {
        callNum++;
        if (callNum === 1 && messages.length === 2) {
          throw new ResendSendError(422, "Invalid recipient email address");
        }
        if (callNum === 2 && messages.length === 1) {
          // Deliver first recipient, then stop before second bisect slice runs.
          sentEmails.push(messages[0]!.to);
          await t.mutation(internal.broadcast.batchRunner.stopBatchBroadcastRun, {
            runId: currentRunId,
            reason: "pause_mid_bisect",
          });
          return { status: "sent", ids: ["msg_1"] };
        }
        for (const m of messages) sentEmails.push(m.to);
        return { status: "sent", ids: messages.map((_, i) => `msg_r_${i}`) };
      },
    }));

    await t.run(async (ctx) => {
      const now = Date.now();
      await ctx.db.insert("registrations", {
        email: "first@realdomain.com",
        normalizedEmail: "first@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("registrations", {
        email: "second@realdomain.com",
        normalizedEmail: "second@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
    });

    await t.mutation(internal.broadcast.batchRunner._createBatchRun, {
      runId: currentRunId,
      leaseId,
      campaignId: "withdraw_campaign",
      waveId: "wave_withdraw",
      source: "registrations",
      from: "WorldMonitor <news@mail.worldmonitor.app>",
      replyTo: "support@worldmonitor.app",
      subject: "Withdraw Test",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 2,
      pacingMs: 400,
      killGateCheckIntervalChunks: 10,
      bounceKillThreshold: 0.04,
      complaintKillThreshold: 0.0008,
    });

    const first = await t.action(internal.broadcast.batchRunner.processBatchWaveChunks, {
      runId: currentRunId,
      leaseId,
    });
    expect(first.status).toBe("stopped");
    expect(sentEmails).toEqual(["first@realdomain.com"]);

    const resumed = await t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
      runId: currentRunId,
      dryRun: false,
    });
    expect(resumed.dryRun).toBe(false);
    if (!resumed.dryRun) {
      expect(resumed.status).toBe("completed");
    }
    expect(sentEmails.sort()).toEqual(["first@realdomain.com", "second@realdomain.com"]);
  });

  it("halts safely instead of minting a new key when an already-dispatched pending chunk has a new opt-out", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    const runId = "batch-ambiguous-dispatch-test";
    await t.run(async (ctx) => {
      const now = Date.now();
      const reg1 = await ctx.db.insert("registrations", {
        email: "keep2@realdomain.com",
        normalizedEmail: "keep2@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      const reg2 = await ctx.db.insert("registrations", {
        email: "optedout2@realdomain.com",
        normalizedEmail: "optedout2@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("batchBroadcastRuns", {
        runId,
        campaignId: "ambiguous_campaign",
        waveId: "wave_ambiguous",
        source: "registrations",
        status: "failed",
        stopRequested: false,
        from: "WorldMonitor <news@mail.worldmonitor.app>",
        replyTo: "support@worldmonitor.app",
        subject: "Ambiguous Test",
        htmlTemplate: HTML_TEMPLATE,
        textTemplate: TEXT_TEMPLATE,
        physicalAddress: PHYSICAL_ADDRESS,
        chunkSize: 100,
        pacingMs: 400,
        killGateCheckIntervalChunks: 10,
        bounceKillThreshold: 0.04,
        complaintKillThreshold: 0.0008,
        nextChunkIndex: 1,
        sourceExhausted: true,
        sentCount: 0,
        skippedInvalidCount: 0,
        skippedSuppressedCount: 0,
        skippedDeletingCount: 0,
        skippedDuplicateCount: 0,
        rejectedCount: 0,
        chunksProcessed: 0,
        createdAt: now,
        updatedAt: now,
      });
      await ctx.db.insert("batchBroadcastChunks", {
        runId,
        chunkIndex: 0,
        idempotencyKey: `wm-batch:${runId}:0`,
        status: "pending",
        dispatchedAt: now,
        recipients: [
          { normalizedEmail: "keep2@realdomain.com", targetType: "registration", targetId: reg1 },
          { normalizedEmail: "optedout2@realdomain.com", targetType: "registration", targetId: reg2 },
        ],
        sentCount: 0,
        rejectedCount: 0,
        createdAt: now,
      });
      await ctx.db.insert("emailSuppressions", {
        normalizedEmail: "optedout2@realdomain.com",
        reason: "unsubscribe",
        suppressedAt: now + 5,
        source: "one-click-unsubscribe:marketing:registration",
      });
    });

    const resumed = await t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
      runId,
      dryRun: false,
    });
    expect(resumed.dryRun).toBe(false);
    if (!resumed.dryRun) {
      expect(resumed.status).toBe("failed");
    }
    expect(calls).toHaveLength(0);
  });

  it("canonicalizes waveId with dots and trips kill gate on zero-delivery all-bounce waves", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    await t.run(async (ctx) => {
      const now = Date.now();
      for (let i = 0; i < 4; i++) {
        await ctx.db.insert("registrations", {
          email: `bouncer${i}@realdomain.com`,
          normalizedEmail: `bouncer${i}@realdomain.com`,
          source: "waitlist",
          registeredAt: now,
        });
      }
      // Canonical waveId for "wave.1.0" is "wave_1_0", namespaced as "batch_wave:wave_1_0".
      await ctx.db.insert("broadcastEvents", {
        broadcastId: "batch_wave:wave_1_0",
        eventType: "email.bounced",
        occurredAt: now,
        webhookEventId: "evt_zero_deliv_b1",
      });
      await ctx.db.insert("broadcastEvents", {
        broadcastId: "batch_wave:wave_1_0",
        eventType: "email.bounced",
        occurredAt: now + 1,
        webhookEventId: "evt_zero_deliv_b2",
      });
    });

    const res = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "dots.campaign",
      waveId: "wave.1.0",
      source: "registrations",
      subject: "Zero Delivery Kill Test",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 2,
      killGateCheckIntervalChunks: 1,
      dryRun: false,
    });

    expect(res.dryRun).toBe(false);
    if (!res.dryRun) {
      expect(res.status).toBe("killed");
    }
    expect(calls).toHaveLength(1);
    expect(calls[0]!.messages[0]!.tags).toEqual([
      { name: "campaign_id", value: "dots_campaign" },
      { name: "wave_id", value: "wave_1_0" },
    ]);
  });

  it("skips erased registrations in pending chunks and rejects overlapping active campaign runs", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    const runId = "batch-erased-reg-test";
    await t.run(async (ctx) => {
      const now = Date.now();
      const kept = await ctx.db.insert("registrations", {
        email: "stillhere@realdomain.com",
        normalizedEmail: "stillhere@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      const erased = await ctx.db.insert("registrations", {
        email: "erased@realdomain.com",
        normalizedEmail: "erased@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.delete(erased);
      await ctx.db.insert("batchBroadcastRuns", {
        runId,
        campaignId: "overlap_campaign",
        waveId: "wave_overlap_1",
        source: "registrations",
        status: "paused",
        stopRequested: false,
        from: "WorldMonitor <news@mail.worldmonitor.app>",
        replyTo: "support@worldmonitor.app",
        subject: "Overlap Test",
        htmlTemplate: HTML_TEMPLATE,
        textTemplate: TEXT_TEMPLATE,
        physicalAddress: PHYSICAL_ADDRESS,
        chunkSize: 100,
        pacingMs: 400,
        killGateCheckIntervalChunks: 10,
        bounceKillThreshold: 0.04,
        complaintKillThreshold: 0.0008,
        nextChunkIndex: 1,
        sourceExhausted: true,
        sentCount: 0,
        skippedInvalidCount: 0,
        skippedSuppressedCount: 0,
        skippedDeletingCount: 0,
        skippedDuplicateCount: 0,
        rejectedCount: 0,
        chunksProcessed: 0,
        createdAt: now,
        updatedAt: now,
      });
      await ctx.db.insert("batchBroadcastChunks", {
        runId,
        chunkIndex: 0,
        idempotencyKey: `wm-batch:${runId}:0`,
        status: "pending",
        recipients: [
          { normalizedEmail: "stillhere@realdomain.com", targetType: "registration", targetId: kept },
          { normalizedEmail: "erased@realdomain.com", targetType: "registration", targetId: erased },
        ],
        sentCount: 0,
        rejectedCount: 0,
        createdAt: now,
      });
    });

    // Overlapping live run on same campaign must be rejected while runId is paused.
    await expect(
      t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
        campaignId: "overlap_campaign",
        waveId: "wave_overlap_2",
        source: "registrations",
        subject: "Overlap Test",
        htmlTemplate: HTML_TEMPLATE,
        textTemplate: TEXT_TEMPLATE,
        physicalAddress: PHYSICAL_ADDRESS,
        dryRun: false,
      }),
    ).rejects.toThrow(/already has active run/);

    const resumed = await t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
      runId,
      dryRun: false,
    });
    expect(resumed.dryRun).toBe(false);
    expect(calls).toHaveLength(1);
    expect(calls[0]!.messages.map((m) => m.to)).toEqual(["stillhere@realdomain.com"]);

    // Completed chunk must clear its recipients list (no residual PII).
    const chunks = await t.run(async (ctx) =>
      ctx.db
        .query("batchBroadcastChunks")
        .withIndex("by_runId_chunkIndex", (q) => q.eq("runId", runId))
        .collect(),
    );
    expect(chunks[0]!.recipients).toEqual([]);
  });

  it("does not falsely kill a healthy wave when a single early bounce arrives before email.delivered webhooks", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    await t.run(async (ctx) => {
      const now = Date.now();
      for (let i = 0; i < 60; i++) {
        await ctx.db.insert("registrations", {
          email: `healthy${i}@realdomain.com`,
          normalizedEmail: `healthy${i}@realdomain.com`,
          source: "waitlist",
          registeredAt: now,
        });
      }
      // 1 early bounce with 0 delivered out of 30 already sent => 1/30 = 3.33% < 4%.
      await ctx.db.insert("broadcastEvents", {
        broadcastId: "batch_wave:wave_early_bounce_ok",
        eventType: "email.bounced",
        occurredAt: now,
        webhookEventId: "evt_early_b1",
      });
    });

    const res = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "early_bounce_campaign",
      waveId: "wave_early_bounce_ok",
      source: "registrations",
      subject: "Early Bounce Test",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 30,
      killGateCheckIntervalChunks: 1,
      dryRun: false,
    });

    expect(res.dryRun).toBe(false);
    if (!res.dryRun) {
      expect(res.status).toBe("completed");
    }
    expect(calls).toHaveLength(2);
  });

  it("preserves dispatchedAt and idempotencyKey when a 429 retry withdraws with zero settled recipients", async () => {
    const t = convexTest(schema, modules);
    const runId = "batch-preserve-dispatched-key";
    const leaseId = "lease-preserve-1";
    const seenKeys: string[] = [];
    let attempt = 0;

    restoreTransport = setBatchTransportForTests(() => ({
      name: "withdraw-after-dispatch-mock",
      maxBatchSize: 100,
      async sendBatch(messages, options) {
        attempt++;
        seenKeys.push(options.idempotencyKey);
        if (attempt === 1) {
          await t.mutation(internal.broadcast.batchRunner.stopBatchBroadcastRun, {
            runId,
            reason: "stop_during_429",
          });
          return { status: "withdrawn" };
        }
        return { status: "sent", ids: messages.map((_, i) => `msg_${i}`) };
      },
    }));

    await t.run(async (ctx) => {
      const now = Date.now();
      await ctx.db.insert("registrations", {
        email: "keep-key@realdomain.com",
        normalizedEmail: "keep-key@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
    });

    await t.mutation(internal.broadcast.batchRunner._createBatchRun, {
      runId,
      leaseId,
      campaignId: "preserve_key_campaign",
      waveId: "wave_preserve_key",
      source: "registrations",
      from: "WorldMonitor <news@mail.worldmonitor.app>",
      replyTo: "support@worldmonitor.app",
      subject: "Preserve Key Test",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 10,
      pacingMs: 400,
      killGateCheckIntervalChunks: 10,
      bounceKillThreshold: 0.04,
      complaintKillThreshold: 0.0008,
    });

    const first = await t.action(internal.broadcast.batchRunner.processBatchWaveChunks, {
      runId,
      leaseId,
    });
    expect(first.status).toBe("stopped");

    const chunkAfterStop = await t.run(async (ctx) =>
      ctx.db
        .query("batchBroadcastChunks")
        .withIndex("by_runId_chunkIndex", (q) => q.eq("runId", runId))
        .first(),
    );
    expect(chunkAfterStop?.status).toBe("pending");
    expect(chunkAfterStop?.dispatchedAt).toBeDefined();
    expect(chunkAfterStop?.idempotencyKey).toBe(`wm-batch:${runId}:0`);

    const resumed = await t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
      runId,
      dryRun: false,
    });
    expect(resumed.dryRun).toBe(false);
    if (!resumed.dryRun) {
      expect(resumed.status).toBe("completed");
    }
    // Replay must reuse the exact same Idempotency-Key instead of minting :r1.
    expect(seenKeys).toEqual([`wm-batch:${runId}:0`, `wm-batch:${runId}:0`]);
  });

  it("halts on rejection circuit breaker without hard-bounce-suppressing valid recipients when an entire chunk fails 422", async () => {
    const t = convexTest(schema, modules);
    restoreTransport = setBatchTransportForTests(() => ({
      name: "all-reject-422-mock",
      maxBatchSize: 100,
      async sendBatch() {
        throw new ResendSendError(422, "Invalid `to` field");
      },
    }));

    await t.run(async (ctx) => {
      const now = Date.now();
      for (const email of ["good1@realdomain.com", "good2@realdomain.com", "good3@realdomain.com"]) {
        await ctx.db.insert("registrations", {
          email,
          normalizedEmail: email,
          source: "waitlist",
          registeredAt: now,
        });
      }
    });

    const res = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "breaker_campaign",
      waveId: "wave_breaker",
      source: "registrations",
      subject: "Breaker Test",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 3,
      dryRun: false,
    });

    expect(res.dryRun).toBe(false);
    if (res.dryRun) throw new Error("expected live run");
    expect(res.status).toBe("failed");

    const status = await t.query(internal.broadcast.batchRunner.getBatchBroadcastStatus, {
      runId: res.runId,
    });
    expect(status?.needsReconciliation).toBe(true);
    expect(status?.lastError).toContain("rejection_circuit_breaker");
    expect(status?.failedChunk?.recipientCount).toBe(3);

    const suppressions = await t.run(async (ctx) => ctx.db.query("emailSuppressions").collect());
    expect(suppressions).toHaveLength(0);
  });

  it("advances across multiple fully-skipped source pages using single-paginate continue steps", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    await t.run(async (ctx) => {
      const now = Date.now();
      for (let i = 0; i < 6; i++) {
        const email = `suppressed${i}@realdomain.com`;
        await ctx.db.insert("registrations", {
          email,
          normalizedEmail: email,
          source: "waitlist",
          registeredAt: now,
        });
        await ctx.db.insert("emailSuppressions", {
          normalizedEmail: email,
          reason: "unsubscribe",
          suppressedAt: now,
          source: "test",
        });
      }
      await ctx.db.insert("registrations", {
        email: "survivor@realdomain.com",
        normalizedEmail: "survivor@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
    });

    const res = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "multi_skip_campaign",
      waveId: "wave_multi_skip",
      source: "registrations",
      subject: "Multi Skip",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 2,
      dryRun: false,
    });

    expect(res.dryRun).toBe(false);
    if (res.dryRun) throw new Error("expected live run");
    expect(res.status).toBe("completed");
    expect(calls).toHaveLength(1);
    expect(calls[0]!.messages.map((m) => m.to)).toEqual(["survivor@realdomain.com"]);
  });

  it("supports source='users' end-to-end with v1 unsubscribe token, userId stamps, and accountDeletions skip", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    await t.run(async (ctx) => {
      const now = Date.now();
      await ctx.db.insert("users", {
        userId: "user_active_1",
        email: "active-user@realdomain.com",
        normalizedEmail: "active-user@realdomain.com",
        firstSeenAt: now,
        lastSeenAt: now,
      });
      await ctx.db.insert("users", {
        userId: "user_deleting_2",
        email: "deleting-user@realdomain.com",
        normalizedEmail: "deleting-user@realdomain.com",
        firstSeenAt: now,
        lastSeenAt: now,
      });
      await ctx.db.insert("accountDeletions", {
        userId: "user_deleting_2",
        userIdHash: "hash_user_deleting_2",
        verifiedEmail: "deleting-user@realdomain.com",
        source: "self",
        status: "pending",
        step: "follows",
        startedAt: now,
        updatedAt: now,
      });
    });

    const res = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "users_campaign",
      waveId: "wave_users_1",
      source: "users",
      subject: "Users Update",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      dryRun: false,
    });

    expect(res.dryRun).toBe(false);
    if (res.dryRun) throw new Error("expected live run");
    expect(res.status).toBe("completed");
    expect(calls).toHaveLength(1);
    expect(calls[0]!.messages.map((m) => m.to)).toEqual(["active-user@realdomain.com"]);

    const listUnsub = calls[0]!.messages[0]!.headers?.["List-Unsubscribe"] ?? "";
    const match = listUnsub.match(/t=([^>]+)>/);
    expect(match).not.toBeNull();
    const verified = await verifyUnsubscribeToken(match![1]!);
    expect(verified).toEqual({ userId: "user_active_1", list: "marketing" });

    const stamps = await t.run(async (ctx) => ctx.db.query("batchBroadcastStamps").collect());
    expect(stamps).toHaveLength(1);
    expect(stamps[0]?.userId).toBe("user_active_1");
    expect(stamps[0]?.normalizedEmail).toBe("active-user@realdomain.com");
  });

  it("skips registration whose account deletion is in progress even after its users row was deleted", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    await t.run(async (ctx) => {
      const now = Date.now();
      await ctx.db.insert("registrations", {
        email: "mid-erasure@realdomain.com",
        normalizedEmail: "mid-erasure@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("registrations", {
        email: "kept@realdomain.com",
        normalizedEmail: "kept@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      // users row is already deleted, but accountDeletions still holds verifiedEmail while erasing.
      await ctx.db.insert("accountDeletions", {
        userId: "user_mid_erasure",
        userIdHash: "hash_mid_erasure",
        verifiedEmail: "mid-erasure@realdomain.com",
        source: "self",
        status: "pending",
        step: "follows",
        startedAt: now,
        updatedAt: now,
      });
    });

    const res = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "mid_erasure_campaign",
      waveId: "wave_mid_erasure",
      source: "registrations",
      subject: "Mid Erasure Test",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      dryRun: false,
    });

    expect(res.dryRun).toBe(false);
    expect(calls).toHaveLength(1);
    expect(calls[0]!.messages.map((m) => m.to)).toEqual(["kept@realdomain.com"]);
  });

  it("blocks starting a new wave on the same campaign when a failed peer run still has a dispatched pending chunk", async () => {
    const t = convexTest(schema, modules);
    restoreTransport = setBatchTransportForTests(() => ({
      name: "fail-500-after-dispatch",
      maxBatchSize: 100,
      async sendBatch() {
        throw new ResendSendError(500, "internal_error");
      },
    }));

    await t.run(async (ctx) => {
      const now = Date.now();
      await ctx.db.insert("registrations", {
        email: "peer@realdomain.com",
        normalizedEmail: "peer@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
    });

    await expect(
      t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
        campaignId: "peer_block_campaign",
        waveId: "wave_peer_1",
        source: "registrations",
        subject: "Peer Block",
        htmlTemplate: HTML_TEMPLATE,
        textTemplate: TEXT_TEMPLATE,
        physicalAddress: PHYSICAL_ADDRESS,
        dryRun: false,
      }),
    ).rejects.toThrow(/Resend 500/);

    await expect(
      t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
        campaignId: "peer_block_campaign",
        waveId: "wave_peer_2",
        source: "registrations",
        subject: "Peer Block",
        htmlTemplate: HTML_TEMPLATE,
        textTemplate: TEXT_TEMPLATE,
        physicalAddress: PHYSICAL_ADDRESS,
        dryRun: false,
      }),
    ).rejects.toThrow(/unreconciled.*run/);
  });

  it("re-filters and continues the wave when a single recipient opts out mid-bisect instead of halting as stopped", async () => {
    const t = convexTest(schema, modules);
    const delivered: string[] = [];
    let callNum = 0;

    restoreTransport = setBatchTransportForTests(() => ({
      name: "optout-mid-bisect-mock",
      maxBatchSize: 100,
      async sendBatch(messages) {
        callNum++;
        if (callNum === 1 && messages.length === 4) {
          throw new ResendSendError(422, "Invalid recipient email address");
        }
        if (callNum === 2) {
          // First half succeeds; meanwhile recipient in second half unsubscribes.
          for (const m of messages) delivered.push(m.to);
          await t.run(async (ctx) => {
            await ctx.db.insert("emailSuppressions", {
              normalizedEmail: "r2@realdomain.com",
              reason: "unsubscribe",
              suppressedAt: Date.now(),
              source: "one-click-unsubscribe:marketing:registration",
            });
          });
          return { status: "sent", ids: messages.map((_, i) => `m_${i}`) };
        }
        for (const m of messages) delivered.push(m.to);
        return { status: "sent", ids: messages.map((_, i) => `m_after_${i}`) };
      },
    }));

    await t.run(async (ctx) => {
      const now = Date.now();
      for (const email of [
        "r0@realdomain.com",
        "r1@realdomain.com",
        "r2@realdomain.com",
        "r3@realdomain.com",
      ]) {
        await ctx.db.insert("registrations", {
          email,
          normalizedEmail: email,
          source: "waitlist",
          registeredAt: now,
        });
      }
    });

    const res = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "mid_optout_campaign",
      waveId: "wave_mid_optout",
      source: "registrations",
      subject: "Mid Optout Test",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 4,
      dryRun: false,
    });

    expect(res.dryRun).toBe(false);
    if (res.dryRun) throw new Error("expected live run");
    expect(res.status).toBe("completed");
    expect(delivered.sort()).toEqual([
      "r0@realdomain.com",
      "r1@realdomain.com",
      "r3@realdomain.com",
    ]);
  });

  it("bounds kill-gate denominator by sentCount even when a few delivered webhooks have arrived, and trips on complaint rate", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    await t.run(async (ctx) => {
      const now = Date.now();
      for (let i = 0; i < 60; i++) {
        await ctx.db.insert("registrations", {
          email: `denom${i}@realdomain.com`,
          normalizedEmail: `denom${i}@realdomain.com`,
          source: "waitlist",
          registeredAt: now,
        });
      }
      // 10 delivered and 1 bounced after 30 sent: naive 1/10 = 10% would falsely kill,
      // but bounded 1/max(10, 30, 1) = 3.33% < 4% must allow completion.
      for (let i = 0; i < 10; i++) {
        await ctx.db.insert("broadcastEvents", {
          broadcastId: "batch_wave:wave_denom_ok",
          eventType: "email.delivered",
          occurredAt: now,
          webhookEventId: `del_denom_${i}`,
        });
      }
      await ctx.db.insert("broadcastEvents", {
        broadcastId: "batch_wave:wave_denom_ok",
        eventType: "email.bounced",
        occurredAt: now,
        webhookEventId: "bnc_denom_0",
      });
    });

    const healthy = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "denom_campaign",
      waveId: "wave_denom_ok",
      source: "registrations",
      subject: "Denom OK",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 30,
      killGateCheckIntervalChunks: 1,
      dryRun: false,
    });
    expect(healthy.dryRun).toBe(false);
    if (!healthy.dryRun) {
      expect(healthy.status).toBe("completed");
    }
    expect(calls).toHaveLength(2);

    // Complaint kill gate test: 1 complaint on 500 delivered = 0.2% > 0.08% threshold
    // must kill after chunk 0 and leave zero orphaned pending chunks.
    await t.run(async (ctx) => {
      const now = Date.now();
      for (let i = 0; i < 100; i++) {
        await ctx.db.insert("broadcastEvents", {
          broadcastId: "batch_wave:wave_complaint_kill",
          eventType: "email.delivered",
          occurredAt: now,
          webhookEventId: `del_cmp_${i}`,
        });
      }
      await ctx.db.insert("broadcastEvents", {
        broadcastId: "batch_wave:wave_complaint_kill",
        eventType: "email.complained",
        occurredAt: now,
        webhookEventId: "cmp_1",
      });
    });

    const killed = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "complaint_kill_campaign",
      waveId: "wave_complaint_kill",
      source: "registrations",
      subject: "Complaint Kill",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 20,
      killGateCheckIntervalChunks: 1,
      dryRun: false,
    });
    expect(killed.dryRun).toBe(false);
    if (killed.dryRun) throw new Error("expected live run");
    expect(killed.status).toBe("killed");

    const status = await t.query(internal.broadcast.batchRunner.getBatchBroadcastStatus, {
      runId: killed.runId,
    });
    expect(status?.killGateReason).toContain("complaint_rate_1.000%");
    expect(status?.pendingChunkIndex).toBeNull();
  });

  it("prevents stale workers with superseded leaseId from mutating run via _markRunFailed or _markRunKilled", async () => {
    const t = convexTest(schema, modules);
    const runId = "batch-lease-guard";
    await t.mutation(internal.broadcast.batchRunner._createBatchRun, {
      runId,
      leaseId: "lease-current",
      campaignId: "lease_guard_campaign",
      waveId: "wave_lease_guard",
      source: "registrations",
      from: "WorldMonitor <news@mail.worldmonitor.app>",
      replyTo: "support@worldmonitor.app",
      subject: "Lease Guard",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 10,
      pacingMs: 400,
      killGateCheckIntervalChunks: 10,
      bounceKillThreshold: 0.04,
      complaintKillThreshold: 0.0008,
    });

    const failRes = await t.mutation(internal.broadcast.batchRunner._markRunFailed, {
      runId,
      leaseId: "lease-stale",
      error: "stale worker timeout",
    });
    const killRes = await t.mutation(internal.broadcast.batchRunner._markRunKilled, {
      runId,
      leaseId: "lease-stale",
      reason: "stale kill",
    });
    expect(failRes.ok).toBe(false);
    expect(killRes.ok).toBe(false);

    const status = await t.query(internal.broadcast.batchRunner.getBatchBroadcastStatus, {
      runId,
    });
    expect(status?.status).toBe("queued");
  });

  it("persists failedIdempotencyKey on partial bisect failure and supports per-recipient reconciliation on resume", async () => {
    const t = convexTest(schema, modules);
    const sentAfterResume: string[] = [];
    let phase = 0;

    restoreTransport = setBatchTransportForTests(() => ({
      name: "partial-bisect-reconcile-mock",
      maxBatchSize: 100,
      async sendBatch(messages) {
        phase++;
        if (phase === 1) {
          throw new ResendSendError(422, "Invalid `to` field");
        }
        if (phase === 2) {
          // Left half (p0, p1) succeeds.
          return { status: "sent", ids: messages.map((_, i) => `left_${i}`) };
        }
        if (phase === 3) {
          // Right half (p2, p3) fails ambiguously with 500.
          throw new ResendSendError(500, "upstream_500");
        }
        for (const m of messages) sentAfterResume.push(m.to);
        return { status: "sent", ids: messages.map((_, i) => `resumed_${i}`) };
      },
    }));

    await t.run(async (ctx) => {
      const now = Date.now();
      for (const email of [
        "p0@realdomain.com",
        "p1@realdomain.com",
        "p2@realdomain.com",
        "p3@realdomain.com",
      ]) {
        await ctx.db.insert("registrations", {
          email,
          normalizedEmail: email,
          source: "waitlist",
          registeredAt: now,
        });
      }
    });

    const runId = "batch-partial-reconcile";
    const leaseId = "lease-partial-reconcile";
    await t.mutation(internal.broadcast.batchRunner._createBatchRun, {
      runId,
      leaseId,
      campaignId: "partial_reconcile_campaign",
      waveId: "wave_partial_reconcile",
      source: "registrations",
      from: "WorldMonitor <news@mail.worldmonitor.app>",
      replyTo: "support@worldmonitor.app",
      subject: "Partial Reconcile",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 4,
      pacingMs: 400,
      killGateCheckIntervalChunks: 10,
      bounceKillThreshold: 0.04,
      complaintKillThreshold: 0.0008,
    });

    await expect(
      t.action(internal.broadcast.batchRunner.processBatchWaveChunks, { runId, leaseId }),
    ).rejects.toThrow(/Resend 500/);

    const status = await t.query(internal.broadcast.batchRunner.getBatchBroadcastStatus, {
      runId,
    });
    expect(status?.status).toBe("failed");
    expect(status?.needsReconciliation).toBe(true);
    expect(status?.failedChunk).toEqual({
      chunkIndex: 0,
      idempotencyKey: `wm-batch:${runId}:0`,
      failedIdempotencyKey: `wm-batch:${runId}:0:2-3`,
      recipientCount: 2,
    });

    // Resume without resolution must be rejected.
    const blocked = await t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
      runId,
      dryRun: false,
    });
    expect(blocked.dryRun).toBe(false);
    if (!blocked.dryRun) {
      expect(blocked.resumed).toBe(false);
      if (!blocked.resumed) {
        expect(blocked.reason).toContain("needs_reconciliation");
      }
    }

    // Incomplete split must throw.
    await expect(
      t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
        runId,
        dryRun: false,
        reconciledChunkResolution: {
          sentEmails: ["p2@realdomain.com"],
          notSentEmails: [],
        },
      }),
    ).rejects.toThrow(/must account for all 2 recipients/);

    // Valid per-recipient split stamps p2 and requeues only p3.
    const resumed = await t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
      runId,
      dryRun: false,
      reconciledChunkResolution: {
        sentEmails: ["p2@realdomain.com"],
        notSentEmails: ["p3@realdomain.com"],
      },
    });
    expect(resumed.dryRun).toBe(false);
    if (!resumed.dryRun) {
      expect(resumed.resumed).toBe(true);
      expect(resumed.status).toBe("completed");
    }
    expect(sentAfterResume).toEqual(["p3@realdomain.com"]);

    const stamps = await t.run(async (ctx) => ctx.db.query("batchBroadcastStamps").collect());
    expect(stamps.map((s) => s.normalizedEmail).sort()).toEqual([
      "p0@realdomain.com",
      "p1@realdomain.com",
      "p2@realdomain.com",
      "p3@realdomain.com",
    ]);
  });

  it("enforces global single-active-wave lock across different campaigns", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(internal.broadcast.batchRunner._createBatchRun, {
      runId: "batch-global-1",
      leaseId: "lease-global-1",
      campaignId: "campaign_alpha",
      waveId: "wave_alpha_1",
      source: "registrations",
      from: "WorldMonitor <news@mail.worldmonitor.app>",
      replyTo: "support@worldmonitor.app",
      subject: "Alpha",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 10,
      pacingMs: 400,
      killGateCheckIntervalChunks: 10,
      bounceKillThreshold: 0.04,
      complaintKillThreshold: 0.0008,
    });

    await expect(
      t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
        campaignId: "campaign_beta",
        waveId: "wave_beta_1",
        source: "registrations",
        subject: "Beta",
        htmlTemplate: HTML_TEMPLATE,
        textTemplate: TEXT_TEMPLATE,
        physicalAddress: PHYSICAL_ADDRESS,
        dryRun: false,
      }),
    ).rejects.toThrow(/another broadcast wave is already active/);
  });

  it("halts into needsReconciliation when unsubscribe secret rotates between dispatch and replay", async () => {
    const t = convexTest(schema, modules);
    const runId = "batch-payload-hash-rotation";
    const leaseId = "lease-payload-hash-1";
    let calls = 0;

    restoreTransport = setBatchTransportForTests(() => ({
      name: "fail-once-then-succeed",
      maxBatchSize: 100,
      async sendBatch() {
        calls++;
        throw new ResendSendError(500, "transient_500");
      },
    }));

    await t.run(async (ctx) => {
      await ctx.db.insert("registrations", {
        email: "rotate@realdomain.com",
        normalizedEmail: "rotate@realdomain.com",
        source: "waitlist",
        registeredAt: Date.now(),
      });
    });

    await t.mutation(internal.broadcast.batchRunner._createBatchRun, {
      runId,
      leaseId,
      campaignId: "rotate_campaign",
      waveId: "wave_rotate",
      source: "registrations",
      from: "WorldMonitor <news@mail.worldmonitor.app>",
      replyTo: "support@worldmonitor.app",
      subject: "Rotate Test",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 10,
      pacingMs: 400,
      killGateCheckIntervalChunks: 10,
      bounceKillThreshold: 0.04,
      complaintKillThreshold: 0.0008,
    });

    await expect(
      t.action(internal.broadcast.batchRunner.processBatchWaveChunks, { runId, leaseId }),
    ).rejects.toThrow(/Resend 500/);
    expect(calls).toBe(1);

    // Rotate EMAIL_UNSUBSCRIBE_SECRET so regenerated unsubscribe URLs change the payload hash.
    vi.stubEnv("EMAIL_UNSUBSCRIBE_SECRET", "rotated-secret-after-dispatch-0000000000000000");

    const resumed = await t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
      runId,
      dryRun: false,
    });
    expect(resumed.dryRun).toBe(false);
    if (!resumed.dryRun) {
      expect(resumed.status).toBe("failed");
    }
    // Must halt before calling Resend a second time under the same Idempotency-Key.
    expect(calls).toBe(1);

    const status = await t.query(internal.broadcast.batchRunner.getBatchBroadcastStatus, {
      runId,
    });
    expect(status?.needsReconciliation).toBe(true);
    expect(status?.lastError).toContain("ambiguous_chunk_payload_changed");
  });

  it("caps dry-run skip counts once maxRecipients eligible recipients are reached", async () => {
    const t = convexTest(schema, modules);
    await t.run(async (ctx) => {
      const now = Date.now();
      await ctx.db.insert("registrations", {
        email: "cap1@realdomain.com",
        normalizedEmail: "cap1@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("registrations", {
        email: "cap2@realdomain.com",
        normalizedEmail: "cap2@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      // Trailing invalid rows after the 2-recipient cap must not inflate skippedInvalidCount.
      await ctx.db.insert("registrations", {
        email: "trailing1@example.com",
        normalizedEmail: "trailing1@example.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("registrations", {
        email: "trailing2@example.com",
        normalizedEmail: "trailing2@example.com",
        source: "waitlist",
        registeredAt: now,
      });
    });

    const dry = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "cap_dry_campaign",
      waveId: "wave_cap_dry",
      source: "registrations",
      subject: "Cap Dry",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      maxRecipients: 2,
    });

    expect(dry.dryRun).toBe(true);
    if (!dry.dryRun) throw new Error("expected dryRun");
    expect(dry.eligibleCount).toBe(2);
    expect(dry.skippedInvalidCount).toBe(0);
  });

  it("atomically rejects dispatch when an opt-out lands before _markChunkDispatched without setting dispatchedAt", async () => {
    const t = convexTest(schema, modules);
    const runId = "batch-atomic-dispatch-check";
    const leaseId = "lease-atomic-dispatch";

    const { chunkId } = await t.run(async (ctx) => {
      const now = Date.now();
      const reg1 = await ctx.db.insert("registrations", {
        email: "stay@realdomain.com",
        normalizedEmail: "stay@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      const reg2 = await ctx.db.insert("registrations", {
        email: "late-unsub@realdomain.com",
        normalizedEmail: "late-unsub@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("batchBroadcastRuns", {
        runId,
        campaignId: "atomic_dispatch_campaign",
        waveId: "wave_atomic_dispatch",
        source: "registrations",
        status: "sending",
        stopRequested: false,
        from: "WorldMonitor <news@mail.worldmonitor.app>",
        replyTo: "support@worldmonitor.app",
        subject: "Atomic Dispatch",
        htmlTemplate: HTML_TEMPLATE,
        textTemplate: TEXT_TEMPLATE,
        physicalAddress: PHYSICAL_ADDRESS,
        chunkSize: 10,
        pacingMs: 400,
        killGateCheckIntervalChunks: 10,
        bounceKillThreshold: 0.04,
        complaintKillThreshold: 0.0008,
        nextChunkIndex: 1,
        sourceExhausted: true,
        sentCount: 0,
        skippedInvalidCount: 0,
        skippedSuppressedCount: 0,
        skippedDeletingCount: 0,
        skippedDuplicateCount: 0,
        rejectedCount: 0,
        chunksProcessed: 0,
        activeLeaseId: leaseId,
        activeLeaseExpiresAt: now + 60_000,
        createdAt: now,
        updatedAt: now,
      });
      const chunkId = await ctx.db.insert("batchBroadcastChunks", {
        runId,
        chunkIndex: 0,
        idempotencyKey: `wm-batch:${runId}:0`,
        status: "pending",
        recipients: [
          { normalizedEmail: "stay@realdomain.com", targetType: "registration", targetId: reg1 },
          { normalizedEmail: "late-unsub@realdomain.com", targetType: "registration", targetId: reg2 },
        ],
        sentCount: 0,
        rejectedCount: 0,
        createdAt: now,
      });
      await ctx.db.insert("emailSuppressions", {
        normalizedEmail: "late-unsub@realdomain.com",
        reason: "unsubscribe",
        suppressedAt: now + 1,
        source: "one-click-unsubscribe:marketing:registration",
      });
      return { chunkId };
    });

    const claim = await t.mutation(internal.broadcast.batchRunner._markChunkDispatched, {
      runId,
      leaseId,
      chunkDocId: chunkId,
      expectedEmails: ["stay@realdomain.com", "late-unsub@realdomain.com"],
    });
    expect(claim).toEqual({ ok: false, reason: "recipients_changed" });

    const chunkAfter = await t.run(async (ctx) => ctx.db.get(chunkId));
    expect(chunkAfter?.dispatchedAt).toBeUndefined();
  });

  it("evaluates an overdue kill-gate checkpoint before sending the next chunk after reconciling a failed chunk as already_sent", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    const runId = "batch-reconciled-killgate";
    await t.run(async (ctx) => {
      const now = Date.now();
      const reg1 = await ctx.db.insert("registrations", {
        email: "done-chunk@realdomain.com",
        normalizedEmail: "done-chunk@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("registrations", {
        email: "next-chunk@realdomain.com",
        normalizedEmail: "next-chunk@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("batchBroadcastRuns", {
        runId,
        campaignId: "reconciled_kg_campaign",
        waveId: "wave_reconciled_kg",
        source: "registrations",
        status: "failed",
        needsReconciliation: true,
        stopRequested: false,
        from: "WorldMonitor <news@mail.worldmonitor.app>",
        replyTo: "support@worldmonitor.app",
        subject: "Reconciled Kill Gate",
        htmlTemplate: HTML_TEMPLATE,
        textTemplate: TEXT_TEMPLATE,
        physicalAddress: PHYSICAL_ADDRESS,
        chunkSize: 1,
        pacingMs: 400,
        killGateCheckIntervalChunks: 1,
        bounceKillThreshold: 0.04,
        complaintKillThreshold: 0.0008,
        nextChunkIndex: 1,
        sourceExhausted: false,
        sentCount: 0,
        skippedInvalidCount: 0,
        skippedSuppressedCount: 0,
        skippedDeletingCount: 0,
        skippedDuplicateCount: 0,
        rejectedCount: 0,
        chunksProcessed: 0,
        createdAt: now,
        updatedAt: now,
      });
      await ctx.db.insert("batchBroadcastChunks", {
        runId,
        chunkIndex: 0,
        idempotencyKey: `wm-batch:${runId}:0`,
        status: "failed",
        dispatchedAt: now,
        recipients: [
          { normalizedEmail: "done-chunk@realdomain.com", targetType: "registration", targetId: reg1 },
        ],
        sentCount: 0,
        rejectedCount: 0,
        createdAt: now,
      });
      // Seed 100 delivered and 1 complaint (1.0% > 0.08% threshold) before resume.
      for (let i = 0; i < 100; i++) {
        await ctx.db.insert("broadcastEvents", {
          broadcastId: "batch_wave:wave_reconciled_kg",
          eventType: "email.delivered",
          occurredAt: now,
          webhookEventId: `del_rec_${i}`,
        });
      }
      await ctx.db.insert("broadcastEvents", {
        broadcastId: "batch_wave:wave_reconciled_kg",
        eventType: "email.complained",
        occurredAt: now,
        webhookEventId: "cmp_rec_1",
      });
    });

    const resumed = await t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
      runId,
      dryRun: false,
      reconciledChunkResolution: "already_sent",
    });

    expect(resumed.dryRun).toBe(false);
    if (!resumed.dryRun) {
      expect(resumed.resumed).toBe(true);
      expect(resumed.status).toBe("killed");
    }
    // Must kill BEFORE posting chunk 1 to Resend!
    expect(calls).toHaveLength(0);
  });

  it("preserves failedIdempotencyKey and partial send error when rejection circuit breaker also trips", async () => {
    const t = convexTest(schema, modules);
    let call = 0;

    restoreTransport = setBatchTransportForTests(() => ({
      name: "breaker-and-partial-500-mock",
      maxBatchSize: 100,
      async sendBatch(messages) {
        call++;
        if (call === 1) {
          // Root of 10 recipients -> 422 bisect
          throw new ResendSendError(422, "Invalid `to` field");
        }
        // Reject left 5 recipients (indices 0..4) individually via 422
        if (messages.every((m) => Number(m.to.match(/\d+/)![0]) < 5)) {
          throw new ResendSendError(422, "Invalid `to` field");
        }
        // Right half (indices 5..9) fails ambiguously with 500
        throw new ResendSendError(500, "ambiguous_right_half_500");
      },
    }));

    await t.run(async (ctx) => {
      const now = Date.now();
      for (let i = 0; i < 10; i++) {
        await ctx.db.insert("registrations", {
          email: `mix${i}@realdomain.com`,
          normalizedEmail: `mix${i}@realdomain.com`,
          source: "waitlist",
          registeredAt: now,
        });
      }
    });

    const runId = "batch-breaker-plus-500";
    const leaseId = "lease-breaker-plus-500";
    await t.mutation(internal.broadcast.batchRunner._createBatchRun, {
      runId,
      leaseId,
      campaignId: "breaker_500_campaign",
      waveId: "wave_breaker_500",
      source: "registrations",
      from: "WorldMonitor <news@mail.worldmonitor.app>",
      replyTo: "support@worldmonitor.app",
      subject: "Breaker + 500",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 10,
      pacingMs: 400,
      killGateCheckIntervalChunks: 10,
      bounceKillThreshold: 0.04,
      complaintKillThreshold: 0.0008,
    });

    await expect(
      t.action(internal.broadcast.batchRunner.processBatchWaveChunks, { runId, leaseId }),
    ).rejects.toThrow(/Resend 500/);

    const status = await t.query(internal.broadcast.batchRunner.getBatchBroadcastStatus, {
      runId,
    });
    expect(status?.status).toBe("failed");
    expect(status?.needsReconciliation).toBe(true);
    expect(status?.lastError).toContain("rejection_circuit_breaker");
    expect(status?.lastError).toContain("Resend 500");
    expect(status?.failedChunk?.failedIdempotencyKey).toBe(`wm-batch:${runId}:0:5-9`);

    // Must still skip auto-suppressing the 5 rejected recipients when breaker trips.
    const suppressions = await t.run(async (ctx) => ctx.db.query("emailSuppressions").collect());
    expect(suppressions).toHaveLength(0);
  });

  it("blocks replacement waves when a kill gate trips on an already-dispatched pending chunk until reconciled", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    const runId = "batch-killed-dispatched-chunk";
    await t.run(async (ctx) => {
      const now = Date.now();
      const reg1 = await ctx.db.insert("registrations", {
        email: "dispatched-before-kill@realdomain.com",
        normalizedEmail: "dispatched-before-kill@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("registrations", {
        email: "fresh-for-replacement@realdomain.com",
        normalizedEmail: "fresh-for-replacement@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("batchBroadcastRuns", {
        runId,
        campaignId: "killed_dispatched_campaign",
        waveId: "wave_killed_dispatched_1",
        source: "registrations",
        status: "failed",
        stopRequested: false,
        from: "WorldMonitor <news@mail.worldmonitor.app>",
        replyTo: "support@worldmonitor.app",
        subject: "Killed Dispatched Test",
        htmlTemplate: HTML_TEMPLATE,
        textTemplate: TEXT_TEMPLATE,
        physicalAddress: PHYSICAL_ADDRESS,
        chunkSize: 1,
        pacingMs: 400,
        killGateCheckIntervalChunks: 1,
        bounceKillThreshold: 0.04,
        complaintKillThreshold: 0.0008,
        nextChunkIndex: 2,
        sourceExhausted: false,
        sentCount: 1,
        skippedInvalidCount: 0,
        skippedSuppressedCount: 0,
        skippedDeletingCount: 0,
        skippedDuplicateCount: 0,
        rejectedCount: 0,
        chunksProcessed: 1,
        lastKillGateCheckedChunk: 0,
        createdAt: now,
        updatedAt: now,
      });
      // Chunk 1 was already dispatched before the previous invocation failed, and
      // chunk 1's overdue kill-gate checkpoint (milestone 1) was never checked.
      await ctx.db.insert("batchBroadcastChunks", {
        runId,
        chunkIndex: 1,
        idempotencyKey: `wm-batch:${runId}:1`,
        status: "pending",
        dispatchedAt: now,
        recipients: [
          {
            normalizedEmail: "dispatched-before-kill@realdomain.com",
            targetType: "registration",
            targetId: reg1,
          },
        ],
        sentCount: 0,
        rejectedCount: 0,
        createdAt: now,
      });
      for (let i = 0; i < 100; i++) {
        await ctx.db.insert("broadcastEvents", {
          broadcastId: "batch_wave:wave_killed_dispatched_1",
          eventType: "email.delivered",
          occurredAt: now,
          webhookEventId: `del_kd_${i}`,
        });
      }
      await ctx.db.insert("broadcastEvents", {
        broadcastId: "batch_wave:wave_killed_dispatched_1",
        eventType: "email.complained",
        occurredAt: now,
        webhookEventId: "cmp_kd_1",
      });
    });

    // Resume trips the overdue kill gate BEFORE replaying chunk 1.
    const resumed = await t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
      runId,
      dryRun: false,
    });
    expect(resumed.dryRun).toBe(false);
    if (!resumed.dryRun) {
      expect(resumed.status).toBe("killed");
    }
    expect(calls).toHaveLength(0);

    const status = await t.query(internal.broadcast.batchRunner.getBatchBroadcastStatus, {
      runId,
    });
    expect(status?.status).toBe("killed");
    expect(status?.needsReconciliation).toBe(true);
    expect(status?.failedChunk?.chunkIndex).toBe(1);

    // Starting a replacement wave for the same campaign must be blocked until reconciled.
    await expect(
      t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
        campaignId: "killed_dispatched_campaign",
        waveId: "wave_killed_dispatched_2",
        source: "registrations",
        subject: "Replacement Wave",
        htmlTemplate: HTML_TEMPLATE,
        textTemplate: TEXT_TEMPLATE,
        physicalAddress: PHYSICAL_ADDRESS,
        dryRun: false,
      }),
    ).rejects.toThrow(/unreconciled killed run/);

    // Reconcile the killed run's dispatched chunk as already_sent: stamps recipient
    // and keeps the killed run permanently stopped without sending anything.
    const reconciled = await t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
      runId,
      dryRun: false,
      reconciledChunkResolution: "already_sent",
    });
    expect(reconciled.dryRun).toBe(false);
    if (!reconciled.dryRun) {
      expect(reconciled.resumed).toBe(false);
      if (!reconciled.resumed) {
        expect(reconciled.reason).toContain("killed_reconciled");
      }
    }
    expect(calls).toHaveLength(0);

    // Replacement wave can now run and skips the already-sent recipient cleanly.
    const replacement = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "killed_dispatched_campaign",
      waveId: "wave_killed_dispatched_2",
      source: "registrations",
      subject: "Replacement Wave",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      dryRun: false,
    });
    expect(replacement.dryRun).toBe(false);
    if (!replacement.dryRun) {
      expect(replacement.status).toBe("completed");
    }
    expect(calls).toHaveLength(1);
    expect(calls[0]!.messages.map((m) => m.to)).toEqual([
      "fresh-for-replacement@realdomain.com",
    ]);
  });

  it("strips deleting recipients in reconcileFailedChunk('not_sent') before moving chunk from failed to pending", async () => {
    const t = convexTest(schema, modules);
    const runId = "batch-reconcile-strips-deleting";
    const chunkId = await t.run(async (ctx) => {
      const now = Date.now();
      const regKeep = await ctx.db.insert("registrations", {
        email: "keep-rec@realdomain.com",
        normalizedEmail: "keep-rec@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      const regDel = await ctx.db.insert("registrations", {
        email: "erasing-rec@realdomain.com",
        normalizedEmail: "erasing-rec@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("accountDeletions", {
        userId: "user_erasing_rec",
        userIdHash: "hash_erasing_rec",
        verifiedEmail: "erasing-rec@realdomain.com",
        source: "self",
        status: "pending",
        step: "email_keyed",
        startedAt: now,
        updatedAt: now,
      });
      await ctx.db.insert("batchBroadcastRuns", {
        runId,
        campaignId: "rec_strip_campaign",
        waveId: "wave_rec_strip",
        source: "registrations",
        status: "failed",
        needsReconciliation: true,
        stopRequested: false,
        from: "WorldMonitor <news@mail.worldmonitor.app>",
        replyTo: "support@worldmonitor.app",
        subject: "Reconcile Strip",
        htmlTemplate: HTML_TEMPLATE,
        textTemplate: TEXT_TEMPLATE,
        physicalAddress: PHYSICAL_ADDRESS,
        chunkSize: 10,
        pacingMs: 400,
        killGateCheckIntervalChunks: 10,
        bounceKillThreshold: 0.04,
        complaintKillThreshold: 0.0008,
        nextChunkIndex: 1,
        sourceExhausted: true,
        sentCount: 0,
        skippedInvalidCount: 0,
        skippedSuppressedCount: 0,
        skippedDeletingCount: 0,
        skippedDuplicateCount: 0,
        rejectedCount: 0,
        chunksProcessed: 0,
        createdAt: now,
        updatedAt: now,
      });
      return await ctx.db.insert("batchBroadcastChunks", {
        runId,
        chunkIndex: 0,
        idempotencyKey: `wm-batch:${runId}:0`,
        status: "failed",
        dispatchedAt: now,
        recipients: [
          { normalizedEmail: "keep-rec@realdomain.com", targetType: "registration", targetId: regKeep },
          { normalizedEmail: "erasing-rec@realdomain.com", targetType: "registration", targetId: regDel },
        ],
        sentCount: 0,
        rejectedCount: 0,
        createdAt: now,
      });
    });

    const prep = await t.mutation(internal.broadcast.batchRunner._prepareResumeRun, {
      runId,
      leaseId: "lease-rec-strip",
      reconciledChunkResolution: "not_sent",
    });
    expect(prep).toEqual({ resumable: true });

    // Even if an operator immediately stops the run before loading the chunk,
    // the deleting user's email must already be stripped from the moved pending chunk.
    const chunkAfter = await t.run(async (ctx) => ctx.db.get(chunkId));
    expect(chunkAfter?.status).toBe("pending");
    expect(chunkAfter?.recipients.map((r) => r.normalizedEmail)).toEqual([
      "keep-rec@realdomain.com",
    ]);
  });

  it("detects when a user's email changed after chunk preparation and skips or requires reconciliation", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    const runId = "batch-email-changed";
    await t.run(async (ctx) => {
      const now = Date.now();
      await ctx.db.insert("users", {
        userId: "user_changed_email",
        email: "new-address@realdomain.com",
        normalizedEmail: "new-address@realdomain.com",
        firstSeenAt: now,
        lastSeenAt: now,
      });
      await ctx.db.insert("users", {
        userId: "user_unchanged_email",
        email: "same@realdomain.com",
        normalizedEmail: "same@realdomain.com",
        firstSeenAt: now,
        lastSeenAt: now,
      });
      await ctx.db.insert("batchBroadcastRuns", {
        runId,
        campaignId: "email_change_campaign",
        waveId: "wave_email_change",
        source: "users",
        status: "stopped",
        stopRequested: false,
        from: "WorldMonitor <news@mail.worldmonitor.app>",
        replyTo: "support@worldmonitor.app",
        subject: "Email Change Test",
        htmlTemplate: HTML_TEMPLATE,
        textTemplate: TEXT_TEMPLATE,
        physicalAddress: PHYSICAL_ADDRESS,
        chunkSize: 10,
        pacingMs: 400,
        killGateCheckIntervalChunks: 10,
        bounceKillThreshold: 0.04,
        complaintKillThreshold: 0.0008,
        nextChunkIndex: 1,
        sourceExhausted: true,
        sentCount: 0,
        skippedInvalidCount: 0,
        skippedSuppressedCount: 0,
        skippedDeletingCount: 0,
        skippedDuplicateCount: 0,
        rejectedCount: 0,
        chunksProcessed: 0,
        createdAt: now,
        updatedAt: now,
      });
      await ctx.db.insert("batchBroadcastChunks", {
        runId,
        chunkIndex: 0,
        idempotencyKey: `wm-batch:${runId}:0`,
        status: "pending",
        recipients: [
          {
            normalizedEmail: "old-address@realdomain.com",
            targetType: "user",
            targetId: "user_changed_email",
          },
          {
            normalizedEmail: "same@realdomain.com",
            targetType: "user",
            targetId: "user_unchanged_email",
          },
        ],
        sentCount: 0,
        rejectedCount: 0,
        createdAt: now,
      });
    });

    const resumed = await t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
      runId,
      dryRun: false,
    });
    expect(resumed.dryRun).toBe(false);
    expect(calls).toHaveLength(1);
    expect(calls[0]!.messages.map((m) => m.to)).toEqual(["same@realdomain.com"]);
  });

  it("applies dry-run maxRecipients cap after deduplicating duplicate source emails", async () => {
    const t = convexTest(schema, modules);
    await t.run(async (ctx) => {
      const now = Date.now();
      for (const email of [
        "dup-a@realdomain.com",
        "dup-a@realdomain.com",
        "unique-b@realdomain.com",
        "trailing-bad@example.com",
      ]) {
        await ctx.db.insert("registrations", {
          email,
          normalizedEmail: email,
          source: "waitlist",
          registeredAt: now,
        });
      }
    });

    const dry = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "dedup_cap_campaign",
      waveId: "wave_dedup_cap",
      source: "registrations",
      subject: "Dedup Cap",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      maxRecipients: 2,
    });

    expect(dry.dryRun).toBe(true);
    if (!dry.dryRun) throw new Error("expected dryRun");
    expect(dry.eligibleCount).toBe(2);
    expect(dry.skippedDuplicateCount).toBe(1);
    expect(dry.skippedInvalidCount).toBe(0);
  });

  it("allows explicit reconciledChunkResolution on a failed run with a dispatched pending chunk", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    const runId = "batch-explicit-pending-reconcile";
    await t.run(async (ctx) => {
      const now = Date.now();
      const reg = await ctx.db.insert("registrations", {
        email: "pending-reconcile@realdomain.com",
        normalizedEmail: "pending-reconcile@realdomain.com",
        source: "waitlist",
        registeredAt: now,
      });
      await ctx.db.insert("batchBroadcastRuns", {
        runId,
        campaignId: "explicit_pending_campaign",
        waveId: "wave_explicit_pending",
        source: "registrations",
        status: "failed",
        stopRequested: false,
        from: "WorldMonitor <news@mail.worldmonitor.app>",
        replyTo: "support@worldmonitor.app",
        subject: "Explicit Pending Reconcile",
        htmlTemplate: HTML_TEMPLATE,
        textTemplate: TEXT_TEMPLATE,
        physicalAddress: PHYSICAL_ADDRESS,
        chunkSize: 10,
        pacingMs: 400,
        killGateCheckIntervalChunks: 10,
        bounceKillThreshold: 0.04,
        complaintKillThreshold: 0.0008,
        nextChunkIndex: 1,
        sourceExhausted: true,
        sentCount: 0,
        skippedInvalidCount: 0,
        skippedSuppressedCount: 0,
        skippedDeletingCount: 0,
        skippedDuplicateCount: 0,
        rejectedCount: 0,
        chunksProcessed: 0,
        createdAt: now,
        updatedAt: now,
      });
      await ctx.db.insert("batchBroadcastChunks", {
        runId,
        chunkIndex: 0,
        idempotencyKey: `wm-batch:${runId}:0`,
        status: "pending",
        dispatchedAt: now,
        recipients: [
          {
            normalizedEmail: "pending-reconcile@realdomain.com",
            targetType: "registration",
            targetId: reg,
          },
        ],
        sentCount: 0,
        rejectedCount: 0,
        createdAt: now,
      });
    });

    const resumed = await t.action(internal.broadcast.batchRunner.resumeBatchBroadcast, {
      runId,
      dryRun: false,
      reconciledChunkResolution: "not_sent",
    });
    expect(resumed.dryRun).toBe(false);
    if (!resumed.dryRun) {
      expect(resumed.status).toBe("completed");
    }
    expect(calls).toHaveLength(1);
    expect(calls[0]!.options.idempotencyKey).toBe(`wm-batch:${runId}:0:r1`);
  });

  it("isolates batch wave kill-gate metrics from legacy Resend broadcast_id collisions", async () => {
    const t = convexTest(schema, modules);
    const { transport, calls } = createRecordingTransport();
    restoreTransport = setBatchTransportForTests(() => transport);

    await t.run(async (ctx) => {
      const now = Date.now();
      for (let i = 0; i < 4; i++) {
        await ctx.db.insert("registrations", {
          email: `iso${i}@realdomain.com`,
          normalizedEmail: `iso${i}@realdomain.com`,
          source: "waitlist",
          registeredAt: now,
        });
      }
      // Legacy Resend broadcast has the exact same raw ID as our batch waveId,
      // with a 100% complaint rate — must NOT trip the batch wave's kill gate.
      await ctx.db.insert("broadcastEvents", {
        broadcastId: "legacy_shared_id",
        eventType: "email.complained",
        occurredAt: now,
        webhookEventId: "evt_legacy_comp",
      });
    });

    const res = await t.action(internal.broadcast.batchRunner.startBatchBroadcast, {
      campaignId: "iso_namespace_campaign",
      waveId: "legacy_shared_id",
      source: "registrations",
      subject: "Namespace Isolation",
      htmlTemplate: HTML_TEMPLATE,
      textTemplate: TEXT_TEMPLATE,
      physicalAddress: PHYSICAL_ADDRESS,
      chunkSize: 2,
      killGateCheckIntervalChunks: 1,
      dryRun: false,
    });

    expect(res.dryRun).toBe(false);
    if (!res.dryRun) {
      expect(res.status).toBe("completed");
    }
    expect(calls).toHaveLength(2);
  });
});

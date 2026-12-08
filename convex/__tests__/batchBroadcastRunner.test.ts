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
    expect(state.suppressions[0]?.reason).toBe("bounce");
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
      // Seed 100 delivered and 5 bounced (5% > 4% threshold) under wave_kill_1
      for (let i = 0; i < 100; i++) {
        await ctx.db.insert("broadcastEvents", {
          webhookEventId: `del_${i}`,
          broadcastId: "wave_kill_1",
          eventType: "email.delivered",
          occurredAt: now,
        });
      }
      for (let i = 0; i < 5; i++) {
        await ctx.db.insert("broadcastEvents", {
          webhookEventId: `bnc_${i}`,
          broadcastId: "wave_kill_1",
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
      // Canonical waveId for "wave.1.0" is "wave_1_0", with 0 deliveries and 2 bounces.
      await ctx.db.insert("broadcastEvents", {
        broadcastId: "wave_1_0",
        eventType: "email.bounced",
        occurredAt: now,
        webhookEventId: "evt_zero_deliv_b1",
      });
      await ctx.db.insert("broadcastEvents", {
        broadcastId: "wave_1_0",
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
        broadcastId: "wave_early_bounce_ok",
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
});

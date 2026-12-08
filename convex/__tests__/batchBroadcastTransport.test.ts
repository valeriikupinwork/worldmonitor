import { afterEach, describe, expect, test, vi } from "vitest";
import {
  BROADCAST_FROM_ENV,
  BatchPacer,
  DEFAULT_BATCH_PACING_MS,
  DEFAULT_BROADCAST_FROM,
  DEFAULT_BROADCAST_REPLY_TO,
  MIN_BATCH_PACING_MS,
  RESEND_BATCH_MAX_SIZE,
  RESEND_EMAILS_BATCH_URL,
  ResendBatchTransport,
  buildChunkIdempotencyKey,
  resolveBroadcastFrom,
  sendChunkWithBisect,
  validateBroadcastEmail,
  type BroadcastBatchMessage,
  type BroadcastBatchTransport,
} from "../broadcast/batchTransport";
import {
  ResendSendError,
  setResendRetrySleepForTests,
} from "../lib/resendEmail";

function makeMessage(to: string, overrides: Partial<BroadcastBatchMessage> = {}): BroadcastBatchMessage {
  return {
    to,
    subject: "WorldMonitor Weekly Update",
    html: "<p>Hello</p><a href=\"https://synthetic.convex.site/email/unsubscribe?t=v2.abc\">Unsubscribe</a>",
    text: "Hello\nUnsubscribe: https://synthetic.convex.site/email/unsubscribe?t=v2.abc",
    tags: [
      { name: "campaign_id", value: "post-bf-2026" },
      { name: "wave_id", value: "wave-1" },
    ],
    ...overrides,
  };
}

afterEach(() => {
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
});

describe("resolveBroadcastFrom", () => {
  test("defaults to marketing subdomain news@mail.worldmonitor.app and honors env override", () => {
    vi.stubEnv(BROADCAST_FROM_ENV, "");
    expect(resolveBroadcastFrom()).toBe(DEFAULT_BROADCAST_FROM);
    expect(resolveBroadcastFrom()).toContain("news@mail.worldmonitor.app");

    vi.stubEnv(BROADCAST_FROM_ENV, "WorldMonitor News <updates@mail.worldmonitor.app>");
    expect(resolveBroadcastFrom()).toBe("WorldMonitor News <updates@mail.worldmonitor.app>");
    expect(resolveBroadcastFrom("Custom <custom@mail.worldmonitor.app>")).toBe(
      "Custom <custom@mail.worldmonitor.app>",
    );
  });
});

describe("validateBroadcastEmail", () => {
  test("accepts valid addresses and normalizes casing", () => {
    expect(validateBroadcastEmail("  Alice.Smith+wm@Company.IO  ")).toEqual({
      ok: true,
      normalizedEmail: "alice.smith+wm@company.io",
    });
  });

  test("rejects empty, malformed, and reserved test domains", () => {
    expect(validateBroadcastEmail("")).toEqual({ ok: false, reason: "empty" });
    expect(validateBroadcastEmail("   ")).toEqual({ ok: false, reason: "empty" });
    expect(validateBroadcastEmail("not-an-email")).toEqual({ ok: false, reason: "malformed" });
    expect(validateBroadcastEmail("a@b@c.com")).toEqual({ ok: false, reason: "malformed" });
    expect(validateBroadcastEmail(".leading@gmail.com")).toEqual({ ok: false, reason: "malformed" });
    expect(validateBroadcastEmail("two..dots@gmail.com")).toEqual({ ok: false, reason: "malformed" });
    expect(validateBroadcastEmail("user@nodot")).toEqual({ ok: false, reason: "malformed" });
    expect(validateBroadcastEmail("user@bad.t")).toEqual({ ok: false, reason: "malformed" });
    expect(validateBroadcastEmail("user with space@gmail.com")).toEqual({ ok: false, reason: "malformed" });
    expect(validateBroadcastEmail("user@example.com")).toEqual({ ok: false, reason: "reserved_domain" });
    expect(validateBroadcastEmail("user@sub.example.org")).toEqual({ ok: false, reason: "reserved_domain" });
    expect(validateBroadcastEmail("user@foo.test")).toEqual({ ok: false, reason: "reserved_domain" });
    expect(validateBroadcastEmail("user@bar.invalid")).toEqual({ ok: false, reason: "reserved_domain" });
    expect(validateBroadcastEmail("user@localhost")).toEqual({ ok: false, reason: "reserved_domain" });
  });
});

describe("BatchPacer", () => {
  test("enforces <= 3 req/s floor even if caller asks for faster pacing", async () => {
    let clock = 1_000;
    const sleeps: number[] = [];
    const pacer = new BatchPacer({
      pacingMs: 50,
      now: () => clock,
      sleep: async (ms) => {
        sleeps.push(ms);
        clock += ms;
      },
    });
    expect(pacer.intervalMs).toBe(MIN_BATCH_PACING_MS);

    await pacer.waitTurn();
    clock += 100;
    await pacer.waitTurn();
    expect(sleeps).toEqual([MIN_BATCH_PACING_MS - 100]);
  });

  test("defaults to 400ms (2.5 req/s)", () => {
    const pacer = new BatchPacer();
    expect(pacer.intervalMs).toBe(DEFAULT_BATCH_PACING_MS);
  });
});

describe("ResendBatchTransport", () => {
  test("posts to /emails/batch with Idempotency-Key, marketing subdomain default, reply_to, and no attachments/scheduled_at", async () => {
    vi.stubEnv(BROADCAST_FROM_ENV, "");
    const calls: Array<{ url: string; init: RequestInit }> = [];
    const transport = new ResendBatchTransport({
      apiKey: "re_test_key",
      fetchImpl: (async (url: string | URL | Request, init?: RequestInit) => {
        calls.push({ url: String(url), init: init ?? {} });
        return new Response(
          JSON.stringify({ data: [{ id: "em_1" }, { id: "em_2" }] }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }) as typeof fetch,
    });

    const outcome = await transport.sendBatch(
      [makeMessage("a@acme.io"), makeMessage("b@acme.io")],
      { idempotencyKey: buildChunkIdempotencyKey("run_1", 0) },
    );

    expect(outcome).toEqual({ status: "sent", ids: ["em_1", "em_2"] });
    expect(calls).toHaveLength(1);
    expect(calls[0]!.url).toBe(RESEND_EMAILS_BATCH_URL);
    const headers = calls[0]!.init.headers as Record<string, string>;
    expect(headers["Idempotency-Key"]).toBe("wm-batch:run_1:0");
    expect(headers.Authorization).toBe("Bearer re_test_key");
    expect(headers["User-Agent"]).toContain("worldmonitor");

    const body = JSON.parse(String(calls[0]!.init.body)) as Array<Record<string, unknown>>;
    expect(body).toHaveLength(2);
    expect(body[0]).toMatchObject({
      from: DEFAULT_BROADCAST_FROM,
      to: ["a@acme.io"],
      reply_to: DEFAULT_BROADCAST_REPLY_TO,
    });
    expect(body[0]).not.toHaveProperty("attachments");
    expect(body[0]).not.toHaveProperty("scheduled_at");
  });

  test("rejects batches larger than 100 emails", async () => {
    const transport = new ResendBatchTransport({ apiKey: "re_test_key" });
    const tooMany = Array.from({ length: RESEND_BATCH_MAX_SIZE + 1 }, (_, i) =>
      makeMessage(`u${i}@acme.io`),
    );
    await expect(
      transport.sendBatch(tooMany, { idempotencyKey: "wm-batch:run_1:0" }),
    ).rejects.toThrow(/exceeds max 100/);
  });

  test("retries transient HTTP 429 via fetchResendWithRateLimitRetry", async () => {
    const restore = setResendRetrySleepForTests(async () => undefined);
    try {
      let attempt = 0;
      const transport = new ResendBatchTransport({
        apiKey: "re_test_key",
        fetchImpl: (async () => {
          attempt++;
          if (attempt === 1) {
            return new Response("rate limited", {
              status: 429,
              headers: { "retry-after": "1" },
            });
          }
          return new Response(JSON.stringify({ data: [{ id: "em_ok" }] }), { status: 200 });
        }) as typeof fetch,
      });

      const outcome = await transport.sendBatch([makeMessage("ok@acme.io")], {
        idempotencyKey: "wm-batch:run_429:0",
      });
      expect(attempt).toBe(2);
      expect(outcome).toEqual({ status: "sent", ids: ["em_ok"] });
    } finally {
      restore();
    }
  });
});

describe("sendChunkWithBisect", () => {
  test("bisects a 422 batch with fresh derived idempotency keys without dropping valid recipients or causing a 409", async () => {
    const badEmails = new Set(["bad-3@acme.io", "bad-7@acme.io"]);
    const seenKeys = new Map<string, string>();
    const delivered: string[] = [];

    const transport: BroadcastBatchTransport = {
      name: "mock-resend",
      maxBatchSize: 100,
      async sendBatch(messages, { idempotencyKey }) {
        const fingerprint = messages.map((m) => m.to).join(",");
        const previous = seenKeys.get(idempotencyKey);
        if (previous !== undefined && previous !== fingerprint) {
          throw new ResendSendError(409, "idempotency_key_conflict");
        }
        seenKeys.set(idempotencyKey, fingerprint);

        const hasBad = messages.some((m) => badEmails.has(m.to));
        if (hasBad) {
          throw new ResendSendError(422, "validation_error: invalid recipient");
        }
        for (const m of messages) delivered.push(m.to);
        return {
          status: "sent",
          ids: messages.map((m) => `id_${m.to}`),
        };
      },
    };

    const messages = Array.from({ length: 10 }, (_, i) =>
      makeMessage(i === 3 || i === 7 ? `bad-${i}@acme.io` : `good-${i}@acme.io`),
    );

    const result = await sendChunkWithBisect({
      transport,
      messages,
      baseIdempotencyKey: buildChunkIdempotencyKey("run_bisect", 2),
    });

    expect(result.withdrawn).toBe(false);
    expect(result.rejected.map((r) => r.email)).toEqual(["bad-3@acme.io", "bad-7@acme.io"]);
    expect(result.sent.map((s) => s.email)).toEqual([
      "good-0@acme.io",
      "good-1@acme.io",
      "good-2@acme.io",
      "good-4@acme.io",
      "good-5@acme.io",
      "good-6@acme.io",
      "good-8@acme.io",
      "good-9@acme.io",
    ]);
    expect(delivered).toEqual(result.sent.map((s) => s.email));
    expect(seenKeys.has("wm-batch:run_bisect:2")).toBe(true);
    expect(seenKeys.size).toBe(result.attempts);
  });

  test("propagates non-400/422 errors without bisecting", async () => {
    let calls = 0;
    const transport: BroadcastBatchTransport = {
      name: "mock-500",
      maxBatchSize: 100,
      async sendBatch() {
        calls++;
        throw new ResendSendError(500, "internal_error");
      },
    };

    await expect(
      sendChunkWithBisect({
        transport,
        messages: [makeMessage("a@acme.io"), makeMessage("b@acme.io")],
        baseIdempotencyKey: "wm-batch:run_500:0",
      }),
    ).rejects.toThrow(/Resend 500/);
    expect(calls).toBe(1);
  });

  test("propagates shared campaign 422 errors (e.g. unverified from domain) without bisecting or suppressing", async () => {
    let calls = 0;
    const transport: BroadcastBatchTransport = {
      name: "shared-422-mock",
      maxBatchSize: 100,
      async sendBatch() {
        calls++;
        throw new ResendSendError(
          422,
          '{"name":"validation_error","message":"The from domain is not verified"}',
        );
      },
    };

    await expect(
      sendChunkWithBisect({
        transport,
        messages: [makeMessage("a@acme.io"), makeMessage("b@acme.io")],
        baseIdempotencyKey: "wm-batch:run_shared_422:0",
      }),
    ).rejects.toThrow(/Resend 422/);
    expect(calls).toBe(1);
  });
});

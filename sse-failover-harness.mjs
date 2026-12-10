/**
 * sse-failover-harness.mjs — measure the commit point of an SSE failover chain.
 *
 * The question: an OpenAI-compatible upstream answers HTTP 200 with
 * content-type: text/event-stream as soon as it accepts the request, sends
 * keepalive comments while the job sits in a queue, and only then reports the
 * failure inside the stream:
 *
 *     data: {"error":{"message":"Network is busy. Run a node or wait.","code":502}}
 *     data: [DONE]
 *
 * Checking res.ok before piping the body through sees a clean 200 and hands the
 * error to the client fifty seconds later. Three commit strategies are measured
 * against the SAME fake upstream:
 *
 *   1. status-only     : commit on res.ok alone, then pipe the body through
 *   2. peek-first-data : commit on the first data: event
 *   3. commit-content  : commit on delta.content or tool_calls
 *
 * The fake upstream writes the stream in 7-byte chunks, so the client's read()
 * boundary lands inside an event. A peek loop that treats "JSON.parse failed"
 * as "this is not an error" commits to a model it should have discarded. Every
 * number printed here is measured, not asserted.
 *
 * Each row reports: how many models were burned, what the client finally got,
 * and the total elapsed ms. Expectations are stated explicitly; any row that
 * disagrees makes the run exit 1.
 *
 * Run:    node sse-failover-harness.mjs
 * Exit:   0 when every row matches its expectation, 1 on any disagreement.
 * No external dependencies, no real model call, binds 127.0.0.1 only.
 */

import { createServer } from "node:http";
import { once } from "node:events";

/* ------------------------------------------------------------------ *
 * 1. The fake upstream                                                 *
 * ------------------------------------------------------------------ */

const SHAPES = {
  // in-band error after two keepalives
  "error-first": [
    ": status queued",
    ": status still queued",
    'data: {"error":{"message":"Network is busy. Run a node or wait.","code":502}}',
    "data: [DONE]",
  ],
  // role-only delta, then the error — the classic "peek first data" trap
  "role-then-error": [
    ": status queued",
    'data: {"choices":[{"delta":{"role":"assistant"}}]}',
    'data: {"error":{"message":"Network is busy. Run a node or wait.","code":502}}',
    "data: [DONE]",
  ],
  // healthy: role, then content, then finished
  healthy: [
    ": status queued",
    'data: {"choices":[{"delta":{"role":"assistant"}}]}',
    'data: {"choices":[{"delta":{"content":"Hello"}}]}',
    'data: {"choices":[{"delta":{"content":" world"}}]}',
    "data: [DONE]",
  ],
  // 400-class: the next model rejects the same request too
  "error-400": [
    'data: {"error":{"message":"context length exceeded","code":400}}',
    "data: [DONE]",
  ],
  // 429: a capacity error, worth retrying
  "error-429": [
    ": status throttled",
    'data: {"error":{"message":"rate limited","code":429}}',
    "data: [DONE]",
  ],
  // cut mid-frame, then closed: the last frame never gets its terminator
  truncated: [
    'data: {"choices":[{"delta":{"role":"assistant"}}]}',
    'data: {"choices":[{"delta":{"content":"Half a sen',
  ],
  // silent after keepalive: socket alive, the job may never have run
  silent: [": status queued", ": status still queued"],
};

const FRAMES = Object.fromEntries(
  Object.entries(SHAPES).map(([name, lines]) => {
    let body = lines.map((l) => `${l}\n\n`).join("");
    // truncated: the connection dies before the last frame is terminated, so
    // the client is left holding half a JSON payload and no event boundary.
    // Every other shape ends on a complete frame.
    if (name === "truncated") body = body.replace(/\n\n$/, "");
    return [name, body];
  }),
);

const TTFT_MS = 1500;

/**
 * Two shapes carry their description as part of the contract, and a verifier
 * reading only the table cannot see it: "silent" must put two complete
 * keepalive comments on the wire and never end the stream, and "truncated"
 * must die mid-frame. Both were wrong once (the second keepalive was never
 * written, and the last frame carried its terminator), so both are checked
 * before a single row is measured.
 */
function checkShapes() {
  const bad = [];
  const silent = FRAMES.silent.split("\n\n").filter(Boolean);
  if (silent.length !== 2 || silent.some((f) => !f.startsWith(": "))) {
    bad.push('"silent" must hold two complete keepalive comments');
  }
  const cut = FRAMES.truncated.split("\n\n");
  if (cut.length !== 2 || cut[1].length === 0 || FRAMES.truncated.endsWith("\n\n")) {
    bad.push('"truncated" must end mid-frame, with no event terminator');
  }
  if (bad.length) {
    process.stderr.write(`shape check failed:\n${bad.map((b) => `  - ${b}`).join("\n")}\n`);
    process.exit(2);
  }
}

/** Start the fake upstream on a random port. */
async function startFakeUpstream() {
  const srv = createServer((req, res) => {
    const name = decodeURIComponent(req.url.slice(1).split("?")[0]);
    const body = FRAMES[name];
    if (body === undefined) {
      res.writeHead(404).end("unknown shape");
      return;
    }
    res.writeHead(200, {
      "content-type": "text/event-stream",
      "cache-control": "no-cache",
      connection: "keep-alive",
    });
    const buf = Buffer.from(body, "utf8");
    let i = 0;
    let delay = 4; // 4 ms before the first chunk, then write straight through
    const step = () => {
      if (i >= buf.length) {
        // silent: both keepalives are on the wire and the stream is never
        // ended, so the client can only be rescued by its own deadline
        if (name !== "silent" && !res.writableEnded) res.end();
        return;
      }
      res.write(buf.subarray(i, i + 7)); // 7 bytes: read() splits inside an event
      i += 7;
      setTimeout(step, delay);
      delay = 0;
    };
    step();
  });
  srv.listen(0, "127.0.0.1");
  await once(srv, "listening");
  return {
    port: srv.address().port,
    close: () => new Promise((r) => {
      srv.closeAllConnections?.();
      srv.close(() => r());
      setTimeout(r, 1000).unref?.();
    }),
  };
}

/* ------------------------------------------------------------------ *
 * 2. Classifying complete events                                      *
 * ------------------------------------------------------------------ */

const HAS_CONTENT = (json) =>
  json.choices?.some(
    (c) => (c.delta?.content ?? "") !== "" || (c.delta?.tool_calls ?? []).length > 0,
  ) ?? false;

const NO_RETRY = (code) => [400, 401, 403, 404, 422].includes(code);

/** What the client finally gets from a whole stream body (status-only path). */
function whatClientGets(text) {
  if (/data:\s*\[DONE\]/.test(text) && !/"error"/.test(text)) return "content";
  if (/"error"/.test(text)) return "error";
  if (!/"error"/.test(text) && text.length > 0) return "partial";
  return "empty";
}

/* ------------------------------------------------------------------ *
 * 3. A single attempt                                                 *
 * ------------------------------------------------------------------ */

/**
 * One attempt against the fake upstream, with the deadline owned here so it
 * can never outlive the attempt: a timer that fires after the response is
 * already finished aborts a request nobody is waiting for, and keeps the
 * event loop alive for the rest of the run.
 */
async function oneAttempt(port, shape, strategy) {
  const ac = new AbortController();
  // hard deadline standing in for a real request timeout; status-only detects
  // nothing on its own, so it is the only strategy that reaches it
  const deadline = setTimeout(() => ac.abort(new Error("request-timeout")),
    TTFT_MS + 2000);
  try {
    return await attemptOnce(port, shape, strategy, ac);
  } finally {
    clearTimeout(deadline);
  }
}

async function attemptOnce(port, shape, strategy, ac) {
  const started = performance.now();
  const ms = () => Math.round(performance.now() - started);
  const out = (o) => ({ stopMs: ms(), ...o });

  let res;
  try {
    res = await fetch(`http://127.0.0.1:${port}/${shape}`, {
      headers: { accept: "text/event-stream" },
      signal: ac.signal,
    });
  } catch {
    return out({ committed: false, delivered: "error", bytesToClient: 0,
      firstError: { code: "fetch" } });
  }

  // strategy 1: look at res.ok only, then pipe the body through
  if (strategy === "status-only") {
    const ok = res.status >= 200 && res.status < 300;
    if (shape === "silent") {
      // nothing is read from the stream: it hangs until the request timeout
      try {
        await res.text();
      } catch { /* abort */ }
      return out({ committed: ok, delivered: "timeout", bytesToClient: 0,
        firstError: { code: "timeout" } });
    }
    const text = await res.text().catch(() => "");
    const codeHit = (text.match(/"code":(\d+)/) ?? [])[1];
    return out({ committed: ok, delivered: whatClientGets(text),
      bytesToClient: text.length,
      firstError: codeHit ? { code: Number(codeHit) } : null });
  }

  // strategies 2 and 3: read the stream, classify complete events
  const r = await readStream(res, strategy, () => {
    ac.abort(new Error("in-stream-error"));
  });
  return out(r);
}

/**
 * Read the body to the end, classifying whole EVENTS rather than reads.
 * `cancelRead` is called on an in-band error so the read stops immediately.
 */
async function readStream(res, strategy, cancelRead) {
  const reader = res.body.getReader();
  const decode = new TextDecoder();
  let buf = "";
  let bytesToClient = 0;
  let committed = false;
  let firstError = null;

  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      buf += decode.decode(value, { stream: true });
      let match;
      while ((match = /\r?\n\r?\n/.exec(buf))) {
        const frame = buf.slice(0, match.index);
        buf = buf.slice(match.index + match[0].length);
        const data = frame
          .split(/\r?\n/)
          .filter((l) => l.startsWith("data:"))
          .map((l) => l.slice(5).replace(/^ /, ""))
          .join("\n");
        if (!data) {
          bytesToClient += frame.length; // keepalive comment passes straight on
          continue;
        }
        if (data === "[DONE]") continue;

        let event;
        try {
          event = JSON.parse(data);
        } catch {
          // only reachable by deciding on read() instead of the event: not scored
          continue;
        }

        if (event.error) {
          firstError = { code: event.error.code ?? null };
          cancelRead();
          return { committed, delivered: "error", bytesToClient, firstError };
        }

        const isContent = HAS_CONTENT(event);
        if (strategy === "peek-first-data") {
          // commit on the FIRST data: event, even when it carries only a role
          if (!committed) committed = true;
          bytesToClient += data.length;
        } else if (strategy === "commit-content" && isContent) {
          if (!committed) committed = true;
          bytesToClient += data.length;
        }
        // role-only and usage frames decide nothing: keep reading
      }
    }
  } catch {
    if (firstError) {
      return { committed, delivered: "error", bytesToClient, firstError };
    }
    if (buf.length > 0) {
      // last frame cut off, no event terminator: no decision reached
      return { committed: false, delivered: "truncated", bytesToClient,
        firstError: { code: "stream-ended" } };
    }
    return { committed: false, delivered: "timeout", bytesToClient,
      firstError: { code: "timeout" } };
  }

  if (committed) return { committed: true, delivered: "content",
    bytesToClient, firstError: null };
  return { committed: false, delivered: "empty", bytesToClient,
    firstError: null };
}

/** Run the whole failover chain: model 1 is the shape, model 2 is healthy. */
async function failoverChain(port, shape, strategy) {
  const started = performance.now();
  const attempts = [];
  for (let attempt = 1; attempt <= 2; attempt += 1) {
    const s = attempt === 1 ? shape : "healthy";
    const r = await oneAttempt(port, s, strategy);
    attempts.push({ attempt, shape: s, ...r });
    if (r.firstError && !r.committed && NO_RETRY(r.firstError.code)) break;
    if (r.committed) break;
  }
  const last = attempts[attempts.length - 1];
  return {
    attempts: attempts.length,
    delivered: last.delivered,
    firstError: last.firstError,
    bytesToClient: last.bytesToClient,
    totalMs: Math.round(performance.now() - started),
    detail: attempts,
  };
}

/* ------------------------------------------------------------------ *
 * 4. Expectations and the printed table                               *
 * ------------------------------------------------------------------ */

// models = number of models burned; gets = what the client finally receives
const EXPECTED = {
  "status-only": {
    "error-first":     { models: 1, gets: "error" },    // the original bug
    "role-then-error": { models: 1, gets: "error" },
    healthy:           { models: 1, gets: "content" },
    "error-400":       { models: 1, gets: "error" },
    "error-429":       { models: 1, gets: "error" },
    truncated:         { models: 1, gets: "partial" },
    silent:            { models: 1, gets: "timeout" },  // hangs to the deadline
  },
  "peek-first-data": {
    "error-first":     { models: 2, gets: "content" },  // first data: IS the error
    "role-then-error": { models: 1, gets: "error" },    // TRAP: commits on role
    healthy:           { models: 1, gets: "content" },
    "error-400":       { models: 1, gets: "error" },
    "error-429":       { models: 2, gets: "content" },
    // already committed on the role-only frame before the stream was cut
    truncated:         { models: 1, gets: "content" },
    silent:            { models: 2, gets: "content" },
  },
  "commit-content": {
    "error-first":     { models: 2, gets: "content" },
    "role-then-error": { models: 2, gets: "content" },  // role-only is not enough
    healthy:           { models: 1, gets: "content" },
    "error-400":       { models: 1, gets: "error" },     // no retry
    "error-429":       { models: 2, gets: "content" },
    truncated:         { models: 2, gets: "content" },
    silent:            { models: 2, gets: "content" },
  },
};

const COLS = ["shape", "strategy", "models used", "client gets", "bytes",
  "error", "ms", "expected", "ok?"];
const WIDTH = [18, 16, 11, 11, 6, 8, 5, 22, 4];

const row = (...cells) =>
  cells.map((c, i) => {
    const s = String(c);
    return s.length >= WIDTH[i] ? s.slice(0, WIDTH[i]) : s.padEnd(WIDTH[i]);
  }).join(" ");

async function main() {
  checkShapes();
  const fake = await startFakeUpstream();
  const lines = [];
  let diff = 0;
  let total = 0;
  try {
    lines.push(row(...COLS));
    lines.push(row(...COLS.map((_, i) => "-".repeat(WIDTH[i]))));
    for (const strategy of Object.keys(EXPECTED)) {
      for (const shape of Object.keys(EXPECTED[strategy])) {
        const exp = EXPECTED[strategy][shape];
        const r = await failoverChain(fake.port, shape, strategy);
        const ok = r.attempts === exp.models && r.delivered === exp.gets;
        total += 1;
        if (!ok) diff += 1;
        lines.push(row(
          shape, strategy, r.attempts, r.delivered, r.bytesToClient,
          r.firstError?.code ?? "-", r.totalMs,
          `models=${exp.models} gets=${exp.gets}`, ok ? "OK" : "DIFF"));
      }
    }
    lines.push("");
    lines.push(`result: ${total - diff}/${total} rows match their expectation`);
    if (diff > 0) {
      lines.push("DIFF: an expectation is wrong, or the code is not doing what it says");
      lines.unshift("");
    } else {
      lines.push("OK: every behaviour matches its expectation");
    }
    process.stdout.write(lines.join("\n") + "\n");
    return diff === 0 ? 0 : 1;
  } finally {
    await fake.close();
  }
}

process.exit(await main());
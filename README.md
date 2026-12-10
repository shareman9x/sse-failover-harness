# sse-failover-harness

Measures the **commit point** of an SSE failover chain.

The question this answers: *an OpenAI-compatible upstream answers HTTP 200 and
reports the error inside the stream — how do you fail over correctly?*

No external dependencies. No real model call. Binds 127.0.0.1 only. Node 18+.

```
node sse-failover-harness.mjs
```

Exits 0 when every row matches its stated expectation (21 rows), 1 when any
row disagrees, and 2 when a shape stops matching its own description. The
harness checks itself; it does not ask you to trust it.

## The three strategies, measured against one fake upstream

| strategy | commit point |
|---|---|
| `status-only` | `res.ok` alone, then pipe the body through |
| `peek-first-data` | the first `data:` event |
| `commit-content` | `delta.content` or `tool_calls` |

The fake upstream writes the stream in **7-byte chunks**, so the client's
`read()` boundary lands inside an event. A peek loop that treats
"JSON.parse failed" as "this is not an error" commits to a model it should have
discarded — the seven shapes below are exactly where that happens.

| shape | what it contains |
|---|---|
| `error-first` | two keepalives, then an in-band 502 |
| `role-then-error` | `delta:{role:assistant}`, then a 502 — the classic trap |
| `healthy` | role → two content deltas → `[DONE]` |
| `error-400` | `context length exceeded` |
| `error-429` | `rate limited` after a keepalive |
| `truncated` | stream closes mid-frame, no event terminator |
| `silent` | two keepalives, then nothing at all |

TTFT in the measurement: 1500 ms. The chain has two models: model 1 is the
shape under test, model 2 is always healthy.

## Measured result (Node 26, loopback, 7-byte writes)

```
shape              strategy         models used client gets bytes  error    ms
error-first        status-only      1           error       133    502      195
role-then-error    status-only      1           error       162    502      343
healthy            status-only      1           content     186    -        386
error-400          status-only      1           error       80     400      168
error-429          status-only      1           error       89     429      187
truncated          status-only      1           partial     101    -        189
silent             status-only      1           timeout     0      timeout  3513
error-first        peek-first-data  2           content     146    -        555
role-then-error    peek-first-data  1           error       59     502      283
healthy            peek-first-data  1           content     146    -        371
error-400          peek-first-data  1           error       0      400      93
error-429          peek-first-data  2           content     146    -        469
truncated          peek-first-data  1           content     44     -        187
silent             peek-first-data  2           content     146    -        3847
error-first        commit-content   2           content     102    -        496
role-then-error    commit-content   2           content     102    -        642
healthy            commit-content   1           content     102    -        361
error-400          commit-content   1           error       0      400      139
error-429          commit-content   2           content     102    -        435
truncated          commit-content   2           content     102    -        530
silent             commit-content   2           content     102    -        3859

result: 21/21 rows match their expectation
```

`status-only` reproduces the original bug exactly: both `error-first` and
`role-then-error` hand a 502 to the client on the first model, with no failover.

The `ms` and `bytes` columns move a few percent between runs. The two decision
columns — `models used` and `client gets` — are fixed, and those are the two
columns the harness checks.

## What the harness holds itself to

Two facts never show up in the table, so they are asserted before the first row
is measured and a disagreement exits 2:

- **`silent` writes both keepalive comments in full and never ends the
  stream.** An earlier revision stopped the write loop after the first 7-byte
  chunk, so the upstream only ever put `: statu` on the wire. The row still
  passed, because a hang is a hang — but the stream under test was not the one
  the table above describes.
- **`truncated` closes mid-frame, with no event terminator.** An earlier
  revision appended `\n\n` to the last line, so the client received a complete
  event whose JSON payload was cut in half. The "no decision yet" branch was
  then unreachable from any row, including this one.

Each per-attempt deadline is cleared in a `finally`, so an attempt that ends
cleanly leaves no timer behind to abort a response nobody is waiting for.

## What the measurement shows

1. **The trap is `peek-first-data`, not `res.ok`.** The 200 is real: the
   upstream really does answer 200, so `res.ok` never lies. What kills you is
   `role-then-error`: `peek-first-data` commits on
   `{"delta":{"role":"assistant"}}`, burns one model, and still hands the 502
   to the client. You ship the mitigation and keep the bug, which is harder to
   find than the original.
2. **40x does not retry.** `error-400` stays at one model: the next model
   rejects the same request. The discriminator is `event.error.code`, not a
   boolean.
3. **Keepalives do not prove the job is running.** `silent` is resolved only by
   the TTFT deadline — 3.5 to 3.9 s at this sample size, and in production
   exactly your per-attempt TTFT.
4. **A truncated frame means "no decision yet" — but only if nothing has
   committed.** With `commit-content`, `truncated` never gets a content event
   that closes, so it falls through to the next model. The same stream with
   `peek-first-data` already committed on the role-only frame before the
   connection died, so it stops at one model. Decide on whole events, not on
   `read()`, because `read()` can stop mid-JSON.
5. **After commit there is no invisible failover.** Both reading strategies
   return the error to the client instead of prepending a prefix: a retry there
   produces a transcript spliced mid-stream, which is worse than a clean error.

## What is not measured

Not covered here: real provider TTFT, quota reset after a commit, billing for
the failed attempt, and `delta.tool_calls` as a commit signal (the harness
classifies events, it does not emit them). The event read boundary is the only
thing under test.

## Dropping it into an existing gateway

The commit function itself, in section 3 of
[`sse-failover-harness.mjs`](sse-failover-harness.mjs), is free. Wiring it into
your gateway with your retry policy and logging is the paid part — reach me on
ugig as `aimmo`.
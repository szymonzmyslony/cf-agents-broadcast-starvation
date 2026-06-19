# cf-agents-broadcast-starvation

Minimal repro for a scaling issue in the [Cloudflare Agents SDK](https://github.com/cloudflare/agents): **per-sub-agent `broadcast()` fan-out runs through the single-threaded root agent, so under enough concurrent streaming sub-agents it head-of-line-blocks any other RPC into the root** — including a freshly-dispatched sub-agent's startup. The new sub-agent stalls.

## The issue, simply

- Sub-agents are facets of **one root Durable Object**, which is **single-threaded**.
- A sub-agent's `broadcast()` routes to the root: `_cf_broadcastToParentSubAgent → root._cf_broadcastToSubAgent` — **one cross-DO RPC into the root per broadcast**.
- `runAgentTool` streaming broadcasts **once per `agent-tool-event` chunk** (`_broadcastAgentToolEvent`). So *N concurrent streaming children × their chunk rate* = a flood of RPCs into the single-threaded root.
- Any **concurrent RPC into the root** — e.g. a newly-dispatched child reading parent state in its startup, or `getAgentByName(root).method()` — is **head-of-line-blocked** behind that flood and starves. The starvation grows **linearly** with the storm, so under a *continuous* storm it effectively never returns and the child appears stuck at "starting".

It is **not** a depth limit or a facet-resolution failure — the child is created and runs; it just can't get a turn on the contended root.

## Repro

`src/index.ts`:
- `Root` — the single-threaded hub. `ping()` is the cheap **victim** RPC (models a child's startup read of parent state). `startStorm(streamers, chunksEach)` spawns N `Streamer` sub-agents and fires their storms concurrently.
- `Streamer.storm(n)` — broadcasts `n` times. Each `broadcast()` is exactly the per-chunk fan-out the SDK does for a streaming `runAgentTool` child.

```bash
npm install
npm run dev   # wrangler dev (Durable Objects, local) on http://localhost:8787

# baseline ping is ~0ms; the victim ping is measured mid-storm:
curl "http://localhost:8787/?streamers=8&chunks=2000"
curl "http://localhost:8787/?streamers=8&chunks=8000"
curl "http://localhost:8787/?streamers=8&chunks=16000"
```

### Observed (local `wrangler dev`)

| total broadcasts | baseline `ping()` | victim `ping()` mid-storm |
| ---------------- | ----------------- | ------------------------- |
| 16,000           | ~0 ms             | 39 ms                     |
| 64,000           | ~0 ms             | 323 ms                    |
| 128,000          | ~0 ms             | 842 ms                    |

Victim latency grows ~linearly with the broadcast count. In a real app the storm is *continuous* (multiple `runAgentTool` children streaming for the duration of a run), so a child dispatched mid-storm waits unboundedly → it stalls at startup.

## Why it matters

Any app that runs multiple streaming `runAgentTool` children — or nested sub-agents — concurrently hits this: a newly-dispatched child that touches the root at startup stalls behind the broadcast storm. Closely related to the per-chunk-density report [#1361](https://github.com/cloudflare/agents/issues/1361) (proposed fix: coalesce consecutive chunk broadcasts).

## Possible directions

1. **Coalesce/batch `agent-tool-event` chunk broadcasts** so the root processes far fewer RPCs (in our app-side experiment, batching ~50 chunks/RPC cut victim latency ~30×).
2. **Decouple sub-agent startup from the root** — hand a child its startup context at dispatch instead of requiring an RPC into the (contended) root. (This is the app-side workaround we shipped; it makes startup immune but leaves the broadcast storm itself in place.)

Repro built against `agents@0.16.1`, `compatibility_date = 2026-02-24`.

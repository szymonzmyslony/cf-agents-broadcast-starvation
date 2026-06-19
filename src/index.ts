import { Agent, callable, getAgentByName } from "agents";

export interface Env {
  ROOT: DurableObjectNamespace<Root>;
  STREAMER: DurableObjectNamespace<Streamer>;
}

/**
 * A sub-agent that simulates an agent-tool run streaming chunks. Each chunk is a
 * `broadcast()` — which the SDK routes to the ROOT parent
 * (`_cf_broadcastToParentSubAgent` -> `root._cf_broadcastToSubAgent`): ONE
 * cross-DO RPC INTO the single-threaded root PER CHUNK. This is exactly what
 * `_broadcastAgentToolEvent` does for every `agent-tool-event` chunk of a
 * `runAgentTool` child.
 */
export class Streamer extends Agent<Env> {
  @callable()
  async storm(chunks: number): Promise<number> {
    for (let i = 0; i < chunks; i++) {
      this.broadcast(JSON.stringify({ type: "agent-tool-event", seq: i }));
    }
    return chunks;
  }
}

/**
 * The root agent: the single-threaded Durable Object that every sub-agent's
 * broadcast routes through, AND the target of sub-agent startup RPCs. `ping()`
 * models the cheap RPC a freshly-dispatched child makes during startup (reading
 * parent state / grant facts) — the "victim".
 */
export class Root extends Agent<Env> {
  @callable()
  ping(): number {
    return 1;
  }

  /** Spawn `streamers` sub-agents and fire their broadcast storms concurrently. */
  @callable()
  async startStorm(streamers: number, chunksEach: number): Promise<void> {
    for (let i = 0; i < streamers; i++) {
      const child = await this.subAgent(Streamer, `streamer-${i}`);
      void child.storm(chunksEach); // fire-and-forget -> concurrent broadcasts into the root
    }
  }
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    const streamers = Number(url.searchParams.get("streamers") ?? "8");
    const chunks = Number(url.searchParams.get("chunks") ?? "4000");

    const root = await getAgentByName(env.ROOT, "root");

    // Baseline: a ping() with no storm in flight.
    const b0 = performance.now();
    await root.ping();
    const baselineMs = performance.now() - b0;

    // Kick off the storm: K sub-agents each broadcasting `chunks` times. Every
    // broadcast is a cross-DO RPC into the single-threaded root.
    await root.startStorm(streamers, chunks);

    // Victim: time a ping() (a concurrent RPC INTO the root) while the storm
    // floods it. This is the freshly-dispatched child's startup RPC, which gets
    // head-of-line-blocked behind the broadcast storm.
    const v0 = performance.now();
    await root.ping();
    const victimMs = performance.now() - v0;

    return Response.json({
      streamers,
      chunksEach: chunks,
      totalBroadcasts: streamers * chunks,
      baselineMs: Number(baselineMs.toFixed(2)),
      victimMs: Number(victimMs.toFixed(2)),
      slowdownX: Number((victimMs / Math.max(baselineMs, 0.01)).toFixed(1)),
    });
  },
};

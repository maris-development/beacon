import { tableFromArrays, tableToIPC } from "apache-arrow";
import { describe, expect, it, vi } from "vitest";

import { BeaconClient, responseByteStream } from "../src/index.js";

/**
 * One Arrow IPC batch, then only the continuation marker of the next message.
 * apache-arrow yields a batch once it reads that marker; it then waits for more.
 */
const firstBatch = () => {
  const ipc = tableToIPC(tableFromArrays({ n: Int32Array.from([1, 2]) }), "stream");
  return ipc.subarray(0, ipc.length - 4);
};

/**
 * A fetch whose body sends `chunk`, then never ends by itself. Like native fetch,
 * an abort of the request signal errors the body.
 */
function openEndedFetch(chunk: Uint8Array) {
  const cancel = vi.fn();
  const fetchImpl = ((_url: string | URL | Request, init?: RequestInit) => {
    const signal = init?.signal;
    if (signal?.aborted) return Promise.reject(signal.reason);
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(chunk);
        signal?.addEventListener("abort", () => controller.error(signal.reason), { once: true });
      },
      pull: () => new Promise<void>(() => {}),
      cancel,
    });
    return Promise.resolve(new Response(body));
  }) as unknown as typeof fetch;
  return { fetchImpl, cancel };
}

describe("responseByteStream", () => {
  it("cancels the body when the consumer stops early", async () => {
    const { fetchImpl, cancel } = openEndedFetch(new Uint8Array([1, 2, 3]));
    const res = await fetchImpl("http://beacon.test");
    for await (const chunk of responseByteStream(res)) {
      expect(chunk).toEqual(new Uint8Array([1, 2, 3]));
      break;
    }
    expect(cancel).toHaveBeenCalledOnce();
  });

  it("leaves the body unlocked until the first read", async () => {
    const res = new Response("abc");
    await responseByteStream(res).return(undefined);
    expect(res.body?.locked).toBe(false);
  });
});

describe("abort listeners", () => {
  /** Runs `body` with `AbortSignal.any` hidden, as on Node 18. */
  async function withoutAny(body: () => Promise<void>) {
    const any = Object.getOwnPropertyDescriptor(AbortSignal, "any");
    Object.defineProperty(AbortSignal, "any", { value: undefined, configurable: true });
    try {
      await body();
    } finally {
      if (any) Object.defineProperty(AbortSignal, "any", any);
      else delete (AbortSignal as { any?: unknown }).any;
    }
  }

  /** Counts the listeners that stay on a shared signal after three full requests. */
  async function leftoverListeners() {
    const fetchImpl = (async () => new Response("a\n1\n")) as unknown as typeof fetch;
    const client = new BeaconClient({ url: "http://beacon.test", fetch: fetchImpl });
    const ac = new AbortController();
    const add = vi.spyOn(ac.signal, "addEventListener");
    const remove = vi.spyOn(ac.signal, "removeEventListener");
    for (let i = 0; i < 3; i++) await client.query("SELECT 1", { format: "csv", signal: ac.signal });
    return { added: add.mock.calls.length, left: add.mock.calls.length - remove.mock.calls.length };
  }

  it("leaves no listener on a shared signal after successful requests", async () => {
    expect((await leftoverListeners()).left).toBe(0);
  });

  it("removes the fallback listener when the body ends (Node 18)", async () => {
    await withoutAny(async () => {
      expect(await leftoverListeners()).toEqual({ added: 3, left: 0 });
    });
  });

  it("removes the fallback listener when the consumer stops early (Node 18)", async () => {
    await withoutAny(async () => {
      const { fetchImpl, cancel } = openEndedFetch(firstBatch());
      const client = new BeaconClient({ url: "http://beacon.test", fetch: fetchImpl });
      const ac = new AbortController();
      const add = vi.spyOn(ac.signal, "addEventListener");
      const remove = vi.spyOn(ac.signal, "removeEventListener");
      const { batches } = await client.queryBatches("SELECT n", ac.signal);
      for await (const _batch of batches) break;
      expect(cancel).toHaveBeenCalledOnce();
      expect(add.mock.calls.length).toBe(1);
      expect(remove.mock.calls.length).toBe(1);
    });
  });

  it("forwards an abort after the headers without AbortSignal.any (Node 18)", async () => {
    const any = Object.getOwnPropertyDescriptor(AbortSignal, "any");
    Object.defineProperty(AbortSignal, "any", { value: undefined, configurable: true });
    try {
      const { fetchImpl } = openEndedFetch(firstBatch());
      const client = new BeaconClient({ url: "http://beacon.test", fetch: fetchImpl });
      const ac = new AbortController();
      const { batches } = await client.queryBatches("SELECT n", ac.signal);
      const consume = (async () => {
        for await (const _batch of batches) ac.abort();
      })();
      await expect(consume).rejects.toMatchObject({ name: "AbortError" });
    } finally {
      if (any) Object.defineProperty(AbortSignal, "any", any);
    }
  });
});

describe("queryBatches cancellation", () => {
  it("ends the batch stream when the signal aborts after the headers", async () => {
    const { fetchImpl } = openEndedFetch(firstBatch());
    const client = new BeaconClient({ url: "http://beacon.test", fetch: fetchImpl });
    const ac = new AbortController();
    const { batches } = await client.queryBatches("SELECT n", ac.signal);

    const rows: unknown[] = [];
    const consume = (async () => {
      for await (const batch of batches) {
        rows.push(...batch.toArray().map((r) => r.toJSON()));
        ac.abort();
      }
    })();

    await expect(consume).rejects.toMatchObject({ name: "AbortError" });
    expect(rows).toEqual([{ n: 1 }, { n: 2 }]);
  });

  it("cancels the body when the consumer breaks after the first batch", async () => {
    const { fetchImpl, cancel } = openEndedFetch(firstBatch());
    const client = new BeaconClient({ url: "http://beacon.test", fetch: fetchImpl });
    const { batches } = await client.queryBatches("SELECT n");

    for await (const batch of batches) {
      expect(batch.numRows).toBe(2);
      break;
    }
    expect(cancel).toHaveBeenCalledOnce();
  });

  it("stops without an error on an abort followed by a break", async () => {
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => unhandled.push(reason);
    process.on("unhandledRejection", onUnhandled);
    try {
      const { fetchImpl } = openEndedFetch(firstBatch());
      const client = new BeaconClient({ url: "http://beacon.test", fetch: fetchImpl });
      const ac = new AbortController();
      const { batches } = await client.queryBatches("SELECT n", ac.signal);

      let seen = 0;
      for await (const batch of batches) {
        seen += batch.numRows;
        ac.abort();
        break;
      }
      // Let a late rejection of the Arrow reader surface.
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(seen).toBe(2);
      expect(unhandled).toEqual([]);
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
  });

  it("ends a pending next() when return() is called", async () => {
    const { fetchImpl, cancel } = openEndedFetch(firstBatch());
    const client = new BeaconClient({ url: "http://beacon.test", fetch: fetchImpl });
    const { batches } = await client.queryBatches("SELECT n");

    const it = batches[Symbol.asyncIterator]();
    await it.next();
    const pending = it.next();
    await it.return?.();
    await expect(pending).resolves.toMatchObject({ done: true });
    expect(cancel).toHaveBeenCalledOnce();
  });

  it("cancels the body on a return() before the first read", async () => {
    const { fetchImpl, cancel } = openEndedFetch(firstBatch());
    const client = new BeaconClient({ url: "http://beacon.test", fetch: fetchImpl });
    const { batches } = await client.queryBatches("SELECT n");

    await batches[Symbol.asyncIterator]().return?.();
    expect(cancel).toHaveBeenCalledOnce();
  });

  it("rejects at once when the signal is already aborted", async () => {
    const { fetchImpl } = openEndedFetch(firstBatch());
    const client = new BeaconClient({ url: "http://beacon.test", fetch: fetchImpl });
    const ac = new AbortController();
    ac.abort();
    await expect(client.queryBatches("SELECT n", ac.signal)).rejects.toMatchObject({
      name: "AbortError",
    });
  });
});

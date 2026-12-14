import { describe, expect, it, vi } from "vitest";

import { BeaconClient } from "../src/index.js";

/** A fetch stub that routes by URL and records every call. */
function routerFetch() {
  const calls: { method: string; url: string; body: unknown }[] = [];
  const fn = vi.fn(async (url: string | URL | Request, init?: RequestInit) => {
    const u = String(url);
    const method = (init?.method ?? "GET").toUpperCase();
    calls.push({ method, url: u, body: init?.body });

    if (u.includes("/datasets/upload/initiate")) {
      return new Response(JSON.stringify({ upload_id: "u1", part_size: 4 }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }
    if (u.includes("/datasets/upload/part")) {
      return new Response(null, { status: 204 });
    }
    if (u.includes("/datasets/upload/complete")) {
      return new Response(JSON.stringify({ path: "a/big.parquet", size: 10 }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }
    // single-shot upload
    return new Response(JSON.stringify({ path: "a/small.parquet", size: 3 }), {
      status: 200,
      headers: { "content-type": "application/json" },
    });
  });
  return { fn: fn as unknown as typeof fetch, calls };
}

function adminClient(fetchFn: typeof fetch) {
  return new BeaconClient({
    url: "http://beacon.test",
    username: "admin",
    password: "pw",
    fetch: fetchFn,
  });
}

describe("AdminClient.uploadDataset", () => {
  it("uses a single request for files at or below the threshold", async () => {
    const { fn, calls } = routerFetch();
    const client = adminClient(fn);

    const res = await client.admin.uploadDataset("a/small.parquet", new Uint8Array(3));

    expect(res).toEqual({ path: "a/small.parquet", size: 3 });
    expect(calls).toHaveLength(1);
    expect(calls[0]!.method).toBe("POST");
    expect(calls[0]!.url).toContain("/api/admin/datasets/upload?");
    expect(calls[0]!.url).toContain("path=a%2Fsmall.parquet");
  });

  it("switches to the chunked protocol above the threshold", async () => {
    const { fn, calls } = routerFetch();
    const client = adminClient(fn);
    const progress: number[] = [];

    const res = await client.admin.uploadDataset("a/big.parquet", new Uint8Array(10), {
      thresholdBytes: 4,
      onProgress: (p) => progress.push(p.uploaded),
    });

    expect(res).toEqual({ path: "a/big.parquet", size: 10 });

    // initiate, 3 parts (4 + 4 + 2 bytes), complete.
    const kinds = calls.map((c) => `${c.method} ${new URL(c.url).pathname}`);
    expect(kinds).toEqual([
      "POST /api/admin/datasets/upload/initiate",
      "PUT /api/admin/datasets/upload/part",
      "PUT /api/admin/datasets/upload/part",
      "PUT /api/admin/datasets/upload/part",
      "POST /api/admin/datasets/upload/complete",
    ]);
    // Parts are numbered in order.
    const parts = calls
      .filter((c) => c.url.includes("/upload/part"))
      .map((c) => new URL(c.url).searchParams.get("part_number"));
    expect(parts).toEqual(["1", "2", "3"]);
    // Progress reports cumulative bytes.
    expect(progress).toEqual([4, 8, 10]);
  });

  it("aborts the session if a part fails", async () => {
    const calls: string[] = [];
    const fn = vi.fn(async (url: string | URL | Request, init?: RequestInit) => {
      const u = String(url);
      const method = (init?.method ?? "GET").toUpperCase();
      calls.push(`${method} ${new URL(u).pathname}`);
      if (u.includes("/upload/initiate")) {
        return new Response(JSON.stringify({ upload_id: "u1", part_size: 4 }), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      }
      if (u.includes("/upload/part")) {
        return new Response("boom", { status: 500 });
      }
      return new Response(null, { status: 204 });
    });
    const client = adminClient(fn as unknown as typeof fetch);

    await expect(
      client.admin.uploadDataset("a/big.parquet", new Uint8Array(10), {
        thresholdBytes: 4,
        partRetries: 0,
      }),
    ).rejects.toThrow();

    // Initiate, the failed part, then a best-effort DELETE to abort the session.
    expect(calls).toContain("DELETE /api/admin/datasets/upload");
  });
});

describe("AdminClient.datasetStorage", () => {
  it("reads the disk space of a local datasets directory", async () => {
    const calls: string[] = [];
    const fn = vi.fn(async (url: string | URL | Request, init?: RequestInit) => {
      calls.push(`${(init?.method ?? "GET").toUpperCase()} ${String(url)}`);
      return new Response(
        JSON.stringify({
          kind: "local",
          location: "/beacon/data/datasets",
          mount_point: "/",
          total_space: 400,
          used_space: 100,
          free_space: 300,
          used_percent: 25,
          object_count: null,
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    });
    const client = adminClient(fn as unknown as typeof fetch);

    const info = await client.admin.datasetStorage();

    expect(calls).toEqual(["GET http://beacon.test/api/admin/datasets/storage"]);
    expect(info.kind).toBe("local");
    expect(info.used_percent).toBe(25);
    expect(info.object_count).toBeNull();
  });

  it("keeps the S3 values that a bucket cannot answer null", async () => {
    const fn = vi.fn(
      async () =>
        new Response(
          JSON.stringify({
            kind: "s3",
            location: "my-bucket",
            mount_point: null,
            total_space: null,
            used_space: 2048,
            free_space: null,
            used_percent: null,
            object_count: 7,
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        ),
    );
    const client = adminClient(fn as unknown as typeof fetch);

    const info = await client.admin.datasetStorage();

    expect(info.kind).toBe("s3");
    expect(info.location).toBe("my-bucket");
    expect(info.used_space).toBe(2048);
    expect(info.total_space).toBeNull();
    expect(info.free_space).toBeNull();
    expect(info.used_percent).toBeNull();
    expect(info.object_count).toBe(7);
  });
});

describe("AdminClient.tableDefinition", () => {
  it("asks for one table and returns its statement", async () => {
    const calls: string[] = [];
    const fn = vi.fn(async (url: string | URL | Request, init?: RequestInit) => {
      calls.push(`${(init?.method ?? "GET").toUpperCase()} ${String(url)}`);
      return new Response(
        JSON.stringify({
          table_catalog: "beacon",
          table_schema: "public",
          table_name: "argo",
          definition: "CREATE VIEW argo AS SELECT 1",
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    });
    const client = adminClient(fn as unknown as typeof fetch);

    const result = await client.admin.tableDefinition("argo", { catalog: "beacon", schema: "public" });

    expect(calls).toEqual([
      "GET http://beacon.test/api/admin/table-definition?table_name=argo&catalog=beacon&schema=public",
    ]);
    expect(result.definition).toBe("CREATE VIEW argo AS SELECT 1");
  });
});

describe("AdminClient live queries", () => {
  const QUERY = {
    query_id: "0b8a4f0e-6d0c-4b53-9a1c-0c1e7a6f2a11",
    username: "admin",
    state: "running",
    started_at: "2026-12-11T10:00:00.000Z",
    elapsed_ms: 1200,
    cpu_time_ms: 800,
    result_num_rows: 0,
    query: { sql: "SELECT 1" },
  };

  /** A fetch stub that answers the three live-query routes. */
  function queriesFetch() {
    const calls: { method: string; url: string }[] = [];
    const fn = vi.fn(async (url: string | URL | Request, init?: RequestInit) => {
      const method = (init?.method ?? "GET").toUpperCase();
      calls.push({ method, url: String(url) });
      if (method === "DELETE") return new Response(null, { status: 204 });
      const body = String(url).endsWith("/queries") ? [QUERY] : QUERY;
      return new Response(JSON.stringify(body), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    });
    return { fn: fn as unknown as typeof fetch, calls };
  }

  it("lists the live queries", async () => {
    const { fn, calls } = queriesFetch();

    const queries = await adminClient(fn).admin.listRunningQueries();

    expect(queries).toEqual([QUERY]);
    expect(calls[0]).toEqual({ method: "GET", url: "http://beacon.test/api/admin/queries" });
  });

  it("gets one live query", async () => {
    const { fn, calls } = queriesFetch();

    const query = await adminClient(fn).admin.getRunningQuery(QUERY.query_id);

    expect(query.state).toBe("running");
    expect(calls[0]!.url).toBe(`http://beacon.test/api/admin/queries/${QUERY.query_id}`);
  });

  it("cancels a live query", async () => {
    const { fn, calls } = queriesFetch();

    await adminClient(fn).admin.cancelQuery(QUERY.query_id);

    expect(calls[0]).toEqual({
      method: "DELETE",
      url: `http://beacon.test/api/admin/queries/${QUERY.query_id}`,
    });
  });
});

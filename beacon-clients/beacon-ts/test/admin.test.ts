import { describe, expect, it, vi } from "vitest";

import { BeaconClient } from "../src/index.js";

/** A fetch stub that routes by URL and records every call. */
function routerFetch() {
  const calls: { method: string; url: string; body: unknown }[] = [];
  const fn = vi.fn(async (url: string | URL | Request, init?: RequestInit) => {
    const u = String(url);
    const method = (init?.method ?? "GET").toUpperCase();
    calls.push({ method, url: u, body: init?.body });

    if (u.includes("/files/upload/initiate")) {
      return new Response(JSON.stringify({ upload_id: "u1", part_size: 4 }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }
    if (u.includes("/files/upload/part")) {
      return new Response(null, { status: 204 });
    }
    if (u.includes("/files/upload/complete")) {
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

describe("AdminClient.uploadFile", () => {
  it("uses a single request for files at or below the threshold", async () => {
    const { fn, calls } = routerFetch();
    const client = adminClient(fn);

    const res = await client.admin.uploadFile("a/small.parquet", new Uint8Array(3));

    expect(res).toEqual({ path: "a/small.parquet", size: 3 });
    expect(calls).toHaveLength(1);
    expect(calls[0]!.method).toBe("POST");
    expect(calls[0]!.url).toContain("/api/admin/files/upload?");
    expect(calls[0]!.url).toContain("path=a%2Fsmall.parquet");
  });

  it("switches to the chunked protocol above the threshold", async () => {
    const { fn, calls } = routerFetch();
    const client = adminClient(fn);
    const progress: number[] = [];

    const res = await client.admin.uploadFile("a/big.parquet", new Uint8Array(10), {
      thresholdBytes: 4,
      onProgress: (p) => progress.push(p.uploaded),
    });

    expect(res).toEqual({ path: "a/big.parquet", size: 10 });

    // initiate, 3 parts (4 + 4 + 2 bytes), complete.
    const kinds = calls.map((c) => `${c.method} ${new URL(c.url).pathname}`);
    expect(kinds).toEqual([
      "POST /api/admin/files/upload/initiate",
      "PUT /api/admin/files/upload/part",
      "PUT /api/admin/files/upload/part",
      "PUT /api/admin/files/upload/part",
      "POST /api/admin/files/upload/complete",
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
      client.admin.uploadFile("a/big.parquet", new Uint8Array(10), {
        thresholdBytes: 4,
        partRetries: 0,
      }),
    ).rejects.toThrow();

    // Initiate, the failed part, then a best-effort DELETE to abort the session.
    expect(calls).toContain("DELETE /api/admin/files/upload");
  });
});

describe("AdminClient.fileStorage", () => {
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

    const info = await client.admin.fileStorage();

    expect(calls).toEqual(["GET http://beacon.test/api/admin/files/storage"]);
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

    const info = await client.admin.fileStorage();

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

/** A fetch stub that answers each call with `respond` and records the call. */
function recordingFetch(respond: () => Response) {
  const calls: string[] = [];
  const fn = vi.fn(async (url: string | URL | Request, init?: RequestInit) => {
    const u = new URL(String(url));
    calls.push(`${(init?.method ?? "GET").toUpperCase()} ${u.pathname}${u.search}`);
    return respond();
  });
  return { fn: fn as unknown as typeof fetch, calls };
}

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });

describe("AdminClient.deleteFiles", () => {
  it("reports the one file of a plain path", async () => {
    const { fn, calls } = recordingFetch(() => new Response(null, { status: 204 }));

    const report = await adminClient(fn).admin.deleteFiles("ctd/a.nc");

    expect(calls).toEqual(["DELETE /api/admin/files?path=ctd%2Fa.nc"]);
    expect(report).toEqual({ deleted: ["ctd/a.nc"], failed: [] });
  });

  it("returns the report of a glob", async () => {
    const body = { deleted: ["ctd/a.nc", "ctd/sub/b.nc"], failed: [] };
    const { fn, calls } = recordingFetch(() => json(200, body));

    const report = await adminClient(fn).admin.deleteFiles("ctd/*.nc");

    expect(calls).toEqual(["DELETE /api/admin/files?path=ctd%2F*.nc"]);
    expect(report).toEqual(body);
  });

  it("returns the report of a 500 so the caller sees the failed files", async () => {
    const body = {
      deleted: ["ctd/a.nc"],
      failed: [{ path: "ctd/b.nc", error: "access denied" }],
    };
    const { fn } = recordingFetch(() => json(500, body));

    const report = await adminClient(fn).admin.deleteFiles("ctd/*.nc");

    expect(report).toEqual(body);
  });

  it("throws for a 500 with no report", async () => {
    const { fn } = recordingFetch(() => new Response("boom", { status: 500 }));

    await expect(adminClient(fn).admin.deleteFiles("ctd/*.nc")).rejects.toMatchObject({
      status: 500,
    });
  });

  it("throws when no file matches", async () => {
    const { fn } = recordingFetch(() => new Response("no file matches", { status: 404 }));

    await expect(adminClient(fn).admin.deleteFiles("ctd/*.nc")).rejects.toMatchObject({
      status: 404,
    });
  });
});

describe("AdminClient.downloadFile", () => {
  it("reads the file from the file route", async () => {
    const { fn, calls } = recordingFetch(() => new Response("abc", { status: 200 }));

    const blob = await adminClient(fn).admin.downloadFile("docs/a.pdf");

    expect(calls).toEqual(["GET /api/admin/files/download?path=docs%2Fa.pdf"]);
    expect(await blob.text()).toBe("abc");
  });
});

describe("the deprecated dataset methods", () => {
  it("call the file routes", async () => {
    const { fn, calls } = recordingFetch(() => json(200, { path: "a.nc", size: 3 }));
    const admin = adminClient(fn).admin;

    await admin.uploadDataset("a.nc", new Uint8Array(3));
    await admin.downloadDataset("a.nc");
    await admin.datasetStorage();

    expect(calls).toEqual([
      "POST /api/admin/files/upload?path=a.nc",
      "GET /api/admin/files/download?path=a.nc",
      "GET /api/admin/files/storage",
    ]);
  });

  it("deleteDataset resolves to no value for a plain path", async () => {
    const { fn, calls } = recordingFetch(() => new Response(null, { status: 204 }));

    const result = await adminClient(fn).admin.deleteDataset("a.nc");

    expect(calls).toEqual(["DELETE /api/admin/files?path=a.nc"]);
    expect(result).toBeUndefined();
  });

  it("deleteDataset throws when a delete failed", async () => {
    const body = { deleted: [], failed: [{ path: "ctd/b.nc", error: "access denied" }] };
    const { fn } = recordingFetch(() => json(500, body));

    await expect(adminClient(fn).admin.deleteDataset("ctd/*.nc")).rejects.toThrow("ctd/b.nc");
  });
});

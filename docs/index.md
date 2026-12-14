---
# The documentation entry point. `layout: home` with neither `hero:` nor `features:` renders only
# the markdown below, inside the same `vp-doc` container every documentation page uses.
#
# The product story lives on beacon-datalake.org, which links straight into /docs/latest. Keep
# this page navigational: no pitch. The layout follows the ClickHouse docs home: a centred hero
# with search, four link columns by reader intent, a try-it block, a "Works with" grid, then the
# 2.1 features. The grid logos live in public/logos. SOURCES.txt there lists each source and its terms.
# The try-it block has an install strip and a query box. Each has a server tab and a Python tab.
# One pair of radio buttons drives both tab bars, so a choice in one bar also changes the other.
#
# The result table shows the real DataFrame of both examples on the sample data
# (/docs/2.1.0/sql/sample-data): beacon_api against a server, and BeaconDB. Both give the same
# values and dtypes. Run both examples again before you change the table.
#
# Raw HTML is not base-rewritten by VitePress (only markdown links are), so every `href` in a
# raw HTML tag is relative. It resolves against `base` on its own. Markdown links use /docs/....
# The headings are raw HTML too, so they get no permalink marker and no rule above them.
#
# <HomeSearch /> opens the nav bar search. It is registered globally in .vitepress/theme/index.js.
#
# The copy follows ASD-STE100, like the rest of the documentation: active voice, simple present,
# one thought per sentence, no em-dashes, and one word for one meaning. "Server" is the thing you
# run. Do not write "node" for it.
layout: home
title: Documentation
description: Beacon documentation. Install Beacon, query NetCDF, Zarr and Parquet files in place with SQL, and look up every statement, format and setting.
---

<div class="dhero">
  <HeroNetwork />
  <h1 class="dhero-title">Beacon documentation</h1>
  <p class="dhero-text">Query NetCDF, Zarr, Parquet and other files in place with SQL.</p>
  <HomeSearch />
  <p class="dhero-links">
    <a href="docs/2.1.0/install">Install</a>
    <span aria-hidden="true">·</span>
    <a href="docs/2.1.0/quickstart">Quick start</a>
    <span aria-hidden="true">·</span>
    <a href="docs/changelog/#v2-1-0">New in 2.1</a>
    <span aria-hidden="true">·</span>
    <a href="docs/2.1.0/upgrade">Upgrade from 2.0.2</a>
  </p>
</div>

<div class="dcols">
  <section class="dcol">
    <span class="dcol-icon"><svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4.5 16.5c-1.5 1.26-2 5-2 5s3.74-.5 5-2c.71-.84.7-2.13-.09-2.91a2.18 2.18 0 0 0-2.91-.09z"/><path d="m12 15-3-3a22 22 0 0 1 2-3.95A12.88 12.88 0 0 1 22 2c0 2.72-.78 7.5-6 11a22.35 22.35 0 0 1-4 2z"/><path d="M9 12H4s.55-3.03 2-4c1.62-1.08 5 0 5 0"/><path d="M12 15v5s3.03-.55 4-2c1.08-1.62 0-5 0-5"/></svg></span>
    <h2 class="dcol-title">Get started</h2>
    <p class="dcol-text">I am new to Beacon. I want to install it and run a first query.</p>
    <ul class="dcol-links">
      <li><a href="docs/2.1.0/introduction">Introduction</a></li>
      <li><a href="docs/2.1.0/install">Install</a></li>
      <li><a href="docs/2.1.0/quickstart">Quick start</a></li>
      <li><a href="docs/2.1.0/concepts">Concepts</a></li>
      <li><a href="docs/2.1.0/getting-started">Deploy a server</a></li>
      <li><a href="docs/2.1.0/beacondb/getting-started">BeaconDB for Python</a></li>
    </ul>
  </section>
  <section class="dcol">
    <span class="dcol-icon"><svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M2 3h6a4 4 0 0 1 4 4v14a3 3 0 0 0-3-3H2z"/><path d="M22 3h-6a4 4 0 0 0-4 4v14a3 3 0 0 1 3-3h7z"/></svg></span>
    <h2 class="dcol-title">Guides</h2>
    <p class="dcol-text">I have a task to do. I want the steps.</p>
    <ul class="dcol-links">
      <li><a href="docs/2.1.0/guides/query-a-collection">Query a folder of files</a></li>
      <li><a href="docs/2.1.0/guides/query-s3">Read data on S3</a></li>
      <li><a href="docs/2.1.0/guides/export-results">Export a subset</a></li>
      <li><a href="docs/2.1.0/guides/speed-up-queries">Speed up a query</a></li>
      <li><a href="docs/2.1.0/coming-from-xarray">Coming from xarray</a></li>
      <li><a href="docs/2.1.0/coming-from-erddap">Coming from ERDDAP (beta)</a></li>
    </ul>
  </section>
  <section class="dcol">
    <span class="dcol-icon"><svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><ellipse cx="12" cy="5" rx="9" ry="3"/><path d="M3 5v14a9 3 0 0 0 18 0V5"/><path d="M3 12a9 3 0 0 0 18 0"/></svg></span>
    <h2 class="dcol-title">Reference</h2>
    <p class="dcol-text">I know what I want to do. I need the details.</p>
    <ul class="dcol-links">
      <li><a href="docs/2.1.0/sql/">SQL statements</a></li>
      <li><a href="docs/2.1.0/sql/function-reference">Functions</a></li>
      <li><a href="docs/2.1.0/formats/">File formats</a></li>
      <li><a href="docs/2.1.0/data-sources/">Data sources</a></li>
      <li><a href="docs/2.1.0/server/configuration">Server settings</a></li>
      <li><a href="docs/2.1.0/troubleshooting">Troubleshooting</a></li>
    </ul>
  </section>
  <section class="dcol">
    <span class="dcol-icon"><svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 22v-5"/><path d="M9 8V2"/><path d="M15 8V2"/><path d="M18 8v5a4 4 0 0 1-4 4h-4a4 4 0 0 1-4-4V8Z"/></svg></span>
    <h2 class="dcol-title">Connect</h2>
    <p class="dcol-text">I use a client. I want to send queries from it.</p>
    <ul class="dcol-links">
      <li><a href="docs/2.1.0/connect/python">Python</a></li>
      <li><a href="docs/2.1.0/connect/typescript">TypeScript</a></li>
      <li><a href="docs/2.1.0/connect/cli">Terminal</a></li>
      <li><a href="docs/2.1.0/connect/datagrip">DataGrip and DBeaver</a></li>
      <li><a href="docs/2.1.0/api/">HTTP API</a></li>
      <li><a href="docs/2.1.0/connect/mcp">MCP for AI agents</a></li>
    </ul>
  </section>
</div>

<div class="dsection">
  <h2 class="dsection-title">Try it</h2>
  <p class="dsection-text">Read three NetCDF files as one table. Use a server, or query from Python with no server.</p>
</div>

<div class="dtry">
<input type="radio" name="dtry" id="dtry-srv" class="dtry-radio" checked>
<input type="radio" name="dtry" id="dtry-py" class="dtry-radio">
<div class="dtry-install">
<div class="dtry-intro">
  <p class="dtry-label"><span class="dtry-step">1</span> Install</p>
  <p class="dtry-text">Start a server on the files in <code>./datasets</code>. The query example uses its <a href="docs/2.1.0/connect/python">Python client</a>. Or install BeaconDB to query the files inside Python, with no server.</p>
  <p class="dtry-more"><a href="docs/2.1.0/quickstart">Full quick start →</a></p>
</div>
<div class="dtry-card">
<div class="dtry-tabs">
  <label for="dtry-srv">Server (Docker)</label>
  <label for="dtry-py">Python: BeaconDB (beta)</label>
</div>
<div class="dtry-panel dtry-panel-srv">

```bash
docker run -d -p 5001:5001 \
  -v ./datasets:/beacon/data/datasets \
  ghcr.io/maris-development/beacon:v2.1.0
```

</div>
<div class="dtry-panel dtry-panel-py">

```bash
pip install beacondb
```

</div>
</div>
</div>
<div class="dtry-query">
<p class="dtry-label"><span class="dtry-step">2</span> Query</p>
<div class="dtry-card">
<div class="dtry-tabs">
  <label for="dtry-srv">Server (Docker)</label>
  <label for="dtry-py">Python: BeaconDB (beta)</label>
</div>
<div class="dtry-run">
<div class="dtry-code">
<div class="dtry-panel dtry-panel-srv">

```python
from beacon_api import Client

client = Client("http://localhost:5001")
df = client.sql_query("""
    SELECT time, temperature, salinity
    FROM read_netcdf(['**/float_*.nc'])
    WHERE depth = 5
    ORDER BY time LIMIT 5
""").to_pandas_dataframe()
df
```

</div>
<div class="dtry-panel dtry-panel-py">

```python
import beacondb

con = beacondb.connect("example.db")
df = con.sql("""
    SELECT time, temperature, salinity
    FROM read_netcdf(['**/float_*.nc'])
    WHERE depth = 5
    ORDER BY time LIMIT 5
""").df()
df
```

</div>
</div>
<div class="dtry-result">
  <table class="dresult">
    <thead>
      <tr><th>time<span>datetime64[us]</span></th><th>temperature<span>float64</span></th><th>salinity<span>float64</span></th></tr>
    </thead>
    <tbody>
      <tr><td>2023-11-05 08:00:00</td><td>16.3</td><td class="is-null">NaN</td></tr>
      <tr><td>2024-03-02 14:00:00</td><td>9.1</td><td>35.1</td></tr>
      <tr><td>2024-03-14 10:00:00</td><td>8.4</td><td>34.6</td></tr>
      <tr><td>2024-06-11 13:15:00</td><td>12.8</td><td>35.0</td></tr>
      <tr><td>2024-06-20 09:30:00</td><td>15.2</td><td>34.5</td></tr>
    </tbody>
  </table>
  <p class="dresult-foot">df · 5 rows × 3 columns</p>
</div>
</div>
</div>
</div>
<p class="dtry-foot">Both give the same pandas DataFrame. The examples read the <a href="docs/2.1.0/sql/sample-data">sample data</a> in a <code>datasets</code> folder. Run the BeaconDB example in the folder that holds <code>datasets</code>. One glob reads the three NetCDF floats as one table, and Beacon decodes the CF time. One float has no salinity.</p>
</div>

<div class="dsection">
  <h2 class="dsection-title">Works with</h2>
  <p class="dsection-text">Beacon reads your files where they are. Query them from the tools you already use.</p>
</div>

<div class="dworks">
  <div class="dworks-group">
    <h3 class="dworks-title">File formats</h3>
    <div class="dworks-grid">
      <a class="dwork" href="docs/2.1.0/formats/netcdf"><span class="dwork-mark"><img src="/logos/netcdf.png" alt=""></span><span class="dwork-name">NetCDF</span><span class="dwork-tag">.nc</span></a>
      <a class="dwork" href="docs/2.1.0/formats/zarr"><span class="dwork-mark"><img src="/logos/zarr.svg" alt=""></span><span class="dwork-name">Zarr</span><span class="dwork-tag">zarr.json</span></a>
      <a class="dwork" href="docs/2.1.0/formats/hdf5"><span class="dwork-mark"><img src="/logos/hdf5.svg" alt=""></span><span class="dwork-name">HDF5</span><span class="dwork-tag">.h5</span></a>
      <a class="dwork" href="docs/2.1.0/formats/geotiff"><span class="dwork-mark"><img src="/logos/cog.png" alt=""></span><span class="dwork-name">GeoTIFF / COG</span><span class="dwork-tag">.tif</span></a>
      <a class="dwork" href="docs/2.1.0/formats/parquet"><span class="dwork-mark"><img src="/logos/apacheparquet.svg" alt=""></span><span class="dwork-name">Parquet</span><span class="dwork-tag">.parquet</span></a>
      <a class="dwork" href="docs/2.1.0/formats/geoparquet"><span class="dwork-mark"><img src="/logos/apacheparquet.svg" alt=""></span><span class="dwork-name">GeoParquet</span><span class="dwork-tag">.geoparquet</span></a>
      <a class="dwork" href="docs/2.1.0/formats/csv"><span class="dwork-mark">CS</span><span class="dwork-name">CSV / TSV</span><span class="dwork-tag">.csv</span></a>
      <a class="dwork" href="docs/2.1.0/formats/arrow"><span class="dwork-mark"><img src="/logos/arrow.svg" alt=""></span><span class="dwork-name">Arrow IPC</span><span class="dwork-tag">.arrow</span></a>
      <a class="dwork" href="docs/2.1.0/formats/odv"><span class="dwork-mark">OD</span><span class="dwork-name">ODV ASCII</span><span class="dwork-tag">.txt</span></a>
      <a class="dwork" href="docs/2.1.0/formats/delta-lake"><span class="dwork-mark"><img src="/logos/delta.svg" alt=""></span><span class="dwork-name">Delta Lake</span><span class="dwork-tag">table</span></a>
      <a class="dwork" href="docs/2.1.0/formats/iceberg"><span class="dwork-mark"><img src="/logos/iceberg.svg" alt=""></span><span class="dwork-name">Apache Iceberg</span><span class="dwork-tag">table</span></a>
    </div>
  </div>
  <div class="dworks-group">
    <h3 class="dworks-title">Storage and sources</h3>
    <div class="dworks-grid">
      <a class="dwork" href="docs/2.1.0/server/datasets"><span class="dwork-mark">FS</span><span class="dwork-name">Local disk</span><span class="dwork-tag">datasets/</span></a>
      <a class="dwork" href="docs/2.1.0/data-sources/object-storage"><span class="dwork-mark"><img src="/logos/amazons3.svg" alt=""></span><span class="dwork-name">S3 and compatible</span><span class="dwork-tag">s3://</span></a>
      <a class="dwork" href="docs/2.1.0/data-sources/object-storage#read-another-bucket"><span class="dwork-mark"><img src="/logos/googlecloudstorage.svg" alt=""></span><span class="dwork-name">Google Cloud Storage</span><span class="dwork-tag">gs://</span></a>
      <a class="dwork" href="docs/2.1.0/data-sources/object-storage#read-another-bucket"><span class="dwork-mark"><img src="/logos/azure-storage.svg" alt=""></span><span class="dwork-name">Azure Blob Storage</span><span class="dwork-tag">az://</span></a>
      <a class="dwork" href="docs/2.1.0/data-sources/sql-databases"><span class="dwork-mark"><img src="/logos/postgresql.svg" alt=""></span><span class="dwork-name">PostgreSQL and MySQL</span><span class="dwork-tag">federated</span></a>
      <a class="dwork" href="docs/2.1.0/data-sources/erddap"><span class="dwork-mark">ED</span><span class="dwork-name">ERDDAP</span><span class="dwork-tag">tabledap, beta</span></a>
      <a class="dwork" href="docs/2.1.0/data-sources/remote-tables"><span class="dwork-mark"><img src="/beacon-logo-small.png" alt=""></span><span class="dwork-name">Other Beacon servers</span><span class="dwork-tag">REMOTE, ATTACH</span></a>
    </div>
  </div>
  <div class="dworks-group">
    <h3 class="dworks-title">Clients</h3>
    <div class="dworks-grid">
      <a class="dwork" href="docs/2.1.0/connect/python"><span class="dwork-mark"><img src="/logos/python.svg" alt=""></span><span class="dwork-name">Python and pandas</span><span class="dwork-tag">beacon-api</span></a>
      <a class="dwork" href="docs/2.1.0/beacondb/"><span class="dwork-mark"><img src="/beacon-logo-small.png" alt=""></span><span class="dwork-name">BeaconDB</span><span class="dwork-tag">beacondb</span></a>
      <a class="dwork" href="docs/2.1.0/connect/typescript"><span class="dwork-mark"><img src="/logos/typescript.svg" alt=""></span><span class="dwork-name">TypeScript</span><span class="dwork-tag">npm</span></a>
      <a class="dwork" href="docs/2.1.0/connect/cli"><span class="dwork-mark"><img src="/logos/gnubash.svg" alt=""></span><span class="dwork-name">Terminal</span><span class="dwork-tag">beacon-datalake-cli</span></a>
      <a class="dwork" href="docs/2.1.0/connect/datagrip"><span class="dwork-mark"><img src="/logos/datagrip.svg" alt=""></span><span class="dwork-name">DataGrip and DBeaver</span><span class="dwork-tag">Flight SQL</span></a>
      <a class="dwork" href="docs/2.1.0/connect/python-adbc"><span class="dwork-mark"><img src="/logos/arrow.svg" alt=""></span><span class="dwork-name">ADBC</span><span class="dwork-tag">Flight SQL</span></a>
      <a class="dwork" href="docs/2.1.0/api/"><span class="dwork-mark"><img src="/logos/openapiinitiative.svg" alt=""></span><span class="dwork-name">HTTP API</span><span class="dwork-tag">POST /api/query</span></a>
      <a class="dwork" href="docs/2.1.0/connect/mcp"><span class="dwork-mark"><img src="/logos/modelcontextprotocol.svg" alt=""></span><span class="dwork-name">AI agents</span><span class="dwork-tag">MCP</span></a>
    </div>
  </div>
</div>

<div class="dsection">
  <h2 class="dsection-title">New in 2.1</h2>
  <p class="dsection-text">The <a href="docs/changelog/#v2-1-0">changelog</a> lists all the changes. Read <a href="docs/2.1.0/upgrade">Upgrade from 2.0.2</a> before you change the image tag.</p>
</div>

<div class="dtiles">
  <a class="dtile" href="docs/2.1.0/sql/create-function">
    <span class="dtile-title">SQL functions</span>
    <span class="dtile-text"><code>CREATE FUNCTION</code> saves an expression as a function.</span>
  </a>
  <a class="dtile" href="docs/2.1.0/data-sources/erddap">
    <span class="dtile-title">ERDDAP tables (beta)</span>
    <span class="dtile-text">Read an ERDDAP tabledap dataset as a table.</span>
  </a>
  <a class="dtile" href="docs/2.1.0/formats/netcdf-reference#ragged-files">
    <span class="dtile-title">Ragged NetCDF files</span>
    <span class="dtile-text">Read World Ocean Database files: one row for each level.</span>
  </a>
  <a class="dtile" href="docs/2.1.0/data-sources/object-storage">
    <span class="dtile-title">Tables over other buckets</span>
    <span class="dtile-text">Point a table at <code>s3://</code>, <code>gs://</code> or <code>az://</code>.</span>
  </a>
  <a class="dtile" href="docs/2.1.0/formats/netcdf-reference#netcdf-output-options">
    <span class="dtile-title">NetCDF output options</span>
    <span class="dtile-text">Compress each variable. Write attribute columns as attributes.</span>
  </a>
  <a class="dtile" href="docs/2.1.0/internals/file-statistics">
    <span class="dtile-title">File statistics per table</span>
    <span class="dtile-text">Skip the files of a table that cannot match the filter.</span>
  </a>
</div>

<p class="dversions">
  2.1.0 is the current release.
  The docs for <a href="docs/2.0.2/introduction">2.0.2</a> stay online.
</p>

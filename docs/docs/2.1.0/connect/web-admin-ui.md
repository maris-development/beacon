---
description: Beacon includes an admin web UI at /admin. It gives a query workbench and pages for tables, datasets, crawlers and external tables.
---

# Admin Web UI

Beacon includes an **admin web interface**. It is a query workbench and a data
lake admin console. The Beacon server and the official Docker image hold it. You
deploy nothing extra. The server serves the UI at **`/admin`**.

```
http://localhost:5001/admin
```

The [home page](/docs/2.1.0/api/#openapi-reference) of the server links to the UI. The link
appears only when the server serves the UI.

The UI is a React single-page application. It uses Vite, Tailwind CSS and
shadcn/ui. It reaches Beacon through the
[`@maris-development/beacon-client`](/docs/2.1.0/connect/typescript) TypeScript SDK
only.

## Log in

The UI is **for an admin only**. A login screen protects the whole application.
Sign in with the URL of the Beacon server. Also give the admin Basic auth
credentials of that server:

```bash
BEACON_ADMIN_USERNAME=beacon-admin
BEACON_ADMIN_PASSWORD=beacon-password
```

The UI checks the credentials with `GET /admin/api/admin/check`. It stores them in
the `localStorage` of the browser. It then sends them on every request.

## A gateway can sign you in

A gateway in front of Beacon can supply the credentials. nginx and oauth2-proxy
do this with an injected `Authorization` header. The UI then shows no login
screen.

On the first load the UI calls `GET /admin/api/admin/check` with no credentials.
Beacon answers `401` to a request without super-user credentials. A `200`
therefore proves that a gateway adds them. The UI starts a **proxy session**:

- It stores no credentials in the browser.
- It sends no `Authorization` header. The header of the gateway stays intact.
- The user menu shows `Proxy session`.

The check goes to the origin that serves the UI. It fails safe: `401`, `403` or a
network error gives the login screen.

**Sign out** stops the detection for that browser tab. A new tab starts a proxy
session again.

An example for nginx:

```nginx
location /admin/ {
    proxy_set_header Authorization "Basic YmVhY29uLWFkbWluOmJlYWNvbi1wYXNzd29yZA==";
    proxy_pass http://beacon:5001;
}
```

:::warning
That header makes every caller behind the gateway a super-user. It also replaces
the header that a browser sends, so the login screen accepts each password. Put
your own authentication in front of it.
:::

## Every call sits below `/admin`

The UI calls the [admin path alias](/docs/2.1.0/api/#admin-path-alias) of the
API. `/admin/api/query` runs the same handler as `/api/query`. Each request of the
UI therefore uses the same prefix that serves the UI.

Put your own security in front of `/api/*` with this. The UI keeps its function,
because it sends no request to `/api/*`. Give your proxy these rules:

- Keep your own rules on `/api/*`.
- Send `/admin` and each path below it to Beacon.

The alias needs the admin credentials, which the UI holds after the login.

:::warning
This login runs in the browser, over the HTTP Basic admin auth of Beacon. It
controls who uses the UI. It keeps no secret. Serve Beacon over HTTPS. Give
`/admin` only to operators that you trust.
:::

## Features

- **Query editor**: a workbench with a data panel for tables and columns. The
  panel has a search. It also has a Monaco SQL editor. Run a query with
  <kbd>⌘</kbd>/<kbd>Ctrl</kbd> + <kbd>Enter</kbd>. A tab can have more than one statement, with
  a `;` between them. **Run**, **Explain**, **Analyze** and **Download** use the
  statement at the cursor, and a bar on its left shows which one that is. To use only
  a part of the text, select it. The editor shows a results
  grid. While a query runs, the panel shows its time, the rows and bytes that it
  reads, and the speed. In the grid, a bar compares each number with the largest
  value of its column. A gray bar is a negative value. Click a header to sort.
  Click a cell to copy it, or use **Copy rows** to paste the rows into
  a spreadsheet. The grid loads at most 500 rows. If the result has more rows, a sort runs
  the query again and sorts all of them on the server.
  Use the filter button in a header to filter all rows on that column. This also runs
  the query again. **Open as query** puts the query with its filters in a new tab.
  **Download** uses the text in the editor, without this sort and these filters.
  Select **Chart** to see the loaded rows as a line, bar or scatter chart. The chart
  starts with columns that fit, and you can select other columns. It can show three
  number columns on one axis. **Y goes down** puts zero at the top, for a depth. If
  the query has more rows, **Load up to 10,000** runs it again for the chart. A bar
  chart shows at most 200 bars. Times are in UTC.
  You can download CSV or Parquet. **Explain** shows the logical plan.
  **Analyze** runs the query and shows the physical plan with its metrics. Each
  plan is a graph or a text tree. The graph goes from the sources on the left to
  the result on the right. Blocks show the stages: **Read**, **Network**,
  **Compute**, **Exchange** and **Output**. The link width shows the rows,
  and the bar in each card shows the share of the compute time. An orange
  card is a slow operator: it takes at least 25% of the compute time and at least
  1 ms. Click a card to
  see its details. You can also **save** a query in the browser and load it again.
  Each query tab keeps its own results. A query continues when you open another
  tab or page, and its tab shows that it runs. Close the tab to stop the query.
  A reload of the browser or a sign-out also stops the queries and removes the results.
  When a query fails, the editor underlines the word with the error. It does this for
  syntax errors and for unknown columns, tables and functions. Point at the word to
  read the error, or click **Go to line** below the error to go there.
  While you type, the editor suggests tables, columns, functions and keywords. It suggests
  the columns of the tables that the query names, so write the `FROM` part first. Type a
  part of a name to search, also in a table with more than 100,000 columns. To search for
  two words, type `temp_max`, or `"temp max"` with quotes. Names that you use often come
  first. Variables come before their attributes, such as `temperature.units`. Your browser
  keeps the names of your queries for this, and it does not send them to the server.
  After `JOIN ... ON`, the editor suggests full conditions, such as `s.station = c.station`.
  It uses the columns that have the same name and the same kind of type in both tables.
  After `GROUP BY`, it suggests the parts of the `SELECT` list that have no aggregate.
  Click **Format**, or press Shift + Alt + F, to give the SQL a clean layout. It changes
  the spaces, the line breaks and the case of keywords, and it keeps your comments.
  Each table in the list on the left has a menu (**⋯**). Use it to preview the rows,
  or to open or copy the create statement of the table. The statement opens in a new
  query tab and does not run. Secret values show as `'***'`. A table that a crawler
  made has no stored statement.
- **Tables**: browse the registered tables, their Arrow schemas and their
  configuration. Click **Add a description** to describe a table or a column. An
  empty text deletes the description. The page sends
  [`COMMENT ON`](/docs/2.1.0/sql/comment-on), so all clients can read the
  description. Click the name of a column to see its profile: the number of rows,
  the empty values, the range, the mean and an estimate of the distinct values.
  The profile reads the whole column, so it can take long on a large table. Click
  the name again to stop it. The **Definition** tab shows the create statement of
  the table. Register an
  [external table](/docs/2.1.0/data-sources/external-tables) over the
  files in the [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory). Drop a table with `DROP TABLE`. Beacon keeps the
  files.
- **Datasets**: explore the dataset files that Beacon finds. Inspect the schema of
  each file.
- **Crawlers**: list, [create, run and delete crawlers](/docs/2.1.0/server/crawlers).
- **Users and roles**: manage the
  [role-based access control](/docs/2.1.0/security/access-control). This covers
  users, roles and privileges.
- **Queries**: see the queries that run now and stop one. The **History** tab shows
  the finished queries with the user, the duration, the rows and the size. You can
  search and sort the list. Click a query to see its text, its files and its plan
  graph, or to open it in the editor. The **Failed** tab shows the queries of all
  users that ended with an error, with the full error text. A query that someone
  stops is on neither tab.
- **Server**: the **Dashboard** tab shows the number of queries, their duration and
  the rows that they read over time. It also lists the slowest queries. Select a
  period from 1 hour to 30 days. The dashboard contains only queries that
  completed, and it updates when you click the refresh button. The **System** tab
  shows the runtime information, the host resources and the available functions. The
  **Logs** tab shows the newest log lines since the start of the server. Select a level,
  or search for a text or a query ID. Click a line to see all its fields. The list
  updates each 2 seconds until you click **Pause**. See
  [Log files](../server/configuration.md#log-files) for the older lines.
- **Themes**: select Arctic, Lagoon, Aurora, Dune or Graphite in the sidebar, and the
  light, dark or system mode. The browser keeps your choice.

## Run it standalone

The included copy is enough for most deployments. You can also run the UI from
source, for development. The source lives in the `beacon-clients/` npm
workspace. It depends on the SDK. Build the SDK first:

```bash
# from beacon-clients/
npm install                       # installs the JS workspace (beacon-ts + beacon-web)
npm run build -w beacon-ts        # build the SDK so beacon-web can import it
npm run dev -w @beacon/web        # start the Vite dev server
```

Point the UI at any Beacon server. The default CORS policy lets the development
server call the API directly. The application source is in
[`beacon-clients/beacon-web`](https://github.com/maris-development/beacon/tree/main/beacon-clients/beacon-web).

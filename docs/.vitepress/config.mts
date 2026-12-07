import { defineConfig } from 'vitepress'
import { LATEST_VERSION, LATEST_ENTRY } from './theme/version.js'

const SITE_URL = 'https://maris-development.github.io/beacon/'
const OG_IMAGE = SITE_URL + 'og-image.png'
const DESCRIPTION =
  'Beacon is an open-source query engine for scientific data — query NetCDF, Zarr, Parquet, GeoTIFF, CSV, ODV and Arrow files in place over SQL and JSON APIs, on local storage or S3, with no download and no conversion.'

// Pages that are written but not released yet. They still build (so the team can
// review them via their direct URL), but they are kept out of the sidebar, the
// local search index, the sitemap, and search engines. To release one: delete it
// from this list, drop its `search: false` frontmatter, and add its sidebar entry.
const UNRELEASED_PAGES: string[] = []

const isUnreleased = (relativePath: string) =>
  UNRELEASED_PAGES.includes(relativePath)

// Keeps search results of the docs version in the current URL, or of LATEST_VERSION
// outside a version folder. Pages outside the version folders always match.
// VitePress sends this function to the browser as source text, without its closure,
// so the version is written into the source here.
const searchFilterSource = `
  const version = (path) => (path.match(/\\/docs\\/(\\d[^/]*)\\//) || [])[1]
  const current = version(window.location.pathname) || ${JSON.stringify(LATEST_VERSION)}
  const page = version(result.id)
  return page === undefined || page === current
`
const searchFilter = new Function('result', searchFilterSource) as (result: { id: string }) => boolean

const structuredData = [
  {
    '@context': 'https://schema.org',
    '@type': 'WebSite',
    name: 'Beacon',
    url: SITE_URL,
    description: DESCRIPTION
  },
  {
    '@context': 'https://schema.org',
    '@type': 'SoftwareApplication',
    name: 'Beacon',
    applicationCategory: 'DeveloperApplication',
    operatingSystem: 'Linux, macOS, Docker',
    description: DESCRIPTION,
    url: SITE_URL,
    license: 'https://www.gnu.org/licenses/agpl-3.0.html',
    offers: { '@type': 'Offer', price: '0', priceCurrency: 'USD' },
    sameAs: ['https://github.com/maris-development/beacon']
  }
]

// https://vitepress.dev/reference/site-config
export default defineConfig({
  markdown: {
    theme: {
      dark: 'github-dark-dimmed',
      light: 'github-light',
    }
  },
  head: [
    ['link', { rel: 'icon', href: '/beacon/favicon.ico' }],
    ['meta', { name: 'author', content: 'MARIS' }],
    ['meta', { property: 'og:type', content: 'website' }],
    ['meta', { property: 'og:site_name', content: 'Beacon' }],
    ['meta', { property: 'og:image', content: OG_IMAGE }],
    ['meta', { property: 'og:image:width', content: '1200' }],
    ['meta', { property: 'og:image:height', content: '630' }],
    ['meta', { property: 'og:image:alt', content: 'Beacon, a query engine for scientific data' }],
    ['meta', { name: 'twitter:card', content: 'summary_large_image' }],
    ['meta', { name: 'twitter:image', content: OG_IMAGE }],
    ['script', { type: 'application/ld+json' }, JSON.stringify(structuredData[0])],
    ['script', { type: 'application/ld+json' }, JSON.stringify(structuredData[1])],
  ],
  base: '/beacon/',
  // Fail the build on a dead link. Links to a server on the reader's own machine are correct.
  ignoreDeadLinks: [/^https?:\/\/localhost\b/],
  title: "Beacon",
  description: DESCRIPTION,
  lastUpdated: true,
  sitemap: {
    hostname: SITE_URL,
    transformItems: (items) =>
      items.filter(
        (item) => !UNRELEASED_PAGES.some((page) => item.url === page.replace(/\.md$/, '.html'))
      )
  },

  // No-JS fallback for the `/docs/latest` alias. The version comes from
  // theme/version.js, so bumping it there is the only edit needed.
  transformPageData(pageData) {
    if (pageData.relativePath === 'docs/latest/index.md') {
      const url = `/beacon/docs/${LATEST_VERSION}/${LATEST_ENTRY}`
      pageData.frontmatter.head ??= []
      pageData.frontmatter.head.push([
        'meta',
        { 'http-equiv': 'refresh', content: `0; url=${url}` }
      ])
    }
  },
  transformHead({ pageData }) {
    const path = pageData.relativePath
      .replace(/\.md$/, '.html')
      .replace(/(^|\/)index\.html$/, '$1')
    const url = SITE_URL + path
    const isHome =
      pageData.frontmatter?.layout === 'home' ||
      !pageData.title ||
      pageData.title === 'Beacon'
    const title = isHome
      ? 'Beacon — a query engine for scientific data'
      : `${pageData.title} | Beacon`
    const description =
      pageData.description || pageData.frontmatter?.description || DESCRIPTION
    const head: any[] = [
      ['link', { rel: 'canonical', href: url }],
      ['meta', { property: 'og:title', content: title }],
      ['meta', { property: 'og:description', content: description }],
      ['meta', { property: 'og:url', content: url }],
      ['meta', { name: 'twitter:title', content: title }],
      ['meta', { name: 'twitter:description', content: description }]
    ]
    if (isUnreleased(pageData.relativePath)) {
      head.push(['meta', { name: 'robots', content: 'noindex, nofollow' }])
    }
    return head
  },
  themeConfig: {
    search: {
      provider: 'local',
      options: {
        miniSearch: {
          searchOptions: { filter: searchFilter }
        }
      }
    },
    // https://vitepress.dev/reference/default-theme-config
    logo: '/beacon-logo-small.png',
    editLink: {
      pattern: 'https://github.com/maris-development/beacon/edit/main/docs/:path',
      text: 'Edit this page on GitHub'
    },
    nav: [
      {
        text: 'Why Beacon',
        link: '/why-beacon',
        activeMatch: '/why-beacon'
      },
      {
        text: 'Docs', items: [
          {
            text: '2.1.0 (latest)',
            link: '/docs/2.1.0/introduction',
            activeMatch: '/docs/2.1.0/'
          },
          {
            text: '2.0.2',
            link: '/docs/2.0.2/introduction',
            activeMatch: '/docs/2.0.2/'
          },
        ]
      },
      {
        text: 'Changelog',
        link: '/docs/changelog/',
        activeMatch: '/changelog'
      },
      {
        text: 'Available nodes',
        link: '/available-nodes/available-nodes',
        activeMatch: '/available-nodes/available-nodes'
      }
    ],

    sidebar: {
      '/docs/2.1.0/': [
        // Three layers: shared engine (Data, Scientific Data, SQL Reference), server, BeaconDB.
        {
          text: 'Get Started',
          items: [
            { text: 'Introduction', link: '/docs/2.1.0/introduction' },
            { text: 'Install', link: '/docs/2.1.0/install' },
            { text: 'Server or BeaconDB?', link: '/docs/2.1.0/server-or-beacondb' },
            {
              text: 'Quick Start: Server',
              link: '/docs/2.1.0/quickstart',
              collapsed: true,
              items: [
                { text: 'Deploy a server', link: '/docs/2.1.0/quickstart#deploy-a-server' },
                { text: 'Query a server', link: '/docs/2.1.0/quickstart#query-a-server' },
              ]
            },
            { text: 'Quick Start: BeaconDB', link: '/docs/2.1.0/beacondb/getting-started' },
            { text: 'Concepts', link: '/docs/2.1.0/concepts' },
            { text: 'Glossary', link: '/docs/2.1.0/glossary' },
            { text: 'FAQ', link: '/docs/2.1.0/faq' },
            { text: 'Upgrade from 2.0.2', link: '/docs/2.1.0/upgrade' },
          ]
        },
        {
          text: 'Guides',
          collapsed: false,
          items: [
            { text: 'Overview', link: '/docs/2.1.0/guides/' },
            { text: 'Query a File Collection', link: '/docs/2.1.0/guides/query-a-collection' },
            { text: 'Query Data on S3', link: '/docs/2.1.0/guides/query-s3' },
            { text: 'Export Query Results', link: '/docs/2.1.0/guides/export-results' },
            { text: 'Speed Up Slow Queries', link: '/docs/2.1.0/guides/speed-up-queries' },
            { text: 'Best Practices', link: '/docs/2.1.0/guides/best-practices' },
          ]
        },
        {
          text: 'Data',
          collapsed: false,
          items: [
            {
              text: 'Datasets & Formats',
              link: '/docs/2.1.0/server/datasets',
              collapsed: true,
              items: [
                { text: 'All formats', link: '/docs/2.1.0/formats/' },
                {
                  text: 'Table files',
                  collapsed: false,
                  items: [
                    { text: 'Parquet', link: '/docs/2.1.0/formats/parquet' },
                    { text: 'GeoParquet', link: '/docs/2.1.0/formats/geoparquet', collapsed: true, items: [{ text: 'Reference', link: '/docs/2.1.0/formats/geoparquet-reference' }] },
                    { text: 'CSV / TSV', link: '/docs/2.1.0/formats/csv' },
                    { text: 'Arrow IPC', link: '/docs/2.1.0/formats/arrow' },
                    { text: 'ODV ASCII', link: '/docs/2.1.0/formats/odv' },
                  ]
                },
                {
                  text: 'Array files',
                  collapsed: false,
                  items: [
                    { text: 'NetCDF', link: '/docs/2.1.0/formats/netcdf', collapsed: true, items: [{ text: 'Reference', link: '/docs/2.1.0/formats/netcdf-reference' }] },
                    { text: 'HDF5', link: '/docs/2.1.0/formats/hdf5', collapsed: true, items: [{ text: 'Reference', link: '/docs/2.1.0/formats/hdf5-reference' }] },
                    { text: 'Zarr', link: '/docs/2.1.0/formats/zarr', collapsed: true, items: [{ text: 'Reference', link: '/docs/2.1.0/formats/zarr-reference' }] },
                    { text: 'GeoTIFF / COG', link: '/docs/2.1.0/formats/geotiff', collapsed: true, items: [{ text: 'Reference', link: '/docs/2.1.0/formats/geotiff-reference' }] },
                  ]
                },
                {
                  text: 'Versioned tables',
                  collapsed: false,
                  items: [
                    { text: 'Delta Lake', link: '/docs/2.1.0/formats/delta-lake', collapsed: true, items: [{ text: 'Reference', link: '/docs/2.1.0/formats/delta-lake-reference' }] },
                    { text: 'Apache Iceberg', link: '/docs/2.1.0/formats/iceberg', collapsed: true, items: [{ text: 'Reference', link: '/docs/2.1.0/formats/iceberg-reference' }] },
                    { text: 'Icechunk', link: '/docs/2.1.0/formats/icechunk', collapsed: true, items: [{ text: 'Reference', link: '/docs/2.1.0/formats/icechunk-reference' }] },
                  ]
                },
                { text: 'Inspect a schema', link: '/docs/2.1.0/formats/inspect-a-schema' },
              ]
            },
            {
              text: 'Tables & Views',
              link: '/docs/2.1.0/data-sources/',
              collapsed: true,
              items: [
                { text: 'External Tables', link: '/docs/2.1.0/data-sources/external-tables' },
                { text: 'Managed Tables', link: '/docs/2.1.0/sql/managed-tables' },
                { text: 'Views', link: '/docs/2.1.0/server/view' },
                { text: 'Materialized Views', link: '/docs/2.1.0/sql/create-materialized-view' },
                { text: 'Crawlers', link: '/docs/2.1.0/server/crawlers' },
                { text: 'Comments', link: '/docs/2.1.0/sql/comment-on' },
              ]
            },
            {
              text: 'Other Sources',
              collapsed: true,
              items: [
                { text: 'Object Storage (S3)', link: '/docs/2.1.0/data-sources/object-storage' },
                { text: 'SQL Databases', link: '/docs/2.1.0/data-sources/sql-databases' },
                { text: 'Remote Tables', link: '/docs/2.1.0/data-sources/remote-tables' },
                { text: 'ERDDAP', link: '/docs/2.1.0/data-sources/erddap' },
                { text: 'ATTACH another server', link: '/docs/2.1.0/data-sources/attach' },
                { text: 'Secrets', link: '/docs/2.1.0/sql/secrets' },
              ]
            },
          ]
        },
        {
          text: 'Scientific Data',
          collapsed: true,
          items: [
            { text: 'How It Works', link: '/docs/2.1.0/how-it-works' },
            { text: 'Arrays to tables', link: '/docs/2.1.0/arrays-to-tables' },
            { text: 'CF decoding', link: '/docs/2.1.0/cf-decoding' },
            { text: 'Coming from xarray', link: '/docs/2.1.0/coming-from-xarray' },
            { text: 'Coming from ERDDAP', link: '/docs/2.1.0/coming-from-erddap' },
          ]
        },
        {
          text: 'SQL Reference',
          collapsed: true,
          items: [
            { text: 'Overview', link: '/docs/2.1.0/sql/' },
            { text: 'Identifiers & Case', link: '/docs/2.1.0/sql/identifiers' },
            { text: 'Paths & Globs', link: '/docs/2.1.0/sql/paths-and-globs' },
            { text: 'Sample Data', link: '/docs/2.1.0/sql/sample-data' },
            {
              text: 'Query Syntax',
              collapsed: false,
              items: [
                { text: 'SELECT', link: '/docs/2.1.0/sql/select' },
                { text: 'JOIN', link: '/docs/2.1.0/sql/join' },
                { text: 'WHERE', link: '/docs/2.1.0/sql/where' },
                { text: 'GROUP BY', link: '/docs/2.1.0/sql/group-by' },
                { text: 'UNION BY NAME', link: '/docs/2.1.0/sql/union-by-name' },
              ]
            },
            {
              text: 'Statements',
              collapsed: false,
              items: [
                { text: 'ATTACH & Remote Tables', link: '/docs/2.1.0/sql/remote-tables' },
                { text: 'COMMENT ON', link: '/docs/2.1.0/sql/comment-on' },
                { text: 'COPY TO', link: '/docs/2.1.0/sql/copy-to' },
                { text: 'CREATE EXTERNAL TABLE', link: '/docs/2.1.0/sql/create-external-table' },
                { text: 'CREATE FUNCTION', link: '/docs/2.1.0/sql/create-function' },
                { text: 'CREATE MATERIALIZED VIEW', link: '/docs/2.1.0/sql/create-materialized-view' },
                { text: 'CREATE SECRET', link: '/docs/2.1.0/sql/secrets' },
                { text: 'CREATE TABLE', link: '/docs/2.1.0/sql/managed-tables' },
                { text: 'CREATE VIEW', link: '/docs/2.1.0/sql/create-view' },
                { text: 'INSTALL (Plugins, beta)', link: '/docs/2.1.0/sql/plugins' },
                { text: 'SUMMARIZE', link: '/docs/2.1.0/sql/summarize' },
              ]
            },
            { text: 'Table Functions', link: '/docs/2.1.0/sql/table-functions' },
            { text: 'Introspection', link: '/docs/2.1.0/sql/table-functions-utility' },
            { text: 'Function Reference', link: '/docs/2.1.0/sql/function-reference' },
            { text: 'Spatial Functions', link: '/docs/2.1.0/sql/spatial-functions' },
          ]
        },
        {
          text: 'Beacon Server',
          collapsed: false,
          items: [
            {
              text: 'Deploy',
              link: '/docs/2.1.0/getting-started',
              collapsed: true,
              items: [
                { text: 'Docker', link: '/docs/2.1.0/getting-started#quick-start' },
                { text: 'Local', link: '/docs/2.1.0/getting-started#local' },
                { text: 'S3 / Object Storage', link: '/docs/2.1.0/getting-started#s3-compatible-object-storage' },
                { text: 'Kubernetes', link: '/docs/2.1.0/getting-started#kubernetes' },
              ]
            },
            { text: 'Configuration', link: '/docs/2.1.0/server/configuration' },
            { text: 'Server Setup', link: '/docs/2.1.0/server/' },
            { text: 'Access Control', link: '/docs/2.1.0/security/access-control' },
            {
              text: 'Performance Tuning',
              link: '/docs/2.1.0/server/performance-tuning',
              collapsed: true,
              items: [
                { text: 'Query engine', link: '/docs/2.1.0/server/performance-tuning#beacon-query-engine-settings' },
                { text: 'File statistics', link: '/docs/2.1.0/internals/file-statistics' },
                { text: 'NetCDF and HDF5', link: '/docs/2.1.0/server/performance-tuning#netcdf-and-hdf5-reader' },
                { text: 'Zarr', link: '/docs/2.1.0/server/performance-tuning#zarr-predicate-pushdown' },
              ]
            },
            { text: 'Storage internals', link: '/docs/2.1.0/internals/storage' },
            { text: 'Troubleshooting', link: '/docs/2.1.0/troubleshooting' },
            {
              text: 'Plugins (beta)',
              link: '/docs/2.1.0/server/plugins',
              collapsed: true,
              items: [
                { text: 'Write a Plugin', link: '/docs/2.1.0/guides/write-a-plugin' },
              ]
            },
            {
              text: 'REST API',
              link: '/docs/2.1.0/api/',
              collapsed: true,
              items: [
                { text: 'Querying', link: '/docs/2.1.0/api/querying/' },
                { text: 'SQL Queries', link: '/docs/2.1.0/api/querying/sql' },
                { text: 'JSON Queries', link: '/docs/2.1.0/api/querying/json' },
                { text: 'Examples', link: '/docs/2.1.0/api/querying/examples' },
                { text: 'Exploring the catalog', link: '/docs/2.1.0/api/exploring-data' },
              ]
            },
            {
              text: 'Connect',
              collapsed: true,
              items: [
                { text: 'Python SDK', link: '/docs/2.1.0/connect/python' },
                { text: 'TypeScript SDK', link: '/docs/2.1.0/connect/typescript' },
                { text: 'CLI', link: '/docs/2.1.0/connect/cli' },
                { text: 'Web Admin UI', link: '/docs/2.1.0/connect/web-admin-ui' },
                { text: 'DataGrip / JDBC', link: '/docs/2.1.0/connect/datagrip' },
                { text: 'Python ADBC', link: '/docs/2.1.0/connect/python-adbc' },
              ]
            },
            { text: 'MCP Server (beta)', link: '/docs/2.1.0/connect/mcp' },
          ]
        },
        {
          text: 'BeaconDB (beta)',
          collapsed: true,
          items: [
            { text: 'Overview', link: '/docs/2.1.0/beacondb/' },
            { text: 'Getting started', link: '/docs/2.1.0/beacondb/getting-started' },
            { text: 'Querying', link: '/docs/2.1.0/beacondb/querying' },
            { text: 'Bring data in', link: '/docs/2.1.0/beacondb/data-in' },
            { text: 'Read from S3', link: '/docs/2.1.0/beacondb/s3' },
            { text: 'Remote catalogs', link: '/docs/2.1.0/beacondb/remote-catalogs' },
            { text: 'Secrets', link: '/docs/2.1.0/beacondb/secrets' },
            { text: 'SQLAlchemy', link: '/docs/2.1.0/beacondb/sqlalchemy' },
            { text: 'API reference', link: '/docs/2.1.0/beacondb/api-reference' },
            { text: 'Building from source', link: '/docs/2.1.0/beacondb/building' },
          ]
        },
      ],
      '/docs/2.0.2/': [
        {
          text: 'Overview',
          items: [
            { text: 'Introduction', link: '/docs/2.0.2/introduction' },
            {
              text: 'Quick Start',
              link: '/docs/2.0.2/quickstart',
              collapsed: true,
              items: [
                { text: 'Deploy a server', link: '/docs/2.0.2/quickstart#deploy-a-server' },
                { text: 'Query a server', link: '/docs/2.0.2/quickstart#query-a-server' },
              ]
            },
            { text: 'Concepts', link: '/docs/2.0.2/concepts' },
            { text: 'FAQ', link: '/docs/2.0.2/faq' },
          ]
        },
        {
          text: 'Deploy & Operate',
          collapsed: false,
          items: [
            {
              text: 'Getting Started',
              link: '/docs/2.0.2/getting-started',
              collapsed: true,
              items: [
                { text: 'Quick Start', link: '/docs/2.0.2/getting-started#quick-start' },
                { text: 'Local', link: '/docs/2.0.2/getting-started#local' },
                { text: 'S3 / Object Storage', link: '/docs/2.0.2/getting-started#s3-compatible-object-storage' },
              ]
            },
            { text: 'Configuration', link: '/docs/2.0.2/server/configuration' },
            { text: 'Access Control', link: '/docs/2.0.2/security/access-control' },
            {
              text: 'Performance Tuning',
              link: '/docs/2.0.2/server/performance-tuning',
              collapsed: true,
              items: [
                { text: 'Query engine', link: '/docs/2.0.2/server/performance-tuning#beacon-query-engine-settings' },
                { text: 'File statistics', link: '/docs/2.0.2/internals/file-statistics' },
                { text: 'NetCDF', link: '/docs/2.0.2/server/performance-tuning#netcdf-tuning' },
                { text: 'HDF5', link: '/docs/2.0.2/server/performance-tuning#hdf5-pure-rust-reader' },
                { text: 'Zarr', link: '/docs/2.0.2/server/performance-tuning#zarr-predicate-pushdown' },
                { text: 'Atlas', link: '/docs/2.0.2/server/performance-tuning#atlas-tuning' },
              ]
            },
            { text: 'Storage internals', link: '/docs/2.0.2/internals/storage' },
            { text: 'Troubleshooting', link: '/docs/2.0.2/troubleshooting' },
          ]
        },
        {
          text: 'Server Setup',
          collapsed: false,
          items: [
            { text: 'Overview', link: '/docs/2.0.2/server/' },
            {
              text: 'Datasets & Formats',
              link: '/docs/2.0.2/server/datasets',
              collapsed: true,
              items: [
                { text: 'All formats', link: '/docs/2.0.2/formats/' },
                { text: 'Inspect a schema', link: '/docs/2.0.2/formats/inspect-a-schema' },
                { text: 'Parquet', link: '/docs/2.0.2/formats/parquet' },
                { text: 'GeoParquet', link: '/docs/2.0.2/formats/geoparquet' },
                { text: 'CSV / TSV', link: '/docs/2.0.2/formats/csv' },
                { text: 'Arrow IPC', link: '/docs/2.0.2/formats/arrow' },
                { text: 'NetCDF', link: '/docs/2.0.2/formats/netcdf' },
                { text: 'HDF5', link: '/docs/2.0.2/formats/hdf5' },
                { text: 'Zarr', link: '/docs/2.0.2/formats/zarr' },
                { text: 'Atlas', link: '/docs/2.0.2/formats/atlas' },
                { text: 'GeoTIFF / COG', link: '/docs/2.0.2/formats/geotiff' },
                { text: 'BBF', link: '/docs/2.0.2/formats/bbf' },
                { text: 'Delta Lake', link: '/docs/2.0.2/formats/delta-lake' },
                { text: 'Apache Iceberg', link: '/docs/2.0.2/formats/iceberg' },
                { text: 'Icechunk', link: '/docs/2.0.2/formats/icechunk' },
                { text: 'ODV ASCII', link: '/docs/2.0.2/formats/odv' },
              ]
            },
            {
              text: 'Tables & Views',
              link: '/docs/2.0.2/data-sources/',
              collapsed: true,
              items: [
                { text: 'External Tables', link: '/docs/2.0.2/data-sources/external-tables' },
                { text: 'Managed Tables', link: '/docs/2.0.2/sql/managed-tables' },
                { text: 'Views', link: '/docs/2.0.2/server/view' },
                { text: 'Materialized Views', link: '/docs/2.0.2/sql/create-materialized-view' },
                { text: 'Crawlers', link: '/docs/2.0.2/server/crawlers' },
                { text: 'Comments', link: '/docs/2.0.2/sql/comment-on' },
              ]
            },
            {
              text: 'Other Sources',
              collapsed: true,
              items: [
                { text: 'Object Storage (S3)', link: '/docs/2.0.2/data-sources/object-storage' },
                { text: 'SQL Databases', link: '/docs/2.0.2/data-sources/sql-databases' },
                { text: 'Remote Tables', link: '/docs/2.0.2/data-sources/remote-tables' },
                { text: 'ATTACH another server', link: '/docs/2.0.2/data-sources/attach' },
                { text: 'Secrets', link: '/docs/2.0.2/sql/secrets' },
              ]
            },
          ]
        },
        {
          text: 'SQL Reference',
          collapsed: true,
          items: [
            { text: 'Overview', link: '/docs/2.0.2/sql/' },
            { text: 'Identifiers & Case', link: '/docs/2.0.2/sql/identifiers' },
            { text: 'SELECT', link: '/docs/2.0.2/sql/select' },
            { text: 'WHERE', link: '/docs/2.0.2/sql/where' },
            { text: 'GROUP BY', link: '/docs/2.0.2/sql/group-by' },
            { text: 'JOIN', link: '/docs/2.0.2/sql/join' },
            { text: 'UNION BY NAME', link: '/docs/2.0.2/sql/union-by-name' },
            { text: 'CREATE TABLE', link: '/docs/2.0.2/sql/managed-tables' },
            { text: 'CREATE EXTERNAL TABLE', link: '/docs/2.0.2/sql/create-external-table' },
            { text: 'CREATE VIEW', link: '/docs/2.0.2/sql/create-view' },
            { text: 'CREATE MATERIALIZED VIEW', link: '/docs/2.0.2/sql/create-materialized-view' },
            { text: 'COMMENT ON', link: '/docs/2.0.2/sql/comment-on' },
            { text: 'Remote Tables & ATTACH', link: '/docs/2.0.2/sql/remote-tables' },
            { text: 'CREATE SECRET', link: '/docs/2.0.2/sql/secrets' },
            { text: 'SUMMARIZE', link: '/docs/2.0.2/sql/summarize' },
            { text: 'Table Functions', link: '/docs/2.0.2/sql/table-functions' },
            { text: 'Introspection', link: '/docs/2.0.2/sql/table-functions-utility' },
            { text: 'Function Reference', link: '/docs/2.0.2/sql/function-reference' },
            { text: 'Spatial Functions', link: '/docs/2.0.2/sql/spatial-functions' },
          ]
        },
        {
          text: 'REST API',
          collapsed: true,
          items: [
            { text: 'Overview', link: '/docs/2.0.2/api/' },
            { text: 'Querying', link: '/docs/2.0.2/api/querying/' },
            { text: 'SQL Queries', link: '/docs/2.0.2/api/querying/sql' },
            { text: 'JSON Queries', link: '/docs/2.0.2/api/querying/json' },
            { text: 'Examples', link: '/docs/2.0.2/api/querying/examples' },
            { text: 'Exploring the catalog', link: '/docs/2.0.2/api/exploring-data' },
          ]
        },
        {
          text: 'Connect',
          collapsed: true,
          items: [
            { text: 'Python SDK', link: '/docs/2.0.2/connect/python' },
            { text: 'TypeScript SDK', link: '/docs/2.0.2/connect/typescript' },
            { text: 'CLI', link: '/docs/2.0.2/connect/cli' },
            { text: 'Web Admin UI', link: '/docs/2.0.2/connect/web-admin-ui' },
            { text: 'DataGrip / JDBC', link: '/docs/2.0.2/connect/datagrip' },
            { text: 'Python ADBC', link: '/docs/2.0.2/connect/python-adbc' },
          ]
        },
        {
          text: 'Scientific Data',
          collapsed: true,
          items: [
            { text: 'How It Works', link: '/docs/2.0.2/how-it-works' },
            { text: 'Arrays to tables', link: '/docs/2.0.2/arrays-to-tables' },
            { text: 'CF decoding', link: '/docs/2.0.2/cf-decoding' },
            { text: 'Coming from xarray', link: '/docs/2.0.2/coming-from-xarray' },
            {
              text: 'Guides',
              link: '/docs/2.0.2/guides/',
              collapsed: true,
              items: [
                { text: 'Query a File Collection', link: '/docs/2.0.2/guides/query-a-collection' },
                { text: 'Query Data on S3', link: '/docs/2.0.2/guides/query-s3' },
                { text: 'Export Query Results', link: '/docs/2.0.2/guides/export-results' },
                { text: 'Speed Up Slow Queries', link: '/docs/2.0.2/guides/speed-up-queries' },
              ]
            },
          ]
        },
      ],
      '/available-nodes/': [
        {
          text: 'Euro-Argo',
          link: '/available-nodes/available-nodes#euro-argo',
        },
        {
          text: 'World Ocean Database',
          link: '/available-nodes/available-nodes#world-ocean-database',
        },
        {
          text: 'CMEMS CORA',
          link: '/available-nodes/available-nodes#cora-profiles-time-series',
        },
        {
          text: 'Access token',
          link: '/available-nodes/available-nodes#obtain-personal-access-token',
        }
      ],
      '/docs/changelog': [
        {
          text: 'Release Posts',
          items: [
            {
              text: 'What\'s new in 1.8.0',
              link: '/docs/changelog/release-1.8.0'
            },
            {
              text: 'What\'s new in 1.7.0',
              link: '/docs/changelog/release-1.7.0'
            },
            {
              text: 'What\'s new in 1.6.0',
              link: '/docs/changelog/release-1.6.0'
            },
          ]
        },
        {
          text: 'Changelog',
          items: [
            { text: '2.1.0', link: '/docs/changelog/#v2-1-0' },
            { text: '2.0.2', link: '/docs/changelog/#v2-0-2' },
            { text: '2.0.1', link: '/docs/changelog/#v2-0-1' },
            { text: '2.0.0', link: '/docs/changelog/#v2-0-0' },
            { text: '1.8.0', link: '/docs/changelog/#v1-8-0' },
            { text: '1.7.3', link: '/docs/changelog/#v1-7-3' },
            { text: '1.7.2', link: '/docs/changelog/#v1-7-2' },
            { text: '1.7.1', link: '/docs/changelog/#v1-7-1' },
            { text: '1.7.0', link: '/docs/changelog/#v1-7-0' },
            { text: '1.6.1', link: '/docs/changelog/#v1-6-1' },
            { text: '1.6.0', link: '/docs/changelog/#v1-6-0' },
            { text: '1.5.4', link: '/docs/changelog/#v1-5-4' },
            { text: '1.2.0', link: '/docs/changelog/#v1-2-0' },
            { text: '1.0.1', link: '/docs/changelog/#v1-0-1' },
          ]
        },
        {
          text: 'Blue Cloud Changelog',
          items: [
            {
              text: '23-05-2025 (latest)',
              link: '/docs/changelog/blue-cloud'
            },
          ]
        },
      ]
    },
    socialLinks: [
      { icon: 'slack', link: 'https://join.slack.com/t/beacontechnic-wwa5548/shared_invite/zt-2dp1vv56r-tj_KFac0sAKNuAgUKPPDRg' },
      { icon: 'github', link: 'https://github.com/maris-development/beacon' },
    ],
    editLink: {
      pattern: 'https://github.com/maris-development/beacon/edit/main/docs/:path',
      text: 'Edit this page on GitHub'
    }
    // No `footer` here: theme/components/BeaconFooter.vue renders the footer on every page.
  }
})

<script setup>
import { withBase } from 'vitepress'
import { useSidebar } from 'vitepress/theme'
import { LATEST_VERSION } from '../version.js'

// The default footer hides on pages with a sidebar. This footer shows on every page.
const { hasSidebar } = useSidebar()
const doc = (path) => withBase(`/docs/${LATEST_VERSION}/${path}`)
const GITHUB = 'https://github.com/maris-development/beacon'

const columns = [
  {
    title: 'Documentation',
    links: [
      { text: 'Introduction', href: doc('introduction') },
      { text: 'Install', href: doc('install') },
      { text: 'Quick start', href: doc('quickstart') },
      { text: 'SQL reference', href: doc('sql/') },
      { text: 'File formats', href: doc('formats/') },
      { text: 'Troubleshooting', href: doc('troubleshooting') }
    ]
  },
  {
    title: 'Connect',
    links: [
      { text: 'Python', href: doc('connect/python') },
      { text: 'BeaconDB for Python', href: doc('beacondb/') },
      { text: 'TypeScript', href: doc('connect/typescript') },
      { text: 'Terminal', href: doc('connect/cli') },
      { text: 'HTTP API', href: doc('api/') },
      { text: 'MCP for AI agents', href: doc('connect/mcp') }
    ]
  },
  {
    title: 'Resources',
    links: [
      { text: 'Public servers', href: withBase('/available-nodes/available-nodes') },
      { text: 'Changelog', href: withBase('/docs/changelog/') },
      { text: 'Docs for 2.0.2', href: withBase('/docs/2.0.2/introduction') },
      { text: 'Plugin template', href: 'https://github.com/maris-development/beacon-plugin-template' },
      { text: 'Example setups', href: 'https://github.com/maris-development/beacon-example' },
      { text: 'llms.txt', href: withBase('/llms.txt') }
    ]
  },
  {
    title: 'Community',
    links: [
      { text: 'GitHub', href: GITHUB },
      { text: 'Report an issue', href: `${GITHUB}/issues` },
      { text: 'Releases', href: `${GITHUB}/releases` },
      { text: 'Slack', href: 'https://join.slack.com/t/beacontechnic-wwa5548/shared_invite/zt-2dp1vv56r-tj_KFac0sAKNuAgUKPPDRg' }
    ]
  }
]

const isExternal = (href) => /^https?:/.test(href)
</script>

<template>
  <footer class="bfooter" :class="{ 'has-sidebar': hasSidebar }">
    <div class="bfooter-inner">
      <div class="bfooter-brand">
        <a :href="withBase('/')" class="bfooter-logo">
          <img :src="withBase('/beacon-logo-small.png')" alt="" width="28" height="28" />
          <span>Beacon</span>
        </a>
        <p>A query engine for scientific data. Built in Rust on Apache Arrow and DataFusion.</p>
      </div>
      <nav v-for="col in columns" :key="col.title" class="bfooter-col" :aria-label="col.title">
        <p class="bfooter-title">{{ col.title }}</p>
        <ul>
          <li v-for="link in col.links" :key="link.text">
            <a
              :href="link.href"
              :target="isExternal(link.href) ? '_blank' : undefined"
              :rel="isExternal(link.href) ? 'noreferrer' : undefined"
            >{{ link.text }}</a>
          </li>
        </ul>
      </nav>
    </div>
    <div class="bfooter-legal">
      <span>Released under the AGPL-3.0 License. The clients use Apache-2.0.</span>
      <span>Copyright © MARIS &amp; the Beacon contributors</span>
    </div>
  </footer>
</template>

<style scoped>
.bfooter {
  position: relative;
  z-index: var(--vp-z-index-footer);
  border-top: 1px solid var(--vp-c-divider);
  background: var(--vp-c-bg-alt);
  padding: 48px 24px 24px;
}

.bfooter-inner {
  display: grid;
  grid-template-columns: minmax(0, 1.4fr) repeat(4, minmax(0, 1fr));
  gap: 32px;
  max-width: 1152px;
  margin: 0 auto;
}

.bfooter-brand p {
  margin: 12px 0 0;
  max-width: 18rem;
  color: var(--vp-c-text-2);
  font-size: 0.875rem;
  line-height: 1.55;
}

.bfooter-logo {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  color: var(--vp-c-text-1);
  font-size: 1.05rem;
  font-weight: 600;
}

.bfooter-title {
  margin: 0 0 12px;
  color: var(--vp-c-text-1);
  font-size: 0.875rem;
  font-weight: 600;
}

.bfooter-col ul {
  margin: 0;
  padding: 0;
  list-style: none;
}

.bfooter-col li + li {
  margin-top: 8px;
}

.bfooter-col a {
  color: var(--vp-c-text-2);
  font-size: 0.875rem;
  transition: color 0.25s;
}

.bfooter-col a:hover {
  color: var(--vp-c-brand-1);
}

.bfooter-legal {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  gap: 8px 24px;
  max-width: 1152px;
  margin: 40px auto 0;
  border-top: 1px solid var(--vp-c-divider);
  padding-top: 20px;
  color: var(--vp-c-text-3);
  font-size: 0.8rem;
}

@media (max-width: 959px) {
  .bfooter-inner {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
  .bfooter-brand {
    grid-column: 1 / -1;
  }
}

/* The sidebar is fixed on wide screens. Keep the footer to the right of it, like the content. */
@media (min-width: 960px) {
  .bfooter.has-sidebar {
    padding-left: calc(var(--vp-sidebar-width) + 32px);
  }
  .bfooter.has-sidebar .bfooter-inner {
    grid-template-columns: repeat(4, minmax(0, 1fr));
  }
  .bfooter.has-sidebar .bfooter-brand {
    display: none;
  }
}

@media (min-width: 1440px) {
  .bfooter.has-sidebar {
    padding-left: calc((100vw - var(--vp-layout-max-width)) / 2 + var(--vp-sidebar-width) + 32px);
  }
}
</style>

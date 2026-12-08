<script setup>
import { ref, onMounted, onBeforeUnmount } from 'vue'

// A network of nodes and links behind the home hero, in the style of beacon-datalake.org.
// It is drawn at the real size of the hero from a fixed seed, so it looks the same on every visit.
// Positions are measured from the centre, so a wider window shows more network, not a stretched one.
const SEED = 20251
const CELL = 125
const LINK_MAX = 230
const PULSES = 7

const root = ref(null)
const size = ref({ w: 0, h: 0 })
const nodes = ref([])
const links = ref([])
const pulses = ref([])

function rng(seed) {
  let a = seed >>> 0
  return () => {
    a = (a + 0x6d2b79f5) >>> 0
    let t = a
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

// One random value for each grid cell, so the node in a cell does not move when the width changes.
function cellRandom(i, j, k) {
  return rng(SEED + i * 7919 + j * 104729 + k * 15485863)()
}

function draw() {
  const el = root.value
  if (!el) return
  const w = Math.ceil(el.clientWidth), h = Math.ceil(el.clientHeight)
  if (!w || !h) return
  const cx = w / 2
  const cols = Math.ceil(cx / CELL) + 1
  const rows = Math.ceil(h / CELL) + 1
  const list = []
  for (let j = 0; j < rows; j++) {
    for (let i = -cols; i < cols; i++) {
      const x = cx + (i + 0.15 + 0.7 * cellRandom(i, j, 1)) * CELL
      const y = (j + 0.15 + 0.7 * cellRandom(i, j, 2)) * CELL
      if (x < -40 || x > w + 40 || y > h + 40) continue
      // Fewer nodes near the centre, where the title and the search box are.
      const dx = (x - cx) / (w * 0.26), dy = (y - h * 0.5) / (h * 0.42)
      const keep = dx * dx + dy * dy < 1 ? 0.1 : 0.8
      if (cellRandom(i, j, 3) > keep) continue
      const kind = cellRandom(i, j, 4)
      list.push({
        x, y,
        r: 2.5 + 2 * cellRandom(i, j, 5),
        tone: kind < 0.3 ? 'accent' : kind < 0.75 ? 'brand' : 'deep',
        halo: kind < 0.1
      })
    }
  }
  // Each node links to its two nearest neighbours that are close enough.
  const seen = new Set()
  const edges = []
  list.forEach((a, ia) => {
    list
      .map((b, ib) => ({ ib, d: Math.hypot(a.x - b.x, a.y - b.y) }))
      .filter((o) => o.ib !== ia && o.d < LINK_MAX)
      .sort((p, q) => p.d - q.d)
      .slice(0, 2)
      .forEach(({ ib }) => {
        const key = ia < ib ? `${ia}-${ib}` : `${ib}-${ia}`
        if (seen.has(key)) return
        seen.add(key)
        edges.push({ a: list[ia], b: list[ib] })
      })
  })
  // A few pulses travel along the longest links, like data that moves between servers.
  const rand = rng(SEED + 99)
  const pick = [...edges].sort((p, q) => Math.hypot(q.a.x - q.b.x, q.a.y - q.b.y) - Math.hypot(p.a.x - p.b.x, p.a.y - p.b.y))
  pulses.value = pick.slice(0, PULSES * 3).filter((_, i) => i % 3 === 0).map((e, i) => ({
    path: `M${e.a.x.toFixed(1)} ${e.a.y.toFixed(1)}L${e.b.x.toFixed(1)} ${e.b.y.toFixed(1)}`,
    dur: `${(5 + rand() * 4).toFixed(1)}s`,
    begin: `${(i * 1.3 + rand()).toFixed(1)}s`
  }))
  size.value = { w, h }
  nodes.value = list
  links.value = edges
}

let observer
let timer
onMounted(() => {
  draw()
  observer = new ResizeObserver(() => {
    clearTimeout(timer)
    timer = setTimeout(draw, 120)
  })
  observer.observe(root.value)
})
onBeforeUnmount(() => {
  observer?.disconnect()
  clearTimeout(timer)
})
</script>

<template>
  <svg ref="root" class="hero-network" :viewBox="`0 0 ${size.w} ${size.h}`" aria-hidden="true" focusable="false">
    <g class="hero-network-links">
      <line v-for="(l, i) in links" :key="i" :x1="l.a.x" :y1="l.a.y" :x2="l.b.x" :y2="l.b.y" />
    </g>
    <g class="hero-network-pulses">
      <circle v-for="(p, i) in pulses" :key="i" r="2.2">
        <animateMotion :path="p.path" :dur="p.dur" :begin="p.begin" repeatCount="indefinite" />
        <animate attributeName="opacity" values="0;1;1;0" keyTimes="0;0.15;0.85;1" :dur="p.dur" :begin="p.begin" repeatCount="indefinite" />
      </circle>
    </g>
    <g class="hero-network-nodes">
      <template v-for="(n, i) in nodes" :key="i">
        <circle v-if="n.halo" class="hero-network-halo" :cx="n.x" :cy="n.y" r="11" />
        <circle :class="`is-${n.tone}`" :cx="n.x" :cy="n.y" :r="n.r" />
      </template>
    </g>
  </svg>
</template>

<style scoped>
.hero-network {
  position: absolute;
  top: 0;
  left: calc(50% - 50vw);
  z-index: -1;
  width: 100vw;
  height: 100%;
  pointer-events: none;
  /* Fade out at both sides and toward the bottom, so the network has no hard edge. */
  -webkit-mask: linear-gradient(90deg, transparent, #000 7%, #000 93%, transparent), linear-gradient(#000 55%, transparent 98%);
  -webkit-mask-composite: source-in;
  mask: linear-gradient(90deg, transparent, #000 7%, #000 93%, transparent), linear-gradient(#000 55%, transparent 98%);
  mask-composite: intersect;
}

.hero-network-links line {
  stroke: color-mix(in srgb, var(--vp-c-brand-1) 30%, transparent);
  stroke-width: 1;
}

.hero-network-nodes circle {
  opacity: 0.6;
}

.hero-network-nodes .is-brand {
  fill: var(--vp-c-brand-1);
}

.hero-network-nodes .is-accent {
  fill: var(--beacon-accent);
}

.hero-network-nodes .is-deep {
  fill: var(--vp-c-brand-3);
}

.hero-network-nodes .hero-network-halo {
  fill: var(--beacon-accent);
  opacity: 0.14;
  transform-box: fill-box;
  transform-origin: center;
  animation: hero-network-breathe 4s ease-in-out infinite;
}

.hero-network-pulses circle {
  fill: var(--beacon-accent);
  opacity: 0;
}

@keyframes hero-network-breathe {
  50% {
    opacity: 0.04;
    transform: scale(1.6);
  }
}

/* A phone has no free space at the sides, so the nodes would sit on the text. */
@media (max-width: 640px) {
  .hero-network {
    display: none;
  }
}

@media (prefers-reduced-motion: reduce) {
  .hero-network-pulses {
    display: none;
  }
  .hero-network-nodes .hero-network-halo {
    animation: none;
  }
}
</style>

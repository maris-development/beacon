<script setup>
import { ref, computed, watch } from 'vue'

// Each choice names the slot that holds its instructions. The page writes the slots in markdown.
const products = [
  {
    key: 'server',
    label: 'Server',
    question: 'Run with',
    choices: [
      { key: 'docker', label: 'Docker', slot: 'server-docker' },
      { key: 'compose', label: 'Docker Compose', slot: 'server-compose' },
      { key: 'helm', label: 'Kubernetes (Helm)', slot: 'server-helm' },
      { key: 'source', label: 'From source', slot: 'server-source' }
    ]
  },
  {
    key: 'beacondb',
    label: 'BeaconDB for Python (beta)',
    question: 'Platform',
    choices: [
      { key: 'linux', label: 'Linux', slot: 'beacondb-wheel' },
      { key: 'macos', label: 'macOS', slot: 'beacondb-wheel' },
      { key: 'windows', label: 'Windows', slot: 'beacondb-wheel' },
      { key: 'alpine', label: 'Alpine (musl)', slot: 'beacondb-alpine' }
    ]
  },
  {
    key: 'client',
    label: 'Client for a server',
    question: 'Language',
    choices: [
      { key: 'python', label: 'Python', slot: 'client-python' },
      { key: 'typescript', label: 'TypeScript', slot: 'client-typescript' },
      { key: 'terminal', label: 'Terminal', slot: 'client-terminal' }
    ]
  }
]

const productKey = ref('server')
const choiceKey = ref('docker')
const product = computed(() => products.find((p) => p.key === productKey.value))
const activeSlot = computed(
  () => product.value.choices.find((c) => c.key === choiceKey.value)?.slot
)

// A new product starts at its first choice.
watch(productKey, () => { choiceKey.value = product.value.choices[0].key })

// The arrow keys move the choice inside a group, like a native radio group.
function onKey(event, list, current) {
  const step = { ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1 }[event.key]
  if (!step) return
  event.preventDefault()
  const i = list.findIndex((item) => item.key === current.value)
  current.value = list[(i + step + list.length) % list.length].key
  const group = event.currentTarget
  requestAnimationFrame(() => group.querySelector('[aria-checked="true"]')?.focus())
}

// All slots render, so search and readers without script see every option.
const slotNames = [...new Set(products.flatMap((p) => p.choices.map((c) => c.slot)))]
</script>

<template>
  <div class="ipick">
    <div class="ipick-row">
      <p class="ipick-q" id="ipick-q1">Install</p>
      <div class="ipick-opts" role="radiogroup" aria-labelledby="ipick-q1"
           @keydown="onKey($event, products, productKey)">
        <button v-for="p in products" :key="p.key" type="button" role="radio"
                :aria-checked="p.key === productKey" :tabindex="p.key === productKey ? 0 : -1"
                @click="productKey = p.key">{{ p.label }}</button>
      </div>
    </div>
    <div class="ipick-row">
      <p class="ipick-q" id="ipick-q2">{{ product.question }}</p>
      <div class="ipick-opts" role="radiogroup" aria-labelledby="ipick-q2"
           @keydown="onKey($event, product.choices, choiceKey)">
        <button v-for="c in product.choices" :key="c.key" type="button" role="radio"
                :aria-checked="c.key === choiceKey" :tabindex="c.key === choiceKey ? 0 : -1"
                @click="choiceKey = c.key">{{ c.label }}</button>
      </div>
    </div>
    <div class="ipick-out" aria-live="polite">
      <div v-for="name in slotNames" :key="name" class="ipick-slot" :hidden="name !== activeSlot">
        <slot :name="name" />
      </div>
    </div>
  </div>
</template>

<style scoped>
.ipick {
  margin: 24px 0;
  border: 1px solid var(--vp-c-divider);
  border-radius: 12px;
  background: var(--vp-c-bg-soft);
  padding: 20px;
}

.ipick-row {
  display: grid;
  grid-template-columns: 6rem minmax(0, 1fr);
  gap: 12px;
  align-items: center;
}

.ipick-row + .ipick-row {
  margin-top: 12px;
}

.ipick .ipick-q {
  margin: 0;
  color: var(--vp-c-text-1);
  font-size: 0.9rem;
  font-weight: 600;
  line-height: 1.4;
}

.ipick-opts {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
}

.ipick-opts button {
  border: 1px solid var(--vp-c-divider);
  border-radius: 8px;
  background: var(--vp-c-bg);
  padding: 6px 14px;
  color: var(--vp-c-text-2);
  font-size: 0.875rem;
  font-weight: 500;
  transition: color 0.2s, border-color 0.2s, background-color 0.2s;
}

.ipick-opts button:hover {
  border-color: var(--vp-c-brand-2);
  color: var(--vp-c-text-1);
}

.ipick-opts button[aria-checked='true'] {
  border-color: var(--vp-c-brand-1);
  background: var(--vp-c-brand-soft);
  color: var(--vp-c-brand-1);
}

.ipick-opts button:focus-visible {
  outline: 2px solid var(--vp-c-brand-1);
  outline-offset: 2px;
}

.ipick-out {
  margin-top: 20px;
  border-top: 1px solid var(--vp-c-divider);
  padding-top: 4px;
}

.ipick-slot[hidden] {
  display: none;
}

.ipick-slot > :deep(:last-child) {
  margin-bottom: 0;
}

@media (max-width: 640px) {
  .ipick {
    padding: 16px;
  }
  .ipick-row {
    grid-template-columns: minmax(0, 1fr);
    gap: 8px;
  }
  /* VitePress bleeds code blocks to the screen edge on phones. Keep them inside the box. */
  .ipick-out :deep(div[class*='language-']) {
    margin-left: 0;
    margin-right: 0;
    border-radius: 8px;
  }
}

@media (prefers-reduced-motion: reduce) {
  .ipick-opts button {
    transition: none;
  }
}
</style>

<script setup>
import { computed, inject, onBeforeUnmount, onMounted, ref, watch } from 'vue'

const props = defineProps({
  name: { type: String, required: true },
  args: { type: String, default: 'none' },
  returns: { type: String, default: '' },
  desc: { type: String, default: '' },
})

const open = ref(false)
const id = computed(() => 'fn-' + props.name.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, ''))

const table = inject('fnTableAll', null)
if (table) {
  watch(table.generation, () => { open.value = table.allOpen.value })
}

// Inline markdown of the props: `code`, **bold** and [text](url). The text is escaped first.
function inline(text) {
  return text
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/\[([^\]]+)\]\(([^)\s]+)\)/g, '<a href="$2" target="_blank" rel="noreferrer">$1</a>')
    .replace(/`([^`]+)`/g, '<code>$1</code>')
    .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
}

// Open the row when the URL hash names it, on load and on a later hash change.
function openFromHash() {
  if (decodeURIComponent(window.location.hash) === '#' + id.value) {
    open.value = true
    requestAnimationFrame(() => document.getElementById(id.value)?.scrollIntoView())
  }
}

onMounted(() => {
  openFromHash()
  window.addEventListener('hashchange', openFromHash)
})

onBeforeUnmount(() => window.removeEventListener('hashchange', openFromHash))
</script>

<template>
  <tr :id="id" class="fn-row" :class="{ open }">
    <td>
      <button type="button" class="fn-name" :aria-expanded="open" @click="open = !open">
        <span class="fn-chevron" aria-hidden="true">›</span><code>{{ name }}</code>
      </button>
    </td>
    <td v-html="inline(args)" />
    <td v-html="inline(returns)" />
    <td v-html="inline(desc)" />
  </tr>
  <tr v-show="open" class="fn-example">
    <td colspan="4">
      <slot />
    </td>
  </tr>
</template>

<style scoped>
.fn-name {
  display: inline-flex;
  align-items: baseline;
  gap: 4px;
  text-align: left;
  cursor: pointer;
}

.fn-name code {
  color: var(--vp-c-brand-1);
}

.fn-name:hover code {
  text-decoration: underline;
}

.fn-chevron {
  display: inline-block;
  width: 10px;
  color: var(--vp-c-text-3);
  transition: transform 0.15s;
}

.fn-row.open .fn-chevron {
  transform: rotate(90deg);
}

.fn-example > td {
  background: var(--vp-c-bg-soft);
}

.fn-example :deep(div[class*='language-']) {
  margin: 8px 0;
}
</style>

<script setup>
import { ref, onMounted } from 'vue'

// The key hint matches the one in the nav bar search button.
const shortcut = ref('Ctrl K')

onMounted(() => {
  if (/(Mac|iPhone|iPod|iPad)/i.test(navigator.platform)) shortcut.value = '⌘ K'
})

// Opens the local search modal of the nav bar, so the page has no second search.
function openSearch() {
  document.querySelector('.VPNavBarSearch button')?.click()
}
</script>

<template>
  <button class="dsearch" type="button" aria-label="Search the documentation" @click="openSearch">
    <svg class="dsearch-icon" xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="11" cy="11" r="8"/><path d="m21 21-4.3-4.3"/></svg>
    <span class="dsearch-text">Search the documentation</span>
    <kbd class="dsearch-key">{{ shortcut }}</kbd>
  </button>
</template>

<script setup>
import { provide, ref } from 'vue'

// Each FnRow follows this flag when the reader opens or closes every example at once.
const allOpen = ref(false)
const generation = ref(0)
provide('fnTableAll', { allOpen, generation })

function toggleAll() {
  allOpen.value = !allOpen.value
  generation.value++
}
</script>

<template>
  <div class="fn-table">
    <button type="button" class="fn-table-all" @click="toggleAll">
      {{ allOpen ? 'Hide all examples' : 'Show all examples' }}
    </button>
    <table>
      <thead>
        <tr>
          <th>Function</th>
          <th>Arguments</th>
          <th>Returns</th>
          <th>Description</th>
        </tr>
      </thead>
      <tbody>
        <slot />
      </tbody>
    </table>
  </div>
</template>

<style scoped>
.fn-table {
  margin: 16px 0;
}

.fn-table-all {
  margin-bottom: 6px;
  font-size: 13px;
  color: var(--vp-c-brand-1);
}

.fn-table-all:hover {
  text-decoration: underline;
}

.fn-table table {
  margin: 0;
}
</style>

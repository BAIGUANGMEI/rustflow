<script setup lang="ts">
import services from '../../../../docs/assets/order-etl-066.svg'
import storage from '../../../../docs/assets/storage-stress-066.svg'
import memory from '../../../../docs/assets/hotpaths-066.svg'

const figures = { services, storage, memory }
defineProps<{ figure: keyof typeof figures; alt: string }>()
</script>

<template>
  <figure>
    <a :href="figures[figure]" target="_blank" rel="noopener">
      <img :src="figures[figure]" :alt="alt" loading="lazy" />
    </a>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
figure { margin: 24px 0; }
img { width: 100%; cursor: zoom-in; }
figcaption { margin-top: 10px; font-size: 14px; color: var(--rf-text-2); line-height: 1.6; }
</style>

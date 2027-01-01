<script setup lang="ts">
import banner from '../../../../docs/assets/rustflow.svg'
</script>

<template>
  <!-- Keep the diagram half of the README artwork. The headline stays selectable and localizable. -->
  <div class="scene" aria-hidden="true">
    <img :src="banner" alt="" width="1440" height="368" fetchpriority="high" />
  </div>
</template>

<style scoped>
.scene {
  overflow: hidden;
  pointer-events: none;
  mask-image: linear-gradient(90deg, transparent, black 12%), linear-gradient(transparent, black 11%, black 89%, transparent);
  mask-composite: intersect;
}
.scene img {
  display: block;
  width: 200%;
  max-width: none;
  height: auto;
  transform: translateX(-50%);
}
</style>

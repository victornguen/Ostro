<script setup lang="ts">
import DefaultTheme from "vitepress/theme-without-fonts";
import MotionSwitch from "./components/MotionSwitch.vue";
import NotFound from "./components/NotFound.vue";

const { Layout } = DefaultTheme;
</script>

<template>
  <Layout>
    <template #nav-bar-content-after><MotionSwitch class="in-bar" /></template>
    <template #nav-screen-content-after><MotionSwitch class="in-screen" /></template>
    <template #not-found><NotFound /></template>
  </Layout>
</template>

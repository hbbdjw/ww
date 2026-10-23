<script setup lang="ts">
import { ref } from 'vue'
import { NTabPane, NTabs } from 'naive-ui'
import LoadMonitorPanel from './monitor/LoadMonitorPanel.vue'
import NodeMonitorPanel from './monitor/NodeMonitorPanel.vue'
import CacheMonitorPanel from './monitor/CacheMonitorPanel.vue'
import StorageMonitorPanel from './monitor/StorageMonitorPanel.vue'

defineOptions({ name: 'MonitorDashboard' })

const activeTab = ref('load')
</script>

<template>
  <div class="h-full overflow-auto">
    <n-tabs v-model:value="activeTab" type="line" animated display-directive="show:lazy">
      <n-tab-pane name="load" tab="接口负载">
        <LoadMonitorPanel />
      </n-tab-pane>
      <n-tab-pane name="node" tab="节点监控">
        <NodeMonitorPanel />
      </n-tab-pane>
      <n-tab-pane name="cache" tab="缓存监控">
        <CacheMonitorPanel :active="activeTab === 'cache'" />
      </n-tab-pane>
      <n-tab-pane name="storage" tab="存储监控">
        <StorageMonitorPanel :active="activeTab === 'storage'" />
      </n-tab-pane>
    </n-tabs>
  </div>
</template>

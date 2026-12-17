<script setup lang="ts">
import { computed, h, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { NButton, NCard, NDataTable, NTag, NTooltip, type DataTableColumns } from 'naive-ui'
import * as echarts from 'echarts/core'
import { BarChart } from 'echarts/charts'
import { GridComponent, TooltipComponent } from 'echarts/components'
import { CanvasRenderer } from 'echarts/renderers'
import type { ECharts, EChartsCoreOption } from 'echarts/core'
import IconPause from '~icons/mdi/pause'
import IconPlay from '~icons/mdi/play'
import IconRefresh from '~icons/mdi/refresh'
import { getStorageNodeStatsApi, type StorageNodeStat } from '@/api/cluster'
import { listBucketsApi, formatFileSize, formatDate, type BucketSummary } from '@/api/storage'
import { useTheme } from '@/composables/useTheme'
import { useChartColors } from './chartTheme'

echarts.use([BarChart, GridComponent, TooltipComponent, CanvasRenderer])

defineOptions({ name: 'StorageMonitorPanel' })

const props = withDefaults(defineProps<{ active?: boolean }>(), { active: true })

const { isDark } = useTheme()
const chartColors = useChartColors()

const POLL_MS = 10000

const nodeStats = ref<StorageNodeStat[]>([])
const buckets = ref<BucketSummary[]>([])
const loading = ref(false)
const paused = ref(false)
const lastTs = ref(0)
const loaded = ref(false)
const errorMsg = ref('')

let timer: ReturnType<typeof setInterval> | null = null

const activeNodes = computed(() => nodeStats.value.filter((n) => n.objectCount !== null))
const totalObjects = computed(() =>
  activeNodes.value.reduce((sum, n) => sum + (n.objectCount ?? 0), 0)
)
const unreachableCount = computed(() => nodeStats.value.filter((n) => !n.reachable).length)
const totalSize = computed(() =>
  buckets.value.reduce((sum, b) => sum + (b.totalSize ?? 0), 0)
)
const totalSizeText = computed(() => formatFileSize(totalSize.value))
const lastTimeText = computed(() =>
  lastTs.value ? new Date(lastTs.value).toLocaleTimeString('zh-CN', { hour12: false }) : '--:--:--'
)

async function fetchData() {
  if (loading.value) return
  loading.value = true
  try {
    const [stats, bucketList] = await Promise.all([
      getStorageNodeStatsApi(),
      listBucketsApi(true)
    ])
    nodeStats.value = stats.nodes ?? []
    buckets.value = bucketList ?? []
    lastTs.value = Date.now()
    loaded.value = true
    errorMsg.value = ''
    renderChart()
  } catch (e: any) {
    errorMsg.value = e?.message || '加载失败'
  } finally {
    loading.value = false
  }
}

// ------------------------------------------------------------------
// ECharts：每节点存储对象数
// ------------------------------------------------------------------

const chartEl = ref<HTMLDivElement | null>(null)
let chart: ECharts | null = null
let resizeObserver: ResizeObserver | null = null

function buildOption(): EChartsCoreOption {
  const c = chartColors.value
  const rows = nodeStats.value
  return {
    backgroundColor: 'transparent',
    animationDuration: 300,
    grid: { left: 54, right: 22, top: 24, bottom: 60, containLabel: false },
    tooltip: {
      trigger: 'axis',
      axisPointer: { type: 'shadow' },
      backgroundColor: c.tooltipBg,
      borderColor: c.axisLine,
      borderWidth: 1,
      padding: [8, 12],
      textStyle: { color: c.text, fontSize: 12 },
      valueFormatter: (v: unknown) => (v === null || v === undefined ? '未激活' : `${v} 个`)
    },
    xAxis: {
      type: 'category',
      data: rows.map((r) => r.nodeId),
      axisLine: { lineStyle: { color: c.axisLine } },
      axisTick: { show: false },
      axisLabel: {
        color: c.subText,
        fontSize: 11,
        interval: 0,
        rotate: rows.length > 5 ? 30 : 0,
        formatter: (v: string) => (v.length > 14 ? v.slice(0, 13) + '…' : v)
      }
    },
    yAxis: {
      type: 'value',
      name: '对象数',
      nameTextStyle: { color: c.subText, fontSize: 11, padding: [0, 0, 0, -34] },
      minInterval: 1,
      axisLine: { show: false },
      axisTick: { show: false },
      axisLabel: { color: c.subText, fontSize: 11 },
      splitLine: { lineStyle: { color: c.gridLine, type: 'dashed' } }
    },
    series: [
      {
        type: 'bar' as const,
        barMaxWidth: 42,
        data: rows.map((r) => ({
          value: r.objectCount ?? 0,
          itemStyle: {
            color: !r.reachable ? '#5c5e66' : r.objectCount === null ? '#3a3d45' : '#EAB839',
            borderRadius: [3, 3, 0, 0]
          }
        }))
      }
    ]
  }
}

function renderChart() {
  chart?.setOption(buildOption(), true)
}

// ------------------------------------------------------------------
// 明细表
// ------------------------------------------------------------------

const nodeColumns: DataTableColumns<StorageNodeStat> = [
  { title: '节点 ID', key: 'nodeId', minWidth: 180, render: (r) => h('span', { class: 'mono' }, r.nodeId) },
  {
    title: '能力态',
    key: 'storageActual',
    width: 120,
    render: (r) =>
      h(NTag, { size: 'small', round: true, bordered: false, type: r.storageActual === 'ACTIVE' ? 'success' : 'default' },
        { default: () => r.storageActual || 'UNKNOWN' })
  },
  {
    title: '对象数',
    key: 'objectCount',
    width: 120,
    sorter: (a, b) => (a.objectCount ?? -1) - (b.objectCount ?? -1),
    render: (r) => h('span', { class: 'mono font-semibold' }, r.objectCount === null ? '未激活' : String(r.objectCount))
  },
  {
    title: '可达性',
    key: 'reachable',
    width: 110,
    render: (r) =>
      h(NTag, { size: 'small', round: true, bordered: false, type: r.reachable ? 'success' : 'error' },
        { default: () => (r.reachable ? '可达' : '不可达') })
  }
]

const bucketColumns: DataTableColumns<BucketSummary> = [
  { title: '桶名', key: 'name', minWidth: 180, render: (r) => h('span', { class: 'mono' }, r.name) },
  {
    title: '对象数',
    key: 'objectCount',
    width: 130,
    sorter: (a, b) => (a.objectCount ?? 0) - (b.objectCount ?? 0),
    render: (r) =>
      h('span', { class: 'mono' }, [
        r.objectCount == null ? '-' : String(r.objectCount),
        r.objectCountEstimate ? ' ~' : ''
      ])
  },
  {
    title: '占用空间',
    key: 'totalSize',
    width: 130,
    sorter: (a, b) => (a.totalSize ?? 0) - (b.totalSize ?? 0),
    render: (r) => h('span', { class: 'mono' }, r.totalSize == null ? '-' : formatFileSize(r.totalSize))
  },
  {
    title: '创建时间',
    key: 'createdAt',
    width: 170,
    render: (r) => formatDate(r.createdAt)
  }
]

// ------------------------------------------------------------------
// 轮询生命周期
// ------------------------------------------------------------------

function startTimer() {
  stopTimer()
  if (!props.active || paused.value) return
  timer = setInterval(fetchData, POLL_MS)
}
function stopTimer() {
  if (timer) {
    clearInterval(timer)
    timer = null
  }
}
function togglePause() {
  paused.value = !paused.value
  if (paused.value) stopTimer()
  else startTimer()
}
function refreshNow() {
  fetchData()
  startTimer()
}

watch(() => props.active, (act) => {
  if (act) {
    fetchData()
    startTimer()
  } else {
    stopTimer()
  }
})

onMounted(() => {
  if (chartEl.value) {
    chart = echarts.init(chartEl.value, undefined, { renderer: 'canvas' })
    resizeObserver = new ResizeObserver(() => chart?.resize())
    resizeObserver.observe(chartEl.value)
  }
  fetchData()
  startTimer()
})

onBeforeUnmount(() => {
  stopTimer()
  resizeObserver?.disconnect()
  resizeObserver = null
  chart?.dispose()
  chart = null
})

watch(isDark, () => renderChart())

const statCardStyle = computed(() => ({
  border: `1px solid ${isDark.value ? 'rgba(255,255,255,0.09)' : 'rgba(0,0,0,0.08)'}`,
  background: isDark.value ? '#18181c' : '#ffffff',
  padding: '12px 16px'
}))
</script>

<template>
  <div class="flex flex-col gap-4">
    <n-card size="small">
      <div class="flex flex-wrap items-center justify-between gap-3">
        <div class="flex items-center gap-3">
          <span class="text-base font-semibold">存储监控</span>
          <span class="text-xs" :style="{ color: isDark ? '#8b8e95' : '#8a8f99' }">
            各节点对象分布与桶容量 · 每 10s 刷新 · 最后更新 {{ lastTimeText }}
          </span>
        </div>
        <div class="flex items-center gap-3">
          <div class="flex items-center gap-2 rounded-full px-3 py-1"
               :style="{ background: isDark ? 'rgba(255,255,255,0.05)' : 'rgba(0,0,0,0.04)' }">
            <span class="status-dot" :class="{ pulse: !paused }"
                  :style="{ background: paused ? '#f0a020' : (errorMsg ? '#d03050' : '#18a058') }"></span>
            <span class="text-xs" :style="{ color: isDark ? '#c9cbd1' : '#4a5058' }">
              {{ paused ? '已暂停' : (loading ? '刷新中…' : (errorMsg ? '加载失败' : '轮询中')) }}
            </span>
          </div>
          <n-tooltip>
            <template #trigger>
              <n-button size="small" quaternary @click="togglePause">
                <template #icon>
                  <IconPause v-if="!paused" />
                  <IconPlay v-else />
                </template>
                {{ paused ? '继续' : '暂停' }}
              </n-button>
            </template>
            {{ paused ? '恢复自动刷新' : '暂停自动刷新' }}
          </n-tooltip>
          <n-button size="small" quaternary :loading="loading" @click="refreshNow">
            <template #icon><IconRefresh /></template>
            刷新
          </n-button>
        </div>
      </div>
    </n-card>

    <div class="grid grid-cols-2 gap-3 md:grid-cols-4">
      <div class="rounded-lg px-4 py-3" :style="statCardStyle">
        <div class="text-xs" :style="{ color: isDark ? '#8b8e95' : '#8a8f99' }">对象总数</div>
        <div class="mono mt-1 text-2xl font-semibold" style="color: #EAB839;">{{ totalObjects }}</div>
      </div>
      <div class="rounded-lg px-4 py-3" :style="statCardStyle">
        <div class="text-xs" :style="{ color: isDark ? '#8b8e95' : '#8a8f99' }">总占用空间</div>
        <div class="mono mt-1 text-2xl font-semibold" style="color: #6ED0E0;">{{ totalSizeText }}</div>
      </div>
      <div class="rounded-lg px-4 py-3" :style="statCardStyle">
        <div class="text-xs" :style="{ color: isDark ? '#8b8e95' : '#8a8f99' }">桶数量</div>
        <div class="mono mt-1 text-2xl font-semibold" :style="{ color: isDark ? '#e6e8eb' : '#1f2329' }">
          {{ buckets.length }}
        </div>
      </div>
      <div class="rounded-lg px-4 py-3" :style="statCardStyle">
        <div class="text-xs" :style="{ color: isDark ? '#8b8e95' : '#8a8f99' }">不可达节点</div>
        <div class="mono mt-1 text-2xl font-semibold" :style="{ color: unreachableCount > 0 ? '#E24D42' : '#7EB26D' }">
          {{ unreachableCount }}
        </div>
      </div>
    </div>

    <n-card size="small">
      <template #header>
        <span class="text-sm font-medium">每节点存储对象数</span>
      </template>
      <div class="chart-wrapper">
        <div ref="chartEl" class="chart-canvas"></div>
        <div v-if="!loaded" class="chart-empty">
          <div class="flex flex-col items-center gap-3">
            <span class="chart-spinner"></span>
            <span class="text-sm" :style="{ color: isDark ? '#8b8e95' : '#8a8f99' }">加载中…</span>
          </div>
        </div>
        <div v-else-if="nodeStats.length === 0" class="chart-empty">
          <span class="text-sm" :style="{ color: isDark ? '#8b8e95' : '#8a8f99' }">
            {{ errorMsg || '暂无存储节点数据' }}
          </span>
        </div>
      </div>
    </n-card>

    <n-card size="small">
      <template #header>
        <span class="text-sm font-medium">节点存储明细</span>
      </template>
      <n-data-table
        :columns="nodeColumns"
        :data="nodeStats"
        :bordered="false"
        :single-line="false"
        size="small"
        :scroll-x="520"
      />
    </n-card>

    <n-card size="small">
      <template #header>
        <span class="text-sm font-medium">桶容量分布</span>
      </template>
      <n-data-table
        :columns="bucketColumns"
        :data="buckets"
        :bordered="false"
        :single-line="false"
        size="small"
        :scroll-x="560"
      />
    </n-card>
  </div>
</template>

<style scoped>
.chart-wrapper {
  position: relative;
  height: 300px;
}
.chart-canvas {
  position: absolute;
  inset: 0;
  width: 100%;
  height: 100%;
}
.chart-empty {
  position: absolute;
  inset: 0;
  display: flex;
  align-items: center;
  justify-content: center;
  pointer-events: none;
}
.chart-spinner {
  width: 22px;
  height: 22px;
  border-radius: 50%;
  border: 2px solid rgba(234, 184, 57, 0.25);
  border-top-color: #eab839;
  animation: chart-spin 0.9s linear infinite;
}
@keyframes chart-spin {
  to { transform: rotate(360deg); }
}
.status-dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
  display: inline-block;
}
.status-dot.pulse {
  animation: status-pulse 1.6s ease-in-out infinite;
}
@keyframes status-pulse {
  0%, 100% { opacity: 1; }
  50% { opacity: 0.55; }
}
</style>

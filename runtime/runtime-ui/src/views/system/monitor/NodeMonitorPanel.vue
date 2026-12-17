<script setup lang="ts">
/**
 * 节点监控面板（运维监控 > 节点监控）：
 * 全集群总览表（健康值/资源水位 Grafana 式着色 + 展开行明细）+ 四联趋势图。
 *
 * 数据链路：SSE /rt/monitor/stream 实时帧（环形缓冲 360 帧）驱动总览表与
 * "实时"模式趋势图；历史模式经 /rt/monitor/history 降采样桶只换趋势图数据源，
 * 总览表始终跟随最新实时帧（对齐 Grafana "表格看当下、图看区间" 的观感）。
 */
import { computed, h, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import {
  NAlert, NButton, NCard, NDataTable, NIcon, NRadio, NRadioGroup,
  NTooltip, type DataTableColumns
} from 'naive-ui'
import type { EChartsCoreOption } from 'echarts/core'
import IconCog from '~icons/mdi/cog'
import IconPause from '~icons/mdi/pause'
import IconPlay from '~icons/mdi/play'
import IconRefresh from '~icons/mdi/refresh'
import {
  monitorHistoryApi, startNodeMonitorStreamApi,
  type MetricBucket, type MonitorNodeEntry, type MonitorSnapshotFrame,
  type MonitorStreamHandle, type NodeMetricSample
} from '@/api/node-monitor'
import { useAuth } from '@/composables/useAuth'
import { useTheme } from '@/composables/useTheme'
import { PALETTE, useChartColors } from './chartTheme'
import {
  diskUsage, fmtBytes, fmtLoad, fmtNumber, fmtPercent, fmtRate, fmtUptimeDays,
  healthColor, memPercent, nodeHealth, type HealthResult
} from './node-monitor/format'
import NodeDetail from './node-monitor/NodeDetail.vue'
import MonitorChart from './node-monitor/MonitorChart.vue'
import SettingsDrawer from './node-monitor/SettingsDrawer.vue'

defineOptions({ name: 'NodeMonitorPanel' })

const { isDark } = useTheme()
const chartColors = useChartColors()
const { hasPermission } = useAuth()

const MAX_LIVE_FRAMES = 360

// ------------------------------------------------------------------
// 状态
// ------------------------------------------------------------------

interface OverviewRow {
  nodeId: string
  host: string
  state: string
  stale: boolean
  sample: NodeMetricSample | null
  health: HealthResult
}

interface AggNode {
  cpu: number | null
  load: number | null
  memUsed: number | null
  memTotal: number | null
  diskUsed: number | null
  diskTotal: number | null
  rx: number | null
  tx: number | null
}

interface AggPoint {
  ts: number
  perNode: Map<string, AggNode>
}

const frames = ref<AggPoint[]>([])
const nodeSamples = ref<Map<string, NodeMetricSample[]>>(new Map())
const latestEntries = ref<MonitorNodeEntry[]>([])
const connected = ref(false)
const connecting = ref(true)
const paused = ref(false)
const lastTs = ref(0)
const timeRange = ref<'live' | '30m' | '6h' | '24h' | '7d' | '30d'>('live')
const historyPoints = ref<AggPoint[]>([])
const settingsShow = ref(false)

const rows = computed<OverviewRow[]>(() =>
  latestEntries.value.map((entry) => ({
    nodeId: entry.nodeId,
    host: entry.host,
    state: entry.state,
    stale: entry.stale,
    sample: entry.sample,
    health: nodeHealth(entry)
  }))
)

const memberCount = computed(() => rows.value.length)
const aliveCount = computed(() =>
  rows.value.filter((r) => r.state === 'ACTIVE' || r.state === 'ALIVE').length)
const monitoredCount = computed(() => rows.value.filter((r) => !r.stale && r.sample).length)
const abnormalCount = computed(() => memberCount.value - aliveCount.value)

const lastTimeText = computed(() =>
  lastTs.value ? new Date(lastTs.value).toLocaleTimeString('zh-CN', { hour12: false }) : '--:--:--'
)

const chartPoints = computed<AggPoint[]>(() =>
  timeRange.value === 'live' ? frames.value : historyPoints.value
)

// ------------------------------------------------------------------
// SSE 生命周期
// ------------------------------------------------------------------

function applyFrame(frame: MonitorSnapshotFrame) {
  lastTs.value = Date.now()
  latestEntries.value = frame.nodes
  if (paused.value) return

  const perNode: AggPoint['perNode'] = new Map()
  const nextSamples = new Map<string, NodeMetricSample[]>()
  for (const entry of frame.nodes) {
    const s = entry.sample
    if (s) {
      nextSamples.set(entry.nodeId, [...(nodeSamples.value.get(entry.nodeId) ?? []), s].slice(-MAX_LIVE_FRAMES))
    } else {
      nextSamples.set(entry.nodeId, nodeSamples.value.get(entry.nodeId) ?? [])
    }
    if (!s) continue
    perNode.set(entry.nodeId, {
      cpu: s.os?.cpuPercent ?? null,
      load: s.os && s.os.load1 >= 0 ? s.os.load1 : null,
      memUsed: s.os?.memUsedBytes ?? null,
      memTotal: s.os?.memTotalBytes ?? null,
      diskUsed: s.mounts?.length ? sumMounts(s, true) : null,
      diskTotal: s.mounts?.length ? sumMounts(s, false) : null,
      rx: s.net?.available ? s.net.rxBytesPerSecond : null,
      tx: s.net?.available ? s.net.txBytesPerSecond : null
    })
  }
  nodeSamples.value = nextSamples
  frames.value = [...frames.value, { ts: frame.timestamp, perNode }].slice(-MAX_LIVE_FRAMES)
}

function sumMounts(s: NodeMetricSample, used: boolean): number {
  const seen = new Set<string>()
  let total = 0
  for (const m of s.mounts ?? []) {
    if (m.device && seen.has(m.device)) continue
    if (m.device) seen.add(m.device)
    total += used ? m.usedBytes : m.totalBytes
  }
  return total
}

let streamHandle: MonitorStreamHandle | null = null

function connect() {
  connecting.value = true
  streamHandle = startNodeMonitorStreamApi(
    (frame) => applyFrame(frame),
    (ok) => {
      connected.value = ok
      if (ok) connecting.value = false
    }
  )
}

function reconnectNow() {
  streamHandle?.stop()
  connect()
}

// ------------------------------------------------------------------
// 历史模式
// ------------------------------------------------------------------

const RANGE_MS: Record<string, number> = {
  '30m': 30 * 60_000, '6h': 6 * 3600_000, '24h': 24 * 3600_000,
  '7d': 7 * 86400_000, '30d': 30 * 86400_000
}

async function loadHistory() {
  const rangeMs = RANGE_MS[timeRange.value]
  if (!rangeMs) return
  try {
    const to = Date.now()
    const resp = await monitorHistoryApi({ from: to - rangeMs, to })
    historyPoints.value = bucketsToPoints(resp.buckets)
  } catch (e) {
    historyPoints.value = []
  }
}

function bucketsToPoints(buckets: MetricBucket[]): AggPoint[] {
  const byTs = new Map<number, AggPoint>()
  for (const b of buckets) {
    let point = byTs.get(b.bucketTs)
    if (!point) {
      point = { ts: b.bucketTs, perNode: new Map() }
      byTs.set(b.bucketTs, point)
    }
    point.perNode.set(b.nodeId, {
      cpu: b.cpuPercent, load: b.load1,
      memUsed: b.memUsedBytes, memTotal: b.memTotalBytes,
      diskUsed: b.diskUsedBytes, diskTotal: b.diskTotalBytes,
      rx: b.netRxBps, tx: b.netTxBps
    })
  }
  return [...byTs.values()].sort((a, b) => a.ts - b.ts)
}

watch(timeRange, (range) => {
  if (range !== 'live') loadHistory()
})

// ------------------------------------------------------------------
// 趋势图 option 构建
// ------------------------------------------------------------------

function axisTooltip(c: ReturnType<typeof useChartColors>['value'], valueFormatter?: (v: number) => string): EChartsCoreOption['tooltip'] {
  return {
    trigger: 'axis',
    backgroundColor: c.tooltipBg,
    borderColor: c.axisLine,
    borderWidth: 1,
    textStyle: { color: c.text, fontSize: 12 },
    valueFormatter: valueFormatter ? (v: unknown) => valueFormatter(v as number) : undefined
  }
}

/** 混合单位图的 tooltip：按系列名选择格式化器（如内存/磁盘图：字节系列 + 百分比系列共存） */
function mixedTooltip(
  c: ReturnType<typeof useChartColors>['value'],
  formatters: Record<string, (v: number) => string>
): EChartsCoreOption['tooltip'] {
  return {
    trigger: 'axis',
    backgroundColor: c.tooltipBg,
    borderColor: c.axisLine,
    borderWidth: 1,
    textStyle: { color: c.text, fontSize: 12 },
    formatter: (params: unknown) => {
      const pts = params as Array<{ seriesName: string; marker: string; value: [number, number] }>
      if (pts.length === 0) return ''
      const time = new Date(pts[0].value[0]).toLocaleTimeString('zh-CN', { hour12: false })
      const lines = pts.map((p) => {
        const raw = p.value[1]
        const f = formatters[p.seriesName]
        return `${p.marker}${p.seriesName}&nbsp;&nbsp;<b>${f ? f(raw) : raw}</b>`
      })
      return `${time}<br/>${lines.join('<br/>')}`
    }
  }
}

function timeAxis(c: ReturnType<typeof useChartColors>['value']) {
  return {
    type: 'time' as const,
    axisLine: { lineStyle: { color: c.axisLine } },
    axisTick: { show: false },
    axisLabel: {
      color: c.subText, fontSize: 10, hideOverlap: true,
      formatter: (v: number) => new Date(v).toLocaleTimeString('zh-CN', { hour12: false, hour: '2-digit', minute: '2-digit' })
    },
    splitLine: { show: false }
  }
}

function valueAxis(c: ReturnType<typeof useChartColors>['value'], formatter: (v: number) => string, name?: string) {
  return {
    type: 'value' as const, name,
    nameTextStyle: { color: c.subText, fontSize: 10 },
    axisLabel: { color: c.subText, fontSize: 10, formatter },
    splitLine: { lineStyle: { color: c.gridLine, type: 'dashed' as const } }
  }
}

function legend(c: ReturnType<typeof useChartColors>['value'], data: string[]) {
  return {
    top: 0, right: 4, icon: 'roundRect' as const, itemWidth: 14, itemHeight: 3,
    itemGap: 10, textStyle: { color: c.text, fontSize: 10 }, data
  }
}

function nodeIds(): string[] {
  return [...new Set(chartPoints.value.flatMap((p) => [...p.perNode.keys()]))].sort()
}

function seriesOf(nodeIdsList: string[], pick: (a: AggNode) => number | null) {
  return nodeIdsList.map((id, i) => ({
    name: id, type: 'line' as const, showSymbol: false, smooth: 0.15,
    lineStyle: { width: 1.5, color: PALETTE[i % PALETTE.length] },
    itemStyle: { color: PALETTE[i % PALETTE.length] },
    data: chartPoints.value
      .map((p) => { const v = p.perNode.get(id); return v ? [p.ts, pick(v)] : null })
      .filter((d): d is [number, number] => d != null && d[1] != null)
  }))
}

function totalsOf(pick: (a: AggNode) => number | null) {
  return chartPoints.value
    .map((p) => {
      let sum = 0
      let any = false
      for (const v of p.perNode.values()) {
        const x = pick(v)
        if (x != null) { sum += x; any = true }
      }
      return any ? ([p.ts, sum] as [number, number]) : null
    })
    .filter((d): d is [number, number] => d != null)
}

function avgPercentOf(numerator: (a: AggNode) => number | null,
                     denominator: (a: AggNode) => number | null) {
  return chartPoints.value
    .map((p) => {
      let num = 0
      let den = 0
      for (const v of p.perNode.values()) {
        const n = numerator(v)
        const d = denominator(v)
        if (n != null && d != null) { num += n; den += d }
      }
      return den > 0 ? ([p.ts, (num / den) * 100] as [number, number]) : null
    })
    .filter((d): d is [number, number] => d != null)
}

const cpuChartOption = computed<EChartsCoreOption>(() => {
  const c = chartColors.value
  const ids = nodeIds()
  return {
    backgroundColor: 'transparent', animation: false,
    grid: { left: 44, right: 44, top: 40, bottom: 24 },
    legend: legend(c, [...ids, '总负载']),
    tooltip: axisTooltip(c, (v) => v.toFixed(2)),
    xAxis: timeAxis(c),
    yAxis: [valueAxis(c, (v) => `${v.toFixed(0)}%`, 'CPU'),
            { ...valueAxis(c, (v) => v.toFixed(0), '总负载'), splitLine: { show: false } }],
    series: [
      ...seriesOf(ids, (a) => a.cpu),
      {
        name: '总负载', type: 'line' as const, yAxisIndex: 1, showSymbol: false,
        lineStyle: { width: 2, color: '#E24D42' }, itemStyle: { color: '#E24D42' },
        data: totalsOf((a) => a.load)
      }
    ]
  }
})

function usageChartOption(totalKey: 'memTotal' | 'diskTotal', usedKey: 'memUsed' | 'diskUsed'): EChartsCoreOption {
  const c = chartColors.value
  return {
    backgroundColor: 'transparent', animation: false,
    grid: { left: 56, right: 44, top: 40, bottom: 24 },
    legend: legend(c, ['总已用', '总容量', '平均%']),
    tooltip: mixedTooltip(c, {
      '总已用': fmtBytes,
      '总容量': fmtBytes,
      '平均%': (v) => `${v.toFixed(1)}%`
    }),
    xAxis: timeAxis(c),
    yAxis: [valueAxis(c, (v) => fmtBytes(v)),
            { ...valueAxis(c, (v) => `${v.toFixed(0)}%`, '使用率'), splitLine: { show: false } }],
    series: [
      {
        name: '总已用', type: 'line' as const, showSymbol: false,
        lineStyle: { width: 2, color: '#7EB26D' }, itemStyle: { color: '#7EB26D' },
        areaStyle: { color: 'rgba(126,178,109,0.12)' },
        data: totalsOf((a) => a[usedKey])
      },
      {
        name: '总容量', type: 'line' as const, showSymbol: false, step: 'end' as const,
        lineStyle: { width: 2, color: '#E24D42', type: 'dashed' as const },
        itemStyle: { color: '#E24D42' },
        data: totalsOf((a) => a[totalKey])
      },
      {
        name: '平均%', type: 'line' as const, yAxisIndex: 1, showSymbol: false,
        lineStyle: { width: 1.5, color: '#6ED0E0' }, itemStyle: { color: '#6ED0E0' },
        data: avgPercentOf((a) => a[usedKey], (a) => a[totalKey])
      }
    ]
  }
}

const memChartOption = computed(() => usageChartOption('memTotal', 'memUsed'))
const diskChartOption = computed(() => usageChartOption('diskTotal', 'diskUsed'))

const netChartOption = computed<EChartsCoreOption>(() => {
  const c = chartColors.value
  return {
    backgroundColor: 'transparent', animation: false,
    grid: { left: 56, right: 16, top: 40, bottom: 24 },
    legend: legend(c, ['总下载', '总上传']),
    tooltip: axisTooltip(c, (v) => fmtRate(v)),
    xAxis: timeAxis(c),
    yAxis: valueAxis(c, (v) => `${fmtBytes(v)}/s`),
    series: [
      {
        name: '总下载', type: 'line' as const, showSymbol: false,
        lineStyle: { width: 2, color: '#EAB839' }, itemStyle: { color: '#EAB839' },
        areaStyle: { color: 'rgba(234,184,57,0.10)' },
        data: totalsOf((a) => a.rx)
      },
      {
        name: '总上传', type: 'line' as const, showSymbol: false,
        lineStyle: { width: 2, color: '#6ED0E0' }, itemStyle: { color: '#6ED0E0' },
        data: totalsOf((a) => a.tx)
      }
    ]
  }
})

// ------------------------------------------------------------------
// 总览表列定义（对齐 Grafana 服务器资源总览表）
// ------------------------------------------------------------------

/** 占用色带：0→绿(120°) 50→黄(60°) 100→红(0°)，HSL 线性插值 */
function pctColor(percent: number): string {
  const p = Math.max(0, Math.min(100, percent))
  return `hsl(${(120 * (100 - p)) / 100}, 55%, 55%)`
}

/** 百分比单元格 = 迷你柱状图：填充宽度随数值伸缩，文字浮于柱上 */
function coloredCell(percent: number | null, text: string) {
  if (percent == null) {
    return h('div', { class: 'mono rounded px-1.5 py-0.5 text-right text-xs' }, '—')
  }
  return h('div', {
    class: 'relative overflow-hidden rounded',
    style: { background: 'rgba(128,128,128,0.12)', minHeight: '22px' }
  }, [
    h('div', {
      style: {
        position: 'absolute', left: '0', top: '0', bottom: '0',
        width: `${Math.max(2, Math.min(100, percent))}%`,
        background: pctColor(percent), opacity: '0.55',
        transition: 'width 0.45s ease, background 0.45s ease'
      }
    }),
    h('div', { class: 'mono relative px-1.5 py-0.5 text-right text-xs' }, text)
  ])
}

const columns = computed<DataTableColumns<OverviewRow>>(() => [
  { type: 'expand', renderExpand: (row) => h(NodeDetail, {
      nodeId: row.nodeId, samples: nodeSamples.value.get(row.nodeId) ?? [] }) },
  {
    title: '主机名', key: 'nodeId', minWidth: 150, fixed: 'left' as const,
    render: (r) => h('div', {}, [
      h('span', { class: 'mono text-xs font-medium' }, r.nodeId),
      r.state !== 'ACTIVE' && r.state !== 'ALIVE'
        ? h('span', { class: 'ml-2 text-xs', style: { color: '#E24D42' } }, r.state) : null
    ])
  },
  { title: 'IP', key: 'host', minWidth: 110, render: (r) => h('span', { class: 'mono text-xs' }, r.host || '—') },
  {
    title: '启动(天)', key: 'uptime', width: 90,
    sorter: (a, b) => (a.sample?.os?.uptimeSeconds ?? -1) - (b.sample?.os?.uptimeSeconds ?? -1),
    render: (r) => h('span', { class: 'mono text-xs' }, fmtUptimeDays(r.sample?.os?.uptimeSeconds))
  },
  {
    title: '健康值', key: 'health', width: 92,
    defaultSortOrder: 'descend' as const,
    sorter: (a, b) => (a.health.score ?? -1) - (b.health.score ?? -1),
    render(r) {
      const { bg, text } = healthColor(r.health.score)
      return h(NTooltip, { trigger: 'hover' }, {
        trigger: () => h('div', {
          class: 'mono cursor-default rounded px-1.5 py-0.5 text-center text-xs font-semibold',
          style: { background: bg, color: text }
        }, r.health.score == null ? 'NaN' : r.health.score),
        default: () => r.health.reasons.length ? r.health.reasons.join('；') : '健康'
      })
    }
  },
  {
    title: '内存', key: 'memTotal', width: 84,
    render: (r) => h('span', { class: 'mono text-xs' }, fmtBytes(r.sample?.os?.memTotalBytes))
  },
  {
    title: 'CPU', key: 'cores', width: 60,
    render: (r) => h('span', { class: 'mono text-xs' }, r.sample?.os ? String(r.sample.os.cpuCores) : '—')
  },
  {
    title: '负载', key: 'load1', width: 74,
    sorter: (a, b) => (a.sample?.os?.load1 ?? -1) - (b.sample?.os?.load1 ?? -1),
    render: (r) => h('span', { class: 'mono text-xs' }, fmtLoad(r.sample?.os?.load1))
  },
  {
    title: 'CPU使用率', key: 'cpu', width: 104,
    sorter: (a, b) => (a.sample?.os?.cpuPercent ?? -1) - (b.sample?.os?.cpuPercent ?? -1),
    render: (r) => coloredCell(r.sample?.os?.cpuPercent ?? null, fmtPercent(r.sample?.os?.cpuPercent))
  },
  {
    title: '内存使用率', key: 'memPct', width: 108,
    sorter: (a, b) => (memPercent(a.sample) ?? -1) - (memPercent(b.sample) ?? -1),
    render: (r) => { const p = memPercent(r.sample); return coloredCell(p, fmtPercent(p)) }
  },
  {
    title: 'IOutil', key: 'ioUtil', width: 96,
    sorter: (a, b) => (a.sample?.io?.available ? a.sample.io.utilPercent : -1) - (b.sample?.io?.available ? b.sample.io.utilPercent : -1),
    render: (r) => {
      const io = r.sample?.io
      const v = io?.available ? io.utilPercent : null
      return coloredCell(v, fmtPercent(v))
    }
  },
  {
    title: '分区使用率', key: 'diskPct', width: 108,
    sorter: (a, b) => (diskUsage(a.sample?.mounts ?? null).percent ?? -1) - (diskUsage(b.sample?.mounts ?? null).percent ?? -1),
    render: (r) => {
      const { percent, mount } = diskUsage(r.sample?.mounts ?? null)
      const cell = coloredCell(percent, fmtPercent(percent))
      return mount ? h(NTooltip, { trigger: 'hover' }, {
        trigger: () => cell,
        default: () => `${mount.mountPoint} (${mount.device || mount.fsType || '—'})`
      }) : cell
    }
  },
  {
    title: '磁盘读取', key: 'ioRead', width: 100,
    render: (r) => h('span', { class: 'mono text-xs' },
      r.sample?.io?.available ? fmtRate(r.sample.io.readBytesPerSecond) : '—')
  },
  {
    title: '磁盘写入', key: 'ioWrite', width: 100,
    render: (r) => h('span', { class: 'mono text-xs' },
      r.sample?.io?.available ? fmtRate(r.sample.io.writeBytesPerSecond) : '—')
  },
  {
    title: '连接数', key: 'estab', width: 78,
    render: (r) => h('span', { class: 'mono text-xs' },
      r.sample?.net?.available ? fmtNumber(r.sample.net.tcpEstab) : '—')
  },
  {
    title: 'TCP_tw', key: 'tw', width: 82,
    render: (r) => h('span', { class: 'mono text-xs' },
      r.sample?.net?.available ? fmtNumber(r.sample.net.tcpTw) : '—')
  },
  {
    title: '下载带宽', key: 'rx', width: 100,
    render: (r) => h('span', { class: 'mono text-xs' },
      r.sample?.net?.available ? fmtRate(r.sample.net.rxBytesPerSecond) : '—')
  },
  {
    title: '上传带宽', key: 'tx', width: 100,
    render: (r) => h('span', { class: 'mono text-xs' },
      r.sample?.net?.available ? fmtRate(r.sample.net.txBytesPerSecond) : '—')
  }
])

// ------------------------------------------------------------------
// 生命周期 / 杂项
// ------------------------------------------------------------------

onMounted(() => {
  connect()
  if (timeRange.value !== 'live') loadHistory()
})

onBeforeUnmount(() => {
  streamHandle?.stop()
  streamHandle = null
})

const statusMeta = computed(() => {
  if (paused.value) return { dot: '#f0a020', text: '已暂停', pulse: false }
  if (connected.value) return { dot: '#18a058', text: '实时', pulse: true }
  if (connecting.value) return { dot: '#909399', text: '连接中…', pulse: true }
  return { dot: '#d03050', text: '连接断开 · 5s 自动重连', pulse: true }
})

const statCardStyle = computed(() => ({
  border: `1px solid ${isDark.value ? 'rgba(255,255,255,0.09)' : 'rgba(0,0,0,0.08)'}`,
  background: isDark.value ? '#18181c' : '#ffffff',
  padding: '12px 16px'
}))

const rangeOptions: Array<{ key: typeof timeRange.value; label: string }> = [
  { key: 'live', label: '实时' },
  { key: '30m', label: '近30分钟' },
  { key: '6h', label: '近6小时' },
  { key: '24h', label: '近24小时' },
  { key: '7d', label: '近7天' },
  { key: '30d', label: '近30天' }
]

const chartTitleStyle = computed(() => ({ color: isDark.value ? '#c9cbd1' : '#4a5058' }))
</script>

<template>
  <div class="flex flex-col gap-4">
    <n-card size="small">
      <div class="flex flex-wrap items-center justify-between gap-3">
        <div class="flex items-center gap-3">
          <span class="text-base font-semibold">节点监控</span>
          <span class="text-xs" :style="{ color: isDark ? '#8b8e95' : '#8a8f99' }">
            服务器资源总览 · 主机总数 {{ memberCount }} · 最后更新 {{ lastTimeText }}
          </span>
        </div>
        <div class="flex items-center gap-2">
          <n-radio-group v-model:value="timeRange" size="small">
            <n-radio v-for="opt in rangeOptions" :key="opt.key" :value="opt.key" class="!mr-3">
              {{ opt.label }}
            </n-radio>
          </n-radio-group>
          <div class="flex items-center gap-2 rounded-full px-3 py-1"
               :style="{ background: isDark ? 'rgba(255,255,255,0.05)' : 'rgba(0,0,0,0.04)' }">
            <span class="status-dot" :class="{ pulse: statusMeta.pulse }" :style="{ background: statusMeta.dot }"></span>
            <span class="text-xs" :style="{ color: isDark ? '#c9cbd1' : '#4a5058' }">{{ statusMeta.text }}</span>
          </div>
          <n-tooltip>
            <template #trigger>
              <n-button size="small" quaternary @click="paused = !paused">
                <template #icon><IconPause v-if="!paused" /><IconPlay v-else /></template>
              </n-button>
            </template>
            {{ paused ? '继续接收实时数据' : '暂停刷新（保持连接）' }}
          </n-tooltip>
          <n-tooltip>
            <template #trigger>
              <n-button size="small" quaternary @click="reconnectNow">
                <template #icon><IconRefresh /></template>
              </n-button>
            </template>
            立即重新建立 SSE 连接
          </n-tooltip>
          <n-tooltip v-if="hasPermission('system:monitor:edit')">
            <template #trigger>
              <n-button size="small" quaternary @click="settingsShow = true">
                <template #icon><IconCog /></template>
              </n-button>
            </template>
            监控设置（采集开关/频率/保留期，热生效）
          </n-tooltip>
        </div>
      </div>
    </n-card>

    <div class="grid grid-cols-2 gap-3 md:grid-cols-4">
      <div class="rounded-lg px-4 py-3" :style="statCardStyle">
        <div class="text-xs" :style="{ color: isDark ? '#8b8e95' : '#8a8f99' }">集群节点</div>
        <div class="mono mt-1 text-2xl font-semibold" :style="{ color: isDark ? '#e6e8eb' : '#1f2329' }">{{ memberCount }}</div>
      </div>
      <div class="rounded-lg px-4 py-3" :style="statCardStyle">
        <div class="text-xs" :style="{ color: isDark ? '#8b8e95' : '#8a8f99' }">存活节点</div>
        <div class="mono mt-1 text-2xl font-semibold" style="color: #7EB26D;">{{ aliveCount }}</div>
      </div>
      <div class="rounded-lg px-4 py-3" :style="statCardStyle">
        <div class="text-xs" :style="{ color: isDark ? '#8b8e95' : '#8a8f99' }">异常节点</div>
        <div class="mono mt-1 text-2xl font-semibold" :style="{ color: abnormalCount > 0 ? '#E24D42' : (isDark ? '#e6e8eb' : '#1f2329') }">{{ abnormalCount }}</div>
      </div>
      <div class="rounded-lg px-4 py-3" :style="statCardStyle">
        <div class="text-xs" :style="{ color: isDark ? '#8b8e95' : '#8a8f99' }">监控覆盖</div>
        <div class="mono mt-1 text-2xl font-semibold" :style="{ color: monitoredCount < memberCount ? '#EAB839' : '#7EB26D' }">
          {{ monitoredCount }}/{{ memberCount }}
        </div>
      </div>
    </div>

    <n-card size="small">
      <template #header>
        <span class="text-sm font-medium">服务器资源总览表</span>
      </template>
      <template #header-extra>
        <span class="text-xs" :style="chartTitleStyle">点击行展开节点明细 · 健康值悬停查看罚分原因</span>
      </template>
      <n-data-table
        :columns="columns"
        :data="rows"
        :bordered="false"
        :single-line="false"
        size="small"
        :scroll-x="1620"
        :row-key="(row: OverviewRow) => row.nodeId"
      />
    </n-card>

    <div class="grid grid-cols-1 gap-3 xl:grid-cols-4">
      <n-card size="small">
        <template #header><span class="text-xs font-medium">整体负载与 CPU 使用率</span></template>
        <MonitorChart :option="cpuChartOption" height="240px" />
      </n-card>
      <n-card size="small">
        <template #header><span class="text-xs font-medium">整体内存与使用率</span></template>
        <MonitorChart :option="memChartOption" height="240px" />
      </n-card>
      <n-card size="small">
        <template #header><span class="text-xs font-medium">整体磁盘与使用率</span></template>
        <MonitorChart :option="diskChartOption" height="240px" />
      </n-card>
      <n-card size="small">
        <template #header><span class="text-xs font-medium">整体网络流量</span></template>
        <MonitorChart :option="netChartOption" height="240px" />
      </n-card>
    </div>

    <n-alert v-if="timeRange !== 'live' && historyPoints.length === 0" type="info" :bordered="false" size="small">
      所选区间暂无历史样本（监控启用不足该区间，或数据超出保留期已清理）
    </n-alert>

    <SettingsDrawer v-model:show="settingsShow" />
  </div>
</template>

<style scoped>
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

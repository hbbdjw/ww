<script setup lang="ts">
/**
 * 节点明细（总览表展开行）：分区可用空间表 + stat 块 + 每分钟流量柱 + JVM 面板。
 * 数据源为总览面板的实时帧环形缓冲（按本节点过滤），历史模式同样按帧回看。
 */
import { computed } from 'vue'
import { NCard, NDataTable, NTag, type DataTableColumns } from 'naive-ui'
import type { EChartsCoreOption } from 'echarts/core'
import type { MetricMount, NodeMetricSample } from '@/api/node-monitor'
import { useChartColors } from '../chartTheme'
import { fmtBytes, fmtNumber, fmtPercent, fmtRate, fmtUptimeDays } from './format'
import MonitorChart from './MonitorChart.vue'

const props = defineProps<{
  nodeId: string
  samples: NodeMetricSample[]
}>()

defineOptions({ name: 'NodeDetail' })

const chartColors = useChartColors()

const latest = computed(() =>
  props.samples.length > 0 ? props.samples[props.samples.length - 1] : null)

// ------------------------------------------------------------------
// 分区表
// ------------------------------------------------------------------

const mountColumns: DataTableColumns<MetricMount> = [
  { title: '设备名', key: 'device', minWidth: 140, render: (r) => r.device || '—' },
  { title: '类型', key: 'fsType', width: 80, render: (r) => r.fsType || '—' },
  { title: '分区', key: 'mountPoint', minWidth: 100 },
  { title: '总空间', key: 'totalBytes', width: 100, render: (r) => fmtBytes(r.totalBytes) },
  { title: '剩余空间', key: 'free', width: 100, render: (r) => fmtBytes(r.totalBytes - r.usedBytes) },
  {
    title: '使用率',
    key: 'percent',
    width: 90,
    sorter: (a, b) => mountPercent(a) - mountPercent(b),
    defaultSortOrder: 'descend' as const,
    render: (r) => fmtPercent(mountPercent(r))
  }
]

function mountPercent(m: MetricMount): number {
  return m.totalBytes > 0 ? (m.usedBytes / m.totalBytes) * 100 : 0
}

// ------------------------------------------------------------------
// stat 块（对齐截图绿/黄阈值色）
// ------------------------------------------------------------------

function statBlock(label: string, value: string, tone: 'ok' | 'warn' | 'bad' | 'none' = 'none') {
  const bg = tone === 'ok' ? '#7EB26D' : tone === 'warn' ? '#EAB839' : tone === 'bad' ? '#E24D42' : null
  return { label, value, bg }
}

const statBlocks = computed(() => {
  const s = latest.value
  const os = s?.os
  const io = s?.io
  const jvm = s?.jvm
  const cpu = os ? os.cpuPercent : null
  const ioWait = io?.available ? io.iowaitPercent : null
  return [
    statBlock('运行时间', os && os.uptimeSeconds >= 0
      ? (os.uptimeSeconds > 86400 ? `${(os.uptimeSeconds / 604800).toFixed(1)} weeks` : `${fmtUptimeDays(os.uptimeSeconds)} 天`)
      : '—'),
    statBlock('CPU 核数', os ? String(os.cpuCores) : '—'),
    statBlock('总内存', os ? fmtBytes(os.memTotalBytes) : '—'),
    statBlock('CPU 使用率', fmtPercent(cpu), cpu != null ? (cpu >= 85 ? 'bad' : cpu >= 70 ? 'warn' : 'ok') : 'none'),
    statBlock('CPU iowait', ioWait != null ? fmtPercent(ioWait) : '—',
      ioWait != null ? (ioWait >= 20 ? 'bad' : ioWait >= 5 ? 'warn' : 'ok') : 'none'),
    statBlock('总文件描述符', jvm && jvm.maxFdCount >= 0 ? fmtNumber(jvm.maxFdCount) : '—'),
    statBlock('已用文件描述符', jvm && jvm.openFdCount >= 0 ? fmtNumber(jvm.openFdCount) : '—'),
    statBlock('JVM 线程', jvm ? fmtNumber(jvm.threadCount) : '—')
  ]
})

// ------------------------------------------------------------------
// 每分钟流量柱（近 30 分钟）
// ------------------------------------------------------------------

const trafficOption = computed<EChartsCoreOption>(() => {
  const c = chartColors.value
  const now = Date.now()
  const cutoff = now - 30 * 60_000
  const buckets = new Map<number, { rx: number; tx: number }>()
  for (const s of props.samples) {
    if (s.tsMillis < cutoff || !s.net?.available) continue
    const key = Math.floor(s.tsMillis / 60_000) * 60_000
    const b = buckets.get(key) ?? { rx: 0, tx: 0 }
    b.rx = s.net.rxBytesPerSecond
    b.tx = s.net.txBytesPerSecond
    buckets.set(key, b)
  }
  const keys = [...buckets.keys()].sort((a, b) => a - b)
  return baseBarOption(c, '流量', keys.map(k => [k, buckets.get(k)!.rx] as [number, number]),
    keys.map(k => [k, buckets.get(k)!.tx] as [number, number]), '下载', '上传',
    '#EAB839', '#6ED0E0')
})

// ------------------------------------------------------------------
// JVM 面板：堆 used/max 折线 + GC 耗时柱
// ------------------------------------------------------------------

const jvmOption = computed<EChartsCoreOption>(() => {
  const c = chartColors.value
  const pts = props.samples.filter(s => s.jvm)
  const used = pts.map(s => [s.tsMillis, s.jvm!.heapUsedBytes] as [number, number])
  const max = pts.map(s => [s.tsMillis, s.jvm!.heapMaxBytes] as [number, number])
  const gc = pts.map(s => [s.tsMillis, s.jvm!.gcTimeDeltaMs] as [number, number])
  return {
    backgroundColor: 'transparent',
    animation: false,
    grid: { left: 60, right: 46, top: 34, bottom: 30 },
    legend: {
      top: 2, right: 8, icon: 'roundRect', itemWidth: 14, itemHeight: 3,
      textStyle: { color: c.text, fontSize: 11 }
    },
    tooltip: jvmTooltip(c),
    xAxis: timeAxis(c),
    yAxis: [
      {
        type: 'value', axisLabel: { color: c.subText, fontSize: 10, formatter: (v: number) => fmtBytes(v) },
        splitLine: { lineStyle: { color: c.gridLine, type: 'dashed' } }
      },
      {
        type: 'value', name: 'GC ms', nameTextStyle: { color: c.subText, fontSize: 10 },
        axisLabel: { color: c.subText, fontSize: 10 }, splitLine: { show: false }
      }
    ],
    series: [
      line('堆已用', used, '#EF843C'),
      line('堆上限', max, '#E24D42', true),
      {
        name: 'GC 耗时', type: 'bar' as const, yAxisIndex: 1,
        itemStyle: { color: 'rgba(110,208,224,0.6)' }, data: gc
      }
    ]
  }
})

// ------------------------------------------------------------------
// 公共 option 片段
// ------------------------------------------------------------------

function tooltipStyle(c: ReturnType<typeof useChartColors>['value']) {
  return {
    trigger: 'axis' as const,
    backgroundColor: c.tooltipBg,
    borderColor: c.axisLine,
    borderWidth: 1,
    textStyle: { color: c.text, fontSize: 12 }
  }
}

/** JVM 图混合单位（堆字节 + GC 毫秒），按系列名分别格式化 */
function jvmTooltip(c: ReturnType<typeof useChartColors>['value']) {
  return {
    ...tooltipStyle(c),
    formatter: (params: unknown) => {
      const pts = params as Array<{ seriesName: string; marker: string; value: [number, number] }>
      if (pts.length === 0) return ''
      const time = new Date(pts[0].value[0]).toLocaleTimeString('zh-CN', { hour12: false })
      const lines = pts.map((p) => {
        const raw = p.value[1]
        const text = p.seriesName === 'GC 耗时' ? `${Math.round(raw)} ms` : fmtBytes(raw)
        return `${p.marker}${p.seriesName}&nbsp;&nbsp;<b>${text}</b>`
      })
      return `${time}<br/>${lines.join('<br/>')}`
    }
  }
}

function timeAxis(c: ReturnType<typeof useChartColors>['value']) {
  return {
    type: 'time' as const,
    axisLine: { lineStyle: { color: c.axisLine } },
    axisLabel: {
      color: c.subText, fontSize: 10,
      formatter: (v: number) => new Date(v).toLocaleTimeString('zh-CN', { hour12: false, hour: '2-digit', minute: '2-digit' })
    },
    splitLine: { show: false }
  }
}

function line(name: string, data: [number, number][], color: string, dashed = false) {
  return {
    name, type: 'line' as const, showSymbol: false, smooth: 0.15,
    lineStyle: { width: 2, color, type: dashed ? ('dashed' as const) : ('solid' as const) },
    itemStyle: { color }, data
  }
}

function baseBarOption(
  c: ReturnType<typeof useChartColors>['value'], _title: string,
  a: [number, number][], b: [number, number][], aName: string, bName: string,
  aColor: string, bColor: string
): EChartsCoreOption {
  return {
    backgroundColor: 'transparent',
    animation: false,
    grid: { left: 56, right: 16, top: 34, bottom: 30 },
    legend: {
      top: 2, right: 8, icon: 'roundRect', itemWidth: 14, itemHeight: 3,
      textStyle: { color: c.text, fontSize: 11 }, data: [aName, bName]
    },
    tooltip: { ...tooltipStyle(c), valueFormatter: (v: unknown) => fmtRate(v as number) },
    xAxis: timeAxis(c),
    yAxis: {
      type: 'value',
      axisLabel: { color: c.subText, fontSize: 10, formatter: (v: number) => fmtBytes(v) },
      splitLine: { lineStyle: { color: c.gridLine, type: 'dashed' } }
    },
    series: [
      { name: aName, type: 'bar' as const, itemStyle: { color: aColor }, data: a },
      { name: bName, type: 'bar' as const, itemStyle: { color: bColor }, data: b }
    ]
  }
}
</script>

<template>
  <div class="flex flex-col gap-3 py-2">
    <div v-if="!latest" class="text-sm text-gray-400">暂无实时样本（监控停用或节点不可达）</div>
    <template v-else>
      <div class="grid grid-cols-2 gap-2 md:grid-cols-4 xl:grid-cols-8">
        <div v-for="b in statBlocks" :key="b.label"
             class="rounded px-3 py-2 text-center"
             :style="{ background: b.bg || 'rgba(128,128,128,0.08)' }">
          <div class="truncate text-xs" :style="{ color: b.bg ? '#1b1d22' : '#909399' }">{{ b.label }}</div>
          <div class="mono mt-0.5 truncate text-sm font-semibold"
               :style="{ color: b.bg ? '#1b1d22' : 'inherit' }">{{ b.value }}</div>
        </div>
      </div>

      <div class="grid grid-cols-1 gap-3 xl:grid-cols-2">
        <n-card size="small" embedded>
          <template #header>
            <span class="text-xs font-medium">分区可用空间（物理文件系统）</span>
          </template>
          <n-data-table :columns="mountColumns" :data="latest.mounts ?? []" size="tiny"
                        :bordered="false" :single-line="false" :max-height="180" />
          <div v-if="!latest.mounts?.length" class="py-2 text-center text-xs text-gray-400">
            无挂载数据（OS 采集器关闭或非 Linux 平台）
          </div>
        </n-card>
        <n-card size="small" embedded>
          <template #header>
            <span class="text-xs font-medium">每分钟流量（近 30 分钟）</span>
          </template>
          <MonitorChart :option="trafficOption" height="180px" />
        </n-card>
      </div>

      <n-card size="small" embedded>
        <template #header>
          <span class="text-xs font-medium">JVM（堆 / GC / 线程）</span>
        </template>
        <template #header-extra>
          <n-tag size="tiny" :bordered="false">采样窗口 {{ samples.length }} 点</n-tag>
        </template>
        <MonitorChart :option="jvmOption" height="200px" />
      </n-card>
    </template>
  </div>
</template>

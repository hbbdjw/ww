import type { MetricMount, MonitorNodeEntry, NodeMetricSample } from '@/api/node-monitor'

// ------------------------------------------------------------------
// 格式化：单位对齐 Grafana（二进制 KiB/GiB、速率 B/s 自适应）
// ------------------------------------------------------------------

export function fmtBytes(bytes: number | null | undefined): string {
  if (bytes == null || !Number.isFinite(bytes)) return '—'
  if (Math.abs(bytes) < 1024) return `${Math.round(bytes)} B`
  const units = ['KiB', 'MiB', 'GiB', 'TiB', 'PiB']
  let v = bytes
  let i = -1
  do {
    v /= 1024
    i++
  } while (Math.abs(v) >= 1024 && i < units.length - 1)
  return `${v >= 100 ? Math.round(v) : v.toFixed(1)} ${units[i]}`
}

export function fmtRate(bytesPerSecond: number | null | undefined): string {
  if (bytesPerSecond == null || !Number.isFinite(bytesPerSecond)) return '—'
  return `${fmtBytes(bytesPerSecond)}/s`
}

export function fmtPercent(value: number | null | undefined, digits = 1): string {
  if (value == null || !Number.isFinite(value)) return '—'
  return `${value.toFixed(digits)}%`
}

export function fmtNumber(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—'
  return String(Math.round(value))
}

/** 运行时长 → 天数（对齐截图"启动(天)"列，1 位小数） */
export function fmtUptimeDays(seconds: number | null | undefined): string {
  if (seconds == null || seconds < 0) return '—'
  return (seconds / 86400).toFixed(1)
}

export function fmtLoad(value: number | null | undefined): string {
  if (value == null || value < 0 || !Number.isFinite(value)) return '—'
  return value.toFixed(2)
}

// ------------------------------------------------------------------
// 健康值：100 − 越阈罚分（阈值口径见各行注释），stale/无样本 → null（红块 NaN）
// ------------------------------------------------------------------

export interface HealthResult {
  score: number | null
  /** 触发的罚分原因（明细 tooltip 用） */
  reasons: string[]
}

export function nodeHealth(entry: MonitorNodeEntry): HealthResult {
  const s = entry.sample
  if (entry.stale || !s || !s.os) {
    return { score: null, reasons: ['无实时样本'] }
  }
  let score = 100
  const reasons: string[] = []
  const { os, io, net } = s
  if (os.cpuPercent > 80) {
    score -= 20
    reasons.push(`CPU ${os.cpuPercent.toFixed(0)}% > 80%`)
  }
  const memRatio = os.memTotalBytes > 0 ? (os.memUsedBytes / os.memTotalBytes) * 100 : 0
  if (memRatio > 85) {
    score -= 20
    reasons.push(`内存 ${memRatio.toFixed(0)}% > 85%`)
  }
  const disk = diskUsage(s.mounts)
  if (disk.percent != null && disk.percent > 90) {
    score -= 30
    reasons.push(`分区 ${disk.percent.toFixed(0)}% > 90%`)
  }
  if (os.load1 >= 0 && os.cpuCores > 0 && os.load1 > os.cpuCores) {
    score -= 15
    reasons.push(`负载 ${os.load1.toFixed(1)} > ${os.cpuCores} 核`)
  }
  if (io?.available && io.utilPercent > 80) {
    score -= 10
    reasons.push(`IOutil ${io.utilPercent.toFixed(0)}% > 80%`)
  }
  if (net?.available && net.tcpTw > 10000) {
    score -= 5
    reasons.push(`TCP_tw ${net.tcpTw} > 10000`)
  }
  return { score: Math.max(0, score), reasons }
}

/** 健康值着色阈值（Grafana stat panel 口径）：≥90 绿 / ≥75 黄 / 其余红 */
export function healthColor(score: number | null): { bg: string; text: string } {
  if (score == null) return { bg: '#E24D42', text: '#fff' }
  if (score >= 90) return { bg: '#7EB26D', text: '#1b1d22' }
  if (score >= 75) return { bg: '#EAB839', text: '#1b1d22' }
  return { bg: '#E24D42', text: '#fff' }
}

/** 挂载点中"最满"的一个（总览表分区使用率列口径） */
export function diskUsage(mounts: MetricMount[] | null): { percent: number | null; mount: MetricMount | null } {
  if (!mounts || mounts.length === 0) return { percent: null, mount: null }
  let worst = mounts[0]
  let worstPercent = -1
  for (const m of mounts) {
    if (m.totalBytes <= 0) continue
    const p = (m.usedBytes / m.totalBytes) * 100
    if (p > worstPercent) {
      worstPercent = p
      worst = m
    }
  }
  return worstPercent < 0 ? { percent: null, mount: null } : { percent: worstPercent, mount: worst }
}

/** 样本聚合辅助：内存使用率 */
export function memPercent(sample: NodeMetricSample | null): number | null {
  const os = sample?.os
  if (!os || os.memTotalBytes <= 0) return null
  return (os.memUsedBytes / os.memTotalBytes) * 100
}

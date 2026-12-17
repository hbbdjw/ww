import { get, put, del, requestSSE } from './request'

// ------------------------------------------------------------------
// 类型（与后端 runtime/monitor 帧结构一一对应；null 分节 = 采集器关闭/平台不支持）
// ------------------------------------------------------------------

export interface MetricOs {
  cpuPercent: number
  load1: number
  load5: number
  load15: number
  memTotalBytes: number
  memUsedBytes: number
  memAvailableBytes: number
  uptimeSeconds: number
  cpuCores: number
}

export interface MetricMount {
  device: string
  fsType: string
  mountPoint: string
  totalBytes: number
  usedBytes: number
}

export interface MetricDisk {
  name: string
  readBytesPerSecond: number
  writeBytesPerSecond: number
  utilPercent: number
}

export interface MetricIo {
  available: boolean
  readBytesPerSecond: number
  writeBytesPerSecond: number
  readIops: number
  writeIops: number
  utilPercent: number
  iowaitPercent: number
  disks: MetricDisk[]
}

export interface MetricNic {
  name: string
  rxBytesPerSecond: number
  txBytesPerSecond: number
}

export interface MetricNet {
  available: boolean
  rxBytesPerSecond: number
  txBytesPerSecond: number
  tcpEstab: number
  tcpTw: number
  nics: MetricNic[]
}

export interface MetricJvm {
  heapUsedBytes: number
  heapMaxBytes: number
  gcCountDelta: number
  gcTimeDeltaMs: number
  threadCount: number
  openFdCount: number
  maxFdCount: number
}

export interface NodeMetricSample {
  nodeId: string
  tsMillis: number
  os: MetricOs | null
  mounts: MetricMount[] | null
  io: MetricIo | null
  net: MetricNet | null
  jvm: MetricJvm | null
}

/** SSE 帧中的单节点条目：stale=true 表示样本缺失（监控停用/对端不可达） */
export interface MonitorNodeEntry {
  nodeId: string
  host: string
  state: string
  stale: boolean
  sample: NodeMetricSample | null
}

/** 全集群实时快照帧（GET /rt/monitor/stream） */
export interface MonitorSnapshotFrame {
  timestamp: number
  intervalMs: number
  nodes: MonitorNodeEntry[]
}

/** 历史降采样桶（GET /rt/monitor/history）；null 字段 = 桶内无该指标 */
export interface MetricBucket {
  nodeId: string
  bucketTs: number
  cpuPercent: number | null
  load1: number | null
  memTotalBytes: number | null
  memUsedBytes: number | null
  diskTotalBytes: number | null
  diskUsedBytes: number | null
  ioReadBps: number | null
  ioWriteBps: number | null
  ioUtilPercent: number | null
  iowaitPercent: number | null
  netRxBps: number | null
  netTxBps: number | null
  tcpEstab: number | null
  tcpTw: number | null
  jvmHeapUsedBytes: number | null
  jvmHeapMaxBytes: number | null
  gcCountDelta: number | null
  gcTimeDeltaMs: number | null
  threadCount: number | null
}

export interface MonitorHistoryResponse {
  from: number
  to: number
  stepMs: number
  buckets: MetricBucket[]
}

export interface MonitorConfigValues {
  enabled: boolean
  intervalSeconds: number
  pushIntervalMs: number
  retentionDays: number
  batchSize: number
  flushIntervalMs: number
  historyMaxPoints: number
  configPollMs: number
  diskMounts: string
  collectors: { os: boolean; io: boolean; net: boolean; jvm: boolean }
}

export interface MonitorConfigResponse {
  defaults: MonitorConfigValues
  override: Record<string, unknown> | null
  effective: MonitorConfigValues
  version: number
}

export interface MonitorStreamHandle {
  stop: () => void
}

// ------------------------------------------------------------------
// REST
// ------------------------------------------------------------------

export function monitorHistoryApi(params: {
  from: number
  to: number
  nodeId?: string
  maxPoints?: number
}): Promise<MonitorHistoryResponse> {
  return get<MonitorHistoryResponse>('/rt/monitor/history', params)
}

export function monitorConfigApi(): Promise<MonitorConfigResponse> {
  return get<MonitorConfigResponse>('/api/monitor/config')
}

/** 保存动态覆盖（乐观锁）；409 时抛 Error 且 status=409，data 里带最新 version */
export function saveMonitorConfigApi(version: number, config: Partial<MonitorConfigValues>):
    Promise<{ version: number; effective: MonitorConfigValues }> {
  return put('/api/monitor/config', { version, config })
}

export function resetMonitorConfigApi(version: number):
    Promise<{ version: number; effective: MonitorConfigValues }> {
  return del('/api/monitor/config', { version })
}

// ------------------------------------------------------------------
// SSE：全集群节点指标实时流（断线 5s 自动重连，模式同 api/monitor.ts）
// ------------------------------------------------------------------

const STREAM_RECONNECT_MS = 5000

export function startNodeMonitorStreamApi(
  onFrame: (frame: MonitorSnapshotFrame) => void,
  onConnectionChange?: (connected: boolean) => void
): MonitorStreamHandle {
  const controller = new AbortController()
  let stopped = false
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null
  let buffer = ''

  const handleFrame = (frame: string) => {
    for (const line of frame.split('\n')) {
      if (!line.startsWith('data:')) continue
      const payload = line.slice(5).trim()
      if (!payload || !payload.startsWith('{')) continue
      try {
        const data = JSON.parse(payload) as MonitorSnapshotFrame
        if (data && Array.isArray(data.nodes)) {
          onFrame(data)
          onConnectionChange?.(true)
        }
      } catch {
        // 忽略半帧/非 JSON 注释帧
      }
    }
  }

  const scheduleReconnect = () => {
    if (stopped || reconnectTimer) return
    onConnectionChange?.(false)
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null
      if (!stopped) run()
    }, STREAM_RECONNECT_MS)
  }

  const run = () => {
    buffer = ''
    requestSSE(
      '/rt/monitor/stream',
      (chunk) => {
        buffer += chunk
        let idx: number
        while ((idx = buffer.indexOf('\n\n')) >= 0) {
          const frame = buffer.slice(0, idx)
          buffer = buffer.slice(idx + 2)
          handleFrame(frame)
        }
      },
      () => scheduleReconnect(),
      () => scheduleReconnect(),
      { signal: controller.signal }
    )
  }

  run()

  return {
    stop: () => {
      stopped = true
      if (reconnectTimer) {
        clearTimeout(reconnectTimer)
        reconnectTimer = null
      }
      controller.abort()
    }
  }
}

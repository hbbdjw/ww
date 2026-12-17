import { computed } from 'vue'
import { useTheme } from '@/composables/useTheme'

/** Grafana classic palette：多序列稳定配色 */
export const PALETTE = [
  '#7EB26D', '#EAB839', '#6ED0E0', '#EF843C', '#E24D42',
  '#1F78C1', '#BA43A9', '#705DA0', '#508642', '#CCA300',
  '#447EBC', '#C15C17', '#890F02', '#0A437C', '#6D1F62', '#584477'
]

export function hexToRgba(hex: string, alpha: number): string {
  const r = parseInt(hex.slice(1, 3), 16)
  const g = parseInt(hex.slice(3, 5), 16)
  const b = parseInt(hex.slice(5, 7), 16)
  return `rgba(${r},${g},${b},${alpha})`
}

export interface ChartColors {
  dark: boolean
  text: string
  subText: string
  gridLine: string
  tooltipBg: string
  axisLine: string
}

/** 与主题联动的 ECharts 配色，暗/亮模式自动切换 */
export function useChartColors() {
  const { isDark } = useTheme()
  return computed<ChartColors>(() => {
    const dark = isDark.value
    return {
      dark,
      text: dark ? '#c9cbd1' : '#4a5058',
      subText: dark ? '#8b8e95' : '#8a8f99',
      gridLine: dark ? 'rgba(255,255,255,0.08)' : 'rgba(0,0,0,0.07)',
      tooltipBg: dark ? '#1b1d22' : '#ffffff',
      axisLine: dark ? 'rgba(255,255,255,0.18)' : 'rgba(0,0,0,0.18)'
    }
  })
}

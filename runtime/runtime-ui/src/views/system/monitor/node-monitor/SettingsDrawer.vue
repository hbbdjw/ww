<script setup lang="ts">
/**
 * 监控设置抽屉：读写 rt_cluster_config 动态覆盖（乐观锁）。
 * 保存后全集群 ≤config-poll-ms 生效；409 冲突自动重读最新值并提示，不静默覆盖他人。
 */
import { ref, watch } from 'vue'
import {
  NAlert, NButton, NDivider, NDrawer, NDrawerContent, NForm, NFormItem, NInput,
  NInputNumber, NSpin, NSwitch, NTag, useMessage
} from 'naive-ui'
import {
  monitorConfigApi, resetMonitorConfigApi, saveMonitorConfigApi,
  type MonitorConfigValues
} from '@/api/node-monitor'

const props = defineProps<{ show: boolean }>()
const emit = defineEmits<{ (e: 'update:show', v: boolean): void }>()

const message = useMessage()
const loading = ref(false)
const saving = ref(false)
const version = ref(0)
const hasOverride = ref(false)
const form = ref<MonitorConfigValues | null>(null)

async function load() {
  loading.value = true
  try {
    const resp = await monitorConfigApi()
    version.value = resp.version
    hasOverride.value = resp.override != null
    form.value = JSON.parse(JSON.stringify(resp.effective)) as MonitorConfigValues
  } catch (e: any) {
    message.error(`读取监控配置失败: ${e.message || e}`)
  } finally {
    loading.value = false
  }
}

watch(() => props.show, (open) => {
  if (open) load()
})

async function save() {
  if (!form.value) return
  saving.value = true
  try {
    const resp = await saveMonitorConfigApi(version.value, form.value)
    version.value = resp.version
    hasOverride.value = true
    message.success('已下发集群，各节点最迟 10s 内生效')
  } catch (e: any) {
    if (e.status === 409) {
      message.warning('配置已被他人修改，已重新加载最新值')
      await load()
    } else {
      message.error(`保存失败: ${e.message || e}`)
    }
  } finally {
    saving.value = false
  }
}

async function reset() {
  saving.value = true
  try {
    const resp = await resetMonitorConfigApi(version.value)
    version.value = resp.version
    hasOverride.value = false
    form.value = JSON.parse(JSON.stringify(resp.effective)) as MonitorConfigValues
    message.success('已重置为启动默认值（yml/环境变量）')
  } catch (e: any) {
    if (e.status === 409) {
      message.warning('配置已被他人修改，已重新加载最新值')
      await load()
    } else {
      message.error(`重置失败: ${e.message || e}`)
    }
  } finally {
    saving.value = false
  }
}
</script>

<template>
  <n-drawer :show="props.show" :width="440" placement="right"
            @update:show="(v: boolean) => emit('update:show', v)">
    <n-drawer-content title="监控设置" closable>
      <n-spin :show="loading">
        <n-alert v-if="form" type="info" :bordered="false" class="mb-4" title="生效规则">
          <template #header-extra>
            <n-tag size="tiny" :bordered="false" :type="hasOverride ? 'warning' : 'default'">
              {{ hasOverride ? '动态覆盖中' : '启动默认' }}
            </n-tag>
          </template>
          此处保存的值写入集群配置表并全集群热生效（≤10s）；
          启动默认值来自 application.yml / 环境变量，重置即回落。
        </n-alert>
        <n-form v-if="form" label-placement="left" label-width="120" size="small">
          <n-form-item label="监控总开关">
            <n-switch v-model:value="form.enabled" />
          </n-form-item>
          <n-form-item label="采集间隔(秒)">
            <n-input-number v-model:value="form.intervalSeconds" :min="1" :max="3600"
                            :step="1" class="w-full" />
          </n-form-item>
          <n-form-item label="推送间隔(毫秒)">
            <n-input-number v-model:value="form.pushIntervalMs" :min="1000" :max="60000"
                            :step="1000" class="w-full" />
          </n-form-item>
          <n-form-item label="保留天数">
            <n-input-number v-model:value="form.retentionDays" :min="1" :max="3650"
                            :step="1" class="w-full" />
          </n-form-item>
          <n-form-item label="落库批量(样本)">
            <n-input-number v-model:value="form.batchSize" :min="1" :max="1000"
                            :step="1" class="w-full" />
          </n-form-item>
          <n-form-item label="落库间隔(毫秒)">
            <n-input-number v-model:value="form.flushIntervalMs" :min="1000" :max="600000"
                            :step="1000" class="w-full" />
          </n-form-item>
          <n-form-item label="历史点数上限">
            <n-input-number v-model:value="form.historyMaxPoints" :min="10" :max="2000"
                            :step="10" class="w-full" />
          </n-form-item>
          <n-form-item label="配置轮询(毫秒)">
            <n-input-number v-model:value="form.configPollMs" :min="1000" :max="3600000"
                            :step="1000" class="w-full" />
          </n-form-item>
          <n-form-item label="挂载点白名单">
            <n-input v-model:value="form.diskMounts" placeholder="留空=自动探测；如 /,/data" />
          </n-form-item>
          <n-divider class="!my-2" />
          <n-form-item label="采集器 OS">
            <n-switch v-model:value="form.collectors.os" />
          </n-form-item>
          <n-form-item label="采集器 磁盘IO">
            <n-switch v-model:value="form.collectors.io" />
          </n-form-item>
          <n-form-item label="采集器 网络">
            <n-switch v-model:value="form.collectors.net" />
          </n-form-item>
          <n-form-item label="采集器 JVM">
            <n-switch v-model:value="form.collectors.jvm" />
          </n-form-item>
        </n-form>
      </n-spin>
      <template #footer>
        <div class="flex justify-end gap-3">
          <n-button v-if="hasOverride" secondary size="small" :loading="saving" @click="reset">
            重置为启动默认
          </n-button>
          <n-button type="primary" size="small" :loading="saving" :disabled="!form" @click="save">
            保存并下发
          </n-button>
        </div>
      </template>
    </n-drawer-content>
  </n-drawer>
</template>

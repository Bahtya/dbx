<script setup lang="ts">
import { computed, onMounted, ref } from "vue";
import { useI18n } from "vue-i18n";
import { CheckCircle2, Copy, Loader2 } from "@lucide/vue";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Switch } from "@/components/ui/switch";
import { translateBackendError } from "@/i18n/backend-errors";
import { loadMcpIpcServerSettings, mcpIpcServerStatus, saveMcpIpcServerSettings, type McpIpcServerSettings, type McpIpcServerStatus } from "@/lib/backend/api";

const DEFAULT_PIPE_NAME = "\\\\.\\pipe\\dbx-mcp";
const WINDOWS_PIPE_PREFIX = "\\\\.\\pipe\\";

const { t } = useI18n();

const settings = ref<McpIpcServerSettings>({
  enabled: false,
  pipeName: DEFAULT_PIPE_NAME,
});
const persisted = ref<McpIpcServerSettings | null>(null);
const status = ref<McpIpcServerStatus | null>(null);
const loading = ref(false);
const saving = ref(false);
const errorMessage = ref("");
const copiedKind = ref<"" | "pipe" | "config">("");

function normalizePipeName(raw: string): string {
  const trimmed = raw.trim();
  if (!trimmed) return "";
  if (trimmed.slice(0, WINDOWS_PIPE_PREFIX.length).toLowerCase() === WINDOWS_PIPE_PREFIX.toLowerCase()) {
    return `${WINDOWS_PIPE_PREFIX}${trimmed.slice(WINDOWS_PIPE_PREFIX.length)}`;
  }
  return `${WINDOWS_PIPE_PREFIX}${trimmed}`;
}

function validatePipeName(raw: string): string {
  const trimmed = raw.trim();
  if (!trimmed) {
    return t("settings.mcpIpcValidationPipeRequired");
  }
  const suffix = trimmed.slice(0, WINDOWS_PIPE_PREFIX.length).toLowerCase() === WINDOWS_PIPE_PREFIX.toLowerCase() ? trimmed.slice(WINDOWS_PIPE_PREFIX.length) : trimmed;
  if (!suffix || suffix.length > 200 || suffix === "." || suffix === ".." || suffix.includes("..")) {
    return t("settings.mcpIpcValidationPipeInvalid");
  }
  if (/[\s\\/*?"<>|]/.test(suffix)) {
    return t("settings.mcpIpcValidationPipeInvalid");
  }
  for (let index = 0; index < suffix.length; index += 1) {
    if (suffix.charCodeAt(index) < 32) {
      return t("settings.mcpIpcValidationPipeInvalid");
    }
  }
  return "";
}

const isSupported = computed(() => status.value?.supported ?? true);
const draftValidationError = computed(() => {
  if (!settings.value.enabled) return "";
  return validatePipeName(settings.value.pipeName);
});

const hasUnsavedChanges = computed(() => {
  if (!persisted.value) return false;
  return settings.value.enabled !== persisted.value.enabled || normalizePipeName(settings.value.pipeName) !== normalizePipeName(persisted.value.pipeName);
});

const activePipeName = computed(() => status.value?.pipeName || normalizePipeName(settings.value.pipeName) || DEFAULT_PIPE_NAME);
const clientCommand = computed(() => status.value?.clientCommand || "dbx-mcp-ipc-client.exe");

const clientConfigJson = computed(() => {
  if (!status.value?.enabled) return "";
  const entry: { command: string; args?: string[] } = {
    command: clientCommand.value,
  };
  if (activePipeName.value !== DEFAULT_PIPE_NAME) {
    entry.args = ["--pipe", activePipeName.value];
  }
  return JSON.stringify({ mcpServers: { dbx: entry } }, null, 2);
});

async function loadStatus() {
  loading.value = true;
  errorMessage.value = "";
  try {
    const [loadedSettings, loadedStatus] = await Promise.all([loadMcpIpcServerSettings(), mcpIpcServerStatus()]);
    const normalized: McpIpcServerSettings = {
      enabled: loadedSettings.enabled,
      pipeName: loadedSettings.pipeName || DEFAULT_PIPE_NAME,
    };
    settings.value = { ...normalized };
    persisted.value = { ...normalized };
    status.value = loadedStatus;
  } catch (error) {
    errorMessage.value = translateBackendError(t, error);
  } finally {
    loading.value = false;
  }
}

async function applySettings() {
  if (draftValidationError.value) return;
  saving.value = true;
  errorMessage.value = "";
  const nextSettings: McpIpcServerSettings = {
    enabled: settings.value.enabled,
    pipeName: normalizePipeName(settings.value.pipeName) || DEFAULT_PIPE_NAME,
  };
  try {
    const nextStatus = await saveMcpIpcServerSettings(nextSettings);
    settings.value = { ...nextSettings };
    persisted.value = { ...nextSettings };
    status.value = nextStatus;
  } catch (error) {
    errorMessage.value = translateBackendError(t, error);
  } finally {
    saving.value = false;
  }
}

async function copyText(kind: "pipe" | "config", text: string) {
  if (!text) return;
  try {
    await navigator.clipboard.writeText(text);
    copiedKind.value = kind;
    setTimeout(() => {
      if (copiedKind.value === kind) {
        copiedKind.value = "";
      }
    }, 1500);
  } catch {
    // Clipboard access may be unavailable in restricted test environments.
  }
}

onMounted(() => {
  void loadStatus();
});
</script>

<template>
  <div class="space-y-4">
    <div class="settings-item rounded-md border bg-muted/20 p-4" :class="{ 'settings-item-disabled': loading || saving || !isSupported }">
      <div class="flex items-start justify-between gap-4">
        <div class="space-y-1">
          <div class="flex items-center gap-2">
            <Label class="text-base">{{ t("settings.mcpIpcServiceTitle") }}</Label>
            <Badge :variant="status?.running ? 'default' : 'outline'">
              {{ !isSupported ? t("settings.mcpIpcStatusLabelUnsupported") : status?.running ? t("settings.mcpIpcStatusLabelRunning") : settings.enabled ? t("settings.mcpIpcStatusLabelNotRunning") : t("settings.mcpIpcStatusLabelDisabled") }}
            </Badge>
          </div>
          <p class="text-xs leading-relaxed text-muted-foreground">{{ t("settings.mcpIpcServiceDescription") }}</p>
        </div>
        <Switch id="mcp-ipc-enabled" v-model="settings.enabled" :disabled="loading || saving || !isSupported" />
      </div>
    </div>

    <div v-if="!isSupported" class="rounded-md border border-dashed px-4 py-3 text-xs text-muted-foreground">
      {{ t("settings.mcpIpcUnsupportedHint") }}
    </div>

    <template v-else-if="settings.enabled">
      <section class="space-y-3 rounded-md border p-4">
        <div>
          <h4 class="text-sm font-medium">{{ t("settings.mcpIpcPipeTitle") }}</h4>
          <p class="mt-1 text-xs text-muted-foreground">{{ t("settings.mcpIpcPipeHint") }}</p>
        </div>
        <div class="space-y-1.5">
          <Label for="mcp-ipc-pipe-name">{{ t("settings.mcpIpcPipeNameLabel") }}</Label>
          <Input id="mcp-ipc-pipe-name" v-model="settings.pipeName" :disabled="saving" :placeholder="t('settings.mcpIpcPipeNamePlaceholder')" />
        </div>
      </section>

      <div v-if="draftValidationError" class="rounded-md border border-destructive/30 bg-destructive/5 px-3 py-2 text-xs text-destructive">
        {{ draftValidationError }}
      </div>
      <div v-if="errorMessage" class="rounded-md border border-destructive/30 bg-destructive/5 px-3 py-2 text-xs text-destructive">
        {{ errorMessage }}
      </div>

      <div class="flex flex-col gap-3 rounded-md border bg-muted/20 p-3 sm:flex-row sm:items-center sm:justify-between">
        <p class="text-xs text-muted-foreground">
          {{ hasUnsavedChanges ? t("settings.mcpIpcUnsavedChangesHint") : t("settings.mcpIpcSaveHint") }}
        </p>
        <div class="flex shrink-0 justify-end gap-2">
          <Button type="button" variant="outline" size="sm" :disabled="loading || saving" @click="loadStatus">
            {{ t("settings.mcpIpcReloadStatus") }}
          </Button>
          <Button type="button" :disabled="loading || saving || Boolean(draftValidationError)" @click="applySettings">
            <Loader2 v-if="saving" class="mr-2 h-4 w-4 animate-spin" />
            {{ t("settings.mcpIpcApply") }}
          </Button>
        </div>
      </div>
    </template>

    <div v-else class="flex flex-col gap-3 rounded-md border border-dashed px-4 py-3 text-xs text-muted-foreground sm:flex-row sm:items-center sm:justify-between">
      <p>{{ t("settings.mcpIpcDisabledHint") }}</p>
      <div class="flex shrink-0 justify-end gap-2">
        <Button type="button" :disabled="loading || saving" @click="applySettings">
          <Loader2 v-if="saving" class="mr-2 h-4 w-4 animate-spin" />
          {{ t("settings.mcpIpcApply") }}
        </Button>
      </div>
    </div>

    <div v-if="status?.lastError" class="rounded-md border border-amber-500/30 bg-amber-500/5 px-3 py-2 text-xs text-amber-700 dark:text-amber-300">
      {{ status.lastError }}
    </div>

    <section v-if="status?.enabled" class="space-y-3 rounded-md border p-4">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <div class="flex items-center gap-2 text-sm font-medium">
          <span class="h-2 w-2 rounded-full" :class="status.running ? 'bg-green-500' : 'bg-amber-500'" />
          {{ status.running ? t("settings.mcpIpcConnectionInfoTitle") : t("settings.mcpIpcServiceNotRunning") }}
        </div>
        <Badge variant="outline" class="font-normal">{{ status.running ? t("settings.mcpIpcRunningConfigBadge") : t("settings.mcpIpcLastStatusBadge") }}</Badge>
      </div>

      <div class="space-y-1">
        <Label>{{ t("settings.mcpIpcPipeEndpointLabel") }}</Label>
        <div class="flex min-w-0 items-center gap-2">
          <code class="min-w-0 flex-1 overflow-x-auto rounded border bg-background px-2 py-1.5 text-xs">{{ activePipeName }}</code>
          <Button type="button" variant="outline" size="icon" :title="t('common.copy')" @click="copyText('pipe', activePipeName)">
            <CheckCircle2 v-if="copiedKind === 'pipe'" class="h-3.5 w-3.5 text-green-500" />
            <Copy v-else class="h-3.5 w-3.5" />
          </Button>
        </div>
      </div>

      <div class="space-y-1">
        <Label>{{ t("settings.mcpIpcClientBinaryLabel") }}</Label>
        <code class="block overflow-x-auto rounded border bg-background px-2 py-1.5 text-xs">{{ clientCommand }}</code>
        <p v-if="!status.clientCommand" class="text-[11px] text-amber-700 dark:text-amber-300">
          {{ t("settings.mcpIpcClientBinaryMissingHint") }}
        </p>
      </div>

      <details v-if="clientConfigJson" class="rounded border bg-muted/20 p-3 text-xs" open>
        <summary class="cursor-pointer font-medium">{{ t("settings.mcpIpcClientConfigTitle") }}</summary>
        <div class="mt-3 space-y-2">
          <div class="flex justify-end">
            <Button type="button" variant="outline" size="sm" :title="t('common.copy')" @click="copyText('config', clientConfigJson)">
              <CheckCircle2 v-if="copiedKind === 'config'" class="mr-1 h-3.5 w-3.5 text-green-500" />
              <Copy v-else class="mr-1 h-3.5 w-3.5" />
              {{ t("common.copy") }}
            </Button>
          </div>
          <pre class="max-h-48 overflow-auto rounded border bg-background p-2 text-[11px] whitespace-pre-wrap">{{ clientConfigJson }}</pre>
          <p class="text-[11px] text-muted-foreground">{{ t("settings.mcpIpcClientConfigHint") }}</p>
        </div>
      </details>

      <details v-if="status.recentLogs.length" class="text-xs">
        <summary class="cursor-pointer text-muted-foreground">{{ t("settings.mcpIpcLogsTitle") }}</summary>
        <pre class="mt-2 max-h-40 overflow-auto rounded border bg-background p-2 text-[11px] whitespace-pre-wrap">{{ status.recentLogs.join("\n") }}</pre>
      </details>
    </section>
  </div>
</template>

// @vitest-environment happy-dom

import { createApp, nextTick, type App } from "vue";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const { mockLoadMcpIpcServerSettings, mockSaveMcpIpcServerSettings, mockMcpIpcServerStatus } = vi.hoisted(() => ({
  mockLoadMcpIpcServerSettings: vi.fn(),
  mockSaveMcpIpcServerSettings: vi.fn(),
  mockMcpIpcServerStatus: vi.fn(),
}));

vi.mock("vue-i18n", () => ({
  useI18n: () => ({
    t: (key: string) => key,
  }),
}));

vi.mock("@/lib/backend/api", () => ({
  loadMcpIpcServerSettings: mockLoadMcpIpcServerSettings,
  saveMcpIpcServerSettings: mockSaveMcpIpcServerSettings,
  mcpIpcServerStatus: mockMcpIpcServerStatus,
}));

import McpIpcServerSection from "@/components/settings/McpIpcServerSection.vue";

let harness: { app: App<Element>; root: HTMLElement } | null = null;

async function flushPromises() {
  await Promise.resolve();
  await Promise.resolve();
  await nextTick();
  await Promise.resolve();
  await nextTick();
}

function mountSection() {
  const root = document.createElement("div");
  document.body.appendChild(root);
  const app = createApp(McpIpcServerSection);
  app.mount(root);
  harness = { app, root };
  return root;
}

beforeEach(() => {
  vi.clearAllMocks();
});

afterEach(() => {
  harness?.app?.unmount();
  harness = null;
  document.body.innerHTML = "";
});

describe("McpIpcServerSection", () => {
  it("loads settings, enables Named Pipe IPC, validates pipe name, and renders client config", async () => {
    mockLoadMcpIpcServerSettings.mockResolvedValue({
      enabled: false,
      pipeName: "\\\\.\\pipe\\dbx-mcp",
    });
    mockMcpIpcServerStatus.mockResolvedValue({
      supported: true,
      enabled: false,
      running: false,
      pipeName: null,
      clientCommand: "C:\\Program Files\\DBX\\dbx-mcp-ipc-client.exe",
      dataDir: "C:\\Users\\test\\AppData\\Roaming\\com.dbx.app",
      lastError: null,
      recentLogs: [],
    });
    mockSaveMcpIpcServerSettings.mockResolvedValue({
      supported: true,
      enabled: true,
      running: true,
      pipeName: "\\\\.\\pipe\\dbx-custom",
      clientCommand: "C:\\Program Files\\DBX\\dbx-mcp-ipc-client.exe",
      dataDir: "C:\\Users\\test\\AppData\\Roaming\\com.dbx.app",
      lastError: null,
      recentLogs: ["MCP IPC service started on \\\\.\\pipe\\dbx-custom"],
    });

    const root = mountSection();
    await flushPromises();

    expect(root.textContent).toContain("settings.mcpIpcStatusLabelDisabled");

    const toggle = root.querySelector("#mcp-ipc-enabled") as HTMLButtonElement | null;
    expect(toggle).not.toBeNull();
    toggle!.click();
    await nextTick();

    const pipeInput = root.querySelector("#mcp-ipc-pipe-name") as HTMLInputElement | null;
    expect(pipeInput).not.toBeNull();

    pipeInput!.value = "bad pipe*";
    pipeInput!.dispatchEvent(new Event("input"));
    await nextTick();
    expect(root.textContent).toContain("settings.mcpIpcValidationPipeInvalid");

    pipeInput!.value = "dbx-custom";
    pipeInput!.dispatchEvent(new Event("input"));
    await nextTick();
    expect(root.textContent).not.toContain("settings.mcpIpcValidationPipeInvalid");

    const applyButton = Array.from(root.querySelectorAll("button")).find((el) => el.textContent?.includes("settings.mcpIpcApply"));
    expect(applyButton).toBeTruthy();
    applyButton!.click();
    await flushPromises();

    expect(mockSaveMcpIpcServerSettings).toHaveBeenCalledWith({
      enabled: true,
      pipeName: "\\\\.\\pipe\\dbx-custom",
    });
    expect(root.textContent).toContain("settings.mcpIpcStatusLabelRunning");
    expect(root.textContent).toContain('"command": "C:\\\\Program Files\\\\DBX\\\\dbx-mcp-ipc-client.exe"');
    expect(root.textContent).toContain('"--pipe"');
    expect(root.textContent).toContain('"\\\\\\\\.\\\\pipe\\\\dbx-custom"');
  });

  it("shows Windows-only notice when platform is unsupported", async () => {
    mockLoadMcpIpcServerSettings.mockResolvedValue({
      enabled: false,
      pipeName: "\\\\.\\pipe\\dbx-mcp",
    });
    mockMcpIpcServerStatus.mockResolvedValue({
      supported: false,
      enabled: false,
      running: false,
      pipeName: null,
      clientCommand: null,
      dataDir: "/tmp/dbx",
      lastError: null,
      recentLogs: [],
    });

    const root = mountSection();
    await flushPromises();

    expect(root.textContent).toContain("settings.mcpIpcStatusLabelUnsupported");
    expect(root.textContent).toContain("settings.mcpIpcUnsupportedHint");
    const toggle = root.querySelector("#mcp-ipc-enabled") as HTMLButtonElement | null;
    expect(toggle?.disabled).toBe(true);
  });
});

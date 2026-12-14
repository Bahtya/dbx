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
  it("loads settings, enables Named Pipe IPC, updates nodeName & derived pipe, and renders router config", async () => {
    mockLoadMcpIpcServerSettings.mockResolvedValue({
      enabled: false,
      nodeName: "default",
      pipeName: "\\\\.\\pipe\\dbx-mcp",
    });
    mockMcpIpcServerStatus.mockResolvedValue({
      supported: true,
      enabled: false,
      running: false,
      nodeName: null,
      pipeName: null,
      pid: 1001,
      clientCommand: "C:\\Program Files\\DBX\\dbx-mcp-ipc-client.exe",
      dataDir: "C:\\Users\\test\\AppData\\Roaming\\com.dbx.app",
      lastError: null,
      recentLogs: [],
      activeNodes: [],
    });
    mockSaveMcpIpcServerSettings.mockResolvedValue({
      supported: true,
      enabled: true,
      running: true,
      nodeName: "prod-ssh",
      pipeName: "\\\\.\\pipe\\dbx-mcp-prod-ssh",
      pid: 1001,
      clientCommand: "C:\\Program Files\\DBX\\dbx-mcp-ipc-client.exe",
      dataDir: "C:\\Users\\test\\AppData\\Roaming\\com.dbx.app",
      lastError: null,
      recentLogs: ["MCP IPC node 'prod-ssh' started on \\\\.\\pipe\\dbx-mcp-prod-ssh"],
      activeNodes: [
        {
          nodeName: "prod-ssh",
          pipeName: "\\\\.\\pipe\\dbx-mcp-prod-ssh",
          pid: 1001,
          dataDir: "C:\\Users\\test\\AppData\\Roaming\\com.dbx.app",
          startedAt: "2026-12-14T00:00:00Z",
        },
        {
          nodeName: "dev",
          pipeName: "\\\\.\\pipe\\dbx-mcp-dev",
          pid: 1002,
          dataDir: "C:\\Users\\test\\AppData\\Roaming\\com.dbx.app",
          startedAt: "2026-12-14T00:01:00Z",
        },
      ],
    });

    const root = mountSection();
    await flushPromises();

    expect(root.textContent).toContain("settings.mcpIpcStatusLabelDisabled");

    const toggle = root.querySelector("#mcp-ipc-enabled") as HTMLButtonElement | null;
    expect(toggle).not.toBeNull();
    toggle!.click();
    await nextTick();

    const nodeInput = root.querySelector("#mcp-ipc-node-name") as HTMLInputElement | null;
    const pipeInput = root.querySelector("#mcp-ipc-pipe-name") as HTMLInputElement | null;
    expect(nodeInput).not.toBeNull();
    expect(pipeInput).not.toBeNull();

    nodeInput!.value = "bad node/";
    nodeInput!.dispatchEvent(new Event("input"));
    await nextTick();
    expect(root.textContent).toContain("settings.mcpIpcValidationNodeInvalid");

    nodeInput!.value = "prod-ssh";
    nodeInput!.dispatchEvent(new Event("input"));
    await nextTick();
    expect(root.textContent).not.toContain("settings.mcpIpcValidationNodeInvalid");
    expect(pipeInput!.value).toBe("\\\\.\\pipe\\dbx-mcp-prod-ssh");

    const applyButton = Array.from(root.querySelectorAll("button")).find((el) => el.textContent?.includes("settings.mcpIpcApply"));
    expect(applyButton).toBeTruthy();
    applyButton!.click();
    await flushPromises();

    expect(mockSaveMcpIpcServerSettings).toHaveBeenCalledWith({
      enabled: true,
      nodeName: "prod-ssh",
      pipeName: "\\\\.\\pipe\\dbx-mcp-prod-ssh",
    });
    expect(root.textContent).toContain("settings.mcpIpcStatusLabelRunning");
    expect(root.textContent).toContain("prod-ssh");
    expect(root.textContent).toContain("dev");
    expect(root.textContent).toContain("settings.mcpIpcCurrentInstanceBadge");
    expect(root.textContent).toContain('"command": "C:\\\\Program Files\\\\DBX\\\\dbx-mcp-ipc-client.exe"');
  });

  it("shows Windows-only notice when platform is unsupported", async () => {
    mockLoadMcpIpcServerSettings.mockResolvedValue({
      enabled: false,
      nodeName: "default",
      pipeName: "\\\\.\\pipe\\dbx-mcp",
    });
    mockMcpIpcServerStatus.mockResolvedValue({
      supported: false,
      enabled: false,
      running: false,
      nodeName: null,
      pipeName: null,
      pid: 1001,
      clientCommand: null,
      dataDir: "/tmp/dbx",
      lastError: null,
      recentLogs: [],
      activeNodes: [],
    });

    const root = mountSection();
    await flushPromises();

    expect(root.textContent).toContain("settings.mcpIpcStatusLabelUnsupported");
    expect(root.textContent).toContain("settings.mcpIpcUnsupportedHint");
    const toggle = root.querySelector("#mcp-ipc-enabled") as HTMLButtonElement | null;
    expect(toggle?.disabled).toBe(true);
  });
});

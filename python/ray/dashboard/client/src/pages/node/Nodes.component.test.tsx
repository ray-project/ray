import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import React from "react";
import { NodeDetail } from "../../type/node";
import { TEST_APP_WRAPPER } from "../../util/test-utils";
import { useNodeList } from "./hook/useNodeList";
import Nodes from "./index";

jest.mock("./hook/useNodeList");
jest.mock("./NodeRow", () => ({
  NodeRows: () => null,
}));

const mockUseNodeList = useNodeList as jest.MockedFunction<typeof useNodeList>;

const makeNode = (
  nodeId: string,
  extra: Partial<NodeDetail> = {},
): NodeDetail & { logicalResources: string } =>
  ({
    hostname: nodeId,
    ip: "10.0.0.1",
    cpu: 0,
    state: "ALIVE",
    logicalResources: "",
    raylet: {
      nodeId,
      state: "ALIVE",
      isHeadNode: false,
      numWorkers: 0,
      pid: 1,
      startTime: 0,
      terminateTime: -1,
      brpcPort: 0,
      nodeManagerPort: 0,
      objectStoreAvailableMemory: 0,
      objectStoreUsedMemory: 0,
    },
    ...extra,
  } as NodeDetail & { logicalResources: string });

const baseHookState = {
  msg: "",
  isLoading: false,
  isRefreshing: false,
  onSwitchChange: jest.fn(),
  changeFilter: jest.fn(),
  page: { pageSize: 10, pageNo: 1 },
  setPage: jest.fn(),
  sorterKey: "",
  setSortKey: jest.fn(),
  setOrderDesc: jest.fn(),
  mode: "table",
  setMode: jest.fn(),
};

describe("Nodes accelerator columns", () => {
  it("keeps TPUs and HBM columns visible when filtering leaves only CPU nodes", () => {
    const cpuNode = makeNode("head");
    const tpuNode = makeNode("tpu-0", {
      tpus: [
        {
          name: "123-0",
          index: 0,
          tpuType: "v6e",
          tpuTopology: "2x2",
          memoryUsed: 0,
          memoryTotal: 0,
        },
      ],
    });

    mockUseNodeList.mockReturnValue({
      ...baseHookState,
      nodeList: [cpuNode],
      originalNodes: [cpuNode, tpuNode],
    });

    render(<Nodes />, { wrapper: TEST_APP_WRAPPER });

    expect(screen.getByText("TPUs")).toBeInTheDocument();
    expect(screen.getByText("HBM")).toBeInTheDocument();
  });

  it("shows TPU header tooltips and detects tpuRuntime-only nodes", async () => {
    const user = userEvent.setup();
    const runtimeOnlyNode = makeNode("tpu-rt", {
      tpuRuntime: [
        {
          index: 4,
          name: "123-4",
          tpuType: "tpu7x",
          tpuTopology: "2x2x2",
          memoryUsed: 1024,
          memoryTotal: 4096,
        },
      ],
    });

    mockUseNodeList.mockReturnValue({
      ...baseHookState,
      nodeList: [runtimeOnlyNode],
      originalNodes: [runtimeOnlyNode],
    });

    render(<Nodes />, { wrapper: TEST_APP_WRAPPER });

    const tpuHeader = screen.getByText("TPUs").closest("th");
    const hbmHeader = screen.getByText("HBM").closest("th");
    expect(tpuHeader).not.toBeNull();
    expect(hbmHeader).not.toBeNull();

    const tpuIcon = tpuHeader?.querySelector("svg");
    const hbmIcon = hbmHeader?.querySelector("svg");
    expect(tpuIcon).not.toBeNull();
    expect(hbmIcon).not.toBeNull();

    if (tpuIcon) {
      await user.hover(tpuIcon);
      expect(
        await screen.findByText(/TPU_DEVICE_PLUGIN_ADDR/),
      ).toBeInTheDocument();
      expect(screen.getByText(/PCI-BDF/)).toBeInTheDocument();
      await user.unhover(tpuIcon);
    }

    if (hbmIcon) {
      await user.hover(hbmIcon);
      expect(await screen.findByText(/Bandwidth %/)).toBeInTheDocument();
      expect(screen.getByText(/unbracketed ID N rows/)).toBeInTheDocument();
      expect(screen.getByText(/slice collective/)).toBeInTheDocument();
      expect(screen.queryByText(/BW %/)).not.toBeInTheDocument();
      expect(screen.queryByText(/\[rt-N\]/)).not.toBeInTheDocument();
    }
  });

  it("shows updated Accelerator Memory header tooltip on mixed GPU and TPU clusters", async () => {
    const user = userEvent.setup();
    const gpuNode = makeNode("gpu-0", {
      gpus: [
        {
          uuid: "gpu-0",
          name: "A100",
          index: 0,
          memoryUsed: 100,
          memoryTotal: 1000,
        },
      ],
    });
    const tpuNode = makeNode("tpu-0", {
      tpus: [
        {
          name: "123-0",
          index: 0,
          tpuType: "v6e",
          tpuTopology: "2x2",
          memoryUsed: 0,
          memoryTotal: 0,
        },
      ],
    });

    mockUseNodeList.mockReturnValue({
      ...baseHookState,
      nodeList: [gpuNode, tpuNode],
      originalNodes: [gpuNode, tpuNode],
    });

    render(<Nodes />, { wrapper: TEST_APP_WRAPPER });

    const memHeader = screen.getByText("Accelerator Memory").closest("th");
    const memIcon = memHeader?.querySelector("svg");
    expect(memIcon).not.toBeNull();

    if (memIcon) {
      await user.hover(memIcon);
      expect(await screen.findByText(/Bandwidth %/)).toBeInTheDocument();
      expect(screen.getByText(/unbracketed ID N rows/)).toBeInTheDocument();
      expect(screen.getByText(/slice collective/)).toBeInTheDocument();
    }
  });

  it("leaves GRAM header without a help tooltip on GPU-only clusters", () => {
    const gpuNode = makeNode("gpu-0", {
      gpus: [
        {
          uuid: "gpu-0",
          name: "A100",
          index: 0,
          memoryUsed: 100,
          memoryTotal: 1000,
        },
      ],
    });

    mockUseNodeList.mockReturnValue({
      ...baseHookState,
      nodeList: [gpuNode],
      originalNodes: [gpuNode],
    });

    render(<Nodes />, { wrapper: TEST_APP_WRAPPER });

    const gramHeader = screen.getByText("GRAM").closest("th");
    expect(gramHeader).not.toBeNull();
    expect(gramHeader?.querySelector("svg")).toBeNull();
  });
});

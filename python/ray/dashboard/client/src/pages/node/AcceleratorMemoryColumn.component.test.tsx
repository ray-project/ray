import { render, screen } from "@testing-library/react";
import React from "react";
import { GPUStats, NodeDetail, NPUStats } from "../../type/node";
import { TEST_APP_WRAPPER } from "../../util/test-utils";
import {
  NodeAcceleratorMemory,
  WorkerAcceleratorMemory,
} from "./AcceleratorMemoryColumn";

const NPU_WITHOUT_HBM: NPUStats = {
  index: 0,
  cardId: 0,
  deviceId: 0,
  name: "Ascend NPU",
  processesPids: [
    {
      pid: 123,
      npuMemoryUsage: 32 * 1024 * 1024,
    },
  ],
};

// A GPU with no separate memory pool (e.g. a unified-memory part such as GB10):
// NVML returns NVML_ERROR_NOT_SUPPORTED for the device memory query, so both
// device-level figures are null, while the per-process APIs still report real
// `usedGpuMemory` for any process on the device.
const UNIFIED_MEMORY_GPU: GPUStats = {
  uuid: "gpu-1",
  name: "NVIDIA GB10",
  index: 0,
  utilizationGpu: 30,
  memoryUsed: null,
  memoryTotal: null,
  processesPids: [{ pid: 1234, gpuMemoryUsage: 245 }],
};

describe("AcceleratorMemoryColumn", () => {
  it("renders N/A instead of an invalid bar when node HBM data is missing", () => {
    const { container } = render(
      <NodeAcceleratorMemory
        node={{ npus: [NPU_WITHOUT_HBM] } as NodeDetail}
      />,
      { wrapper: TEST_APP_WRAPPER },
    );

    expect(screen.getByText("N/A")).toBeInTheDocument();
    expect(screen.queryByText("/")).not.toBeInTheDocument();
    expect(container.innerHTML).not.toContain("NaN");
  });

  it("renders process memory without a ratio bar when total HBM is missing", () => {
    const { container } = render(
      <WorkerAcceleratorMemory workerPID={123} npus={[NPU_WITHOUT_HBM]} />,
      { wrapper: TEST_APP_WRAPPER },
    );

    expect(screen.getByText("32.00MB")).toBeInTheDocument();
    expect(screen.queryByText("N/A")).not.toBeInTheDocument();
    expect(screen.queryByText("/")).not.toBeInTheDocument();
    expect(container.innerHTML).not.toContain("NaN");
  });

  it("renders N/A when a GPU reports no memory pool", () => {
    const { container } = render(
      <NodeAcceleratorMemory
        node={{ gpus: [UNIFIED_MEMORY_GPU] } as NodeDetail}
      />,
      { wrapper: TEST_APP_WRAPPER },
    );

    expect(screen.getByText("N/A")).toBeInTheDocument();
    expect(container.innerHTML).not.toContain("NaN");
    expect(container.innerHTML).not.toContain("null");
  });

  it("renders a used/total ratio when a GPU reports memory", () => {
    render(
      <NodeAcceleratorMemory
        node={
          {
            gpus: [
              { ...UNIFIED_MEMORY_GPU, memoryUsed: 1024, memoryTotal: 4096 },
            ],
          } as NodeDetail
        }
      />,
      { wrapper: TEST_APP_WRAPPER },
    );

    expect(screen.getByText("1.00GB/4.00GB")).toBeInTheDocument();
    expect(screen.queryByText("N/A")).not.toBeInTheDocument();
  });

  it("renders GPU process memory when the device total is unknown", () => {
    // The worker row gets a real per-process figure even though the device
    // total is null, so it must show the measurement rather than N/A.
    render(
      <WorkerAcceleratorMemory workerPID={1234} gpus={[UNIFIED_MEMORY_GPU]} />,
      { wrapper: TEST_APP_WRAPPER },
    );

    expect(screen.getByText("245.00MB")).toBeInTheDocument();
    expect(screen.queryByText("N/A")).not.toBeInTheDocument();
  });

  it("renders N/A when the worker has no process on the GPU", () => {
    render(
      <WorkerAcceleratorMemory workerPID={9999} gpus={[UNIFIED_MEMORY_GPU]} />,
      { wrapper: TEST_APP_WRAPPER },
    );

    expect(screen.getByText("N/A")).toBeInTheDocument();
  });
});

import {
  render,
  screen,
  waitForElementToBeRemoved,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import React from "react";
import {
  GPUStats,
  NodeDetail,
  NPUStats,
  TPURuntimeStats,
  TPUStats,
} from "../../type/node";
import { TEST_APP_WRAPPER } from "../../util/test-utils";
import {
  getSumAcceleratorMemoryUsage,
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

  it("renders aligned TPU HBM capacity bar and enriched tooltip", async () => {
    const user = userEvent.setup();
    const tpus: TPUStats[] = [
      {
        name: "12345-0",
        index: 0,
        tpuType: "v6e",
        tpuTopology: "1x1",
        tensorcoreUtilization: 50,
        hbmUtilization: 33.4,
        dutyCycle: 91.5,
        memoryUsed: 16 * 1024 ** 3,
        memoryTotal: 32 * 1024 ** 3,
      },
    ];

    render(<NodeAcceleratorMemory node={{ tpus } as NodeDetail} />, {
      wrapper: TEST_APP_WRAPPER,
    });

    expect(screen.getByText("[0]:")).toBeInTheDocument();
    await user.hover(screen.getByText("16.00GB/32.00GB"));

    expect(await screen.findByText("Name: 12345-0")).toBeInTheDocument();
    expect(screen.getByText("HBM: 16.00GB/32.00GB")).toBeInTheDocument();
    expect(screen.getByText("Duty Cycle: 91.5%")).toBeInTheDocument();
    expect(screen.getByText("HBM Bandwidth: 33.4%")).toBeInTheDocument();
  });

  it("renders separate ID N rows for unaligned tpuRuntime without duplicating host Bandwidth rows", async () => {
    const user = userEvent.setup();
    const tpus: TPUStats[] = [
      {
        name: "12345-0",
        index: 0,
        tpuType: "tpu7x",
        tpuTopology: "2x2x2",
        tensorcoreUtilization: 40,
        hbmUtilization: 0,
        memoryUsed: 0,
        memoryTotal: 0,
      },
    ];
    const tpuRuntime = [
      {
        index: 4,
        name: "12345-4",
        tpuType: "tpu7x",
        tpuTopology: "2x2x2",
        dutyCycle: 97.8,
        memoryUsed: 11.5 * 1024 ** 3,
        memoryTotal: 189.48 * 1024 ** 3,
      },
      {
        index: 7,
        name: "12345-7",
        tpuType: "",
        tpuTopology: "",
        dutyCycle: 12.5,
        memoryUsed: 0,
        memoryTotal: 0,
      },
    ];

    render(
      <NodeAcceleratorMemory node={{ tpus, tpuRuntime } as NodeDetail} />,
      { wrapper: TEST_APP_WRAPPER },
    );

    expect(screen.getByText("ID 4:")).toBeInTheDocument();
    expect(screen.getByText("11.50GB/189.48GB")).toBeInTheDocument();
    expect(screen.getByText("ID 7:")).toBeInTheDocument();
    expect(screen.getByText("N/A")).toBeInTheDocument();
    expect(screen.queryByText(/Bandwidth /)).not.toBeInTheDocument();
    expect(screen.queryByText(/BW /)).not.toBeInTheDocument();
    expect(screen.queryByText(/\[rt-/)).not.toBeInTheDocument();
    expect(screen.queryByText("[0]:")).not.toBeInTheDocument();

    await user.hover(screen.getByText("11.50GB/189.48GB"));
    expect(await screen.findByText("Name: 12345-4")).toBeInTheDocument();
    expect(
      screen.getByText(
        "ID: 4 (reported by the workload runtime and indexed within the slice collective; may not match host [0..N-1] TPU order)",
      ),
    ).toBeInTheDocument();
    expect(screen.getByText("Type: tpu7x")).toBeInTheDocument();
    expect(screen.getByText("Topology: 2x2x2")).toBeInTheDocument();
    expect(screen.getByText("HBM: 11.50GB/189.48GB")).toBeInTheDocument();
    expect(screen.getByText("Duty Cycle: 97.8%")).toBeInTheDocument();

    await user.unhover(screen.getByText("11.50GB/189.48GB"));
    await waitForElementToBeRemoved(() => screen.queryByText("Name: 12345-4"));
    await user.hover(screen.getByText("N/A"));
    expect(await screen.findByText("Name: 12345-7")).toBeInTheDocument();
    expect(
      screen.getByText(
        "ID: 7 (reported by the workload runtime and indexed within the slice collective; may not match host [0..N-1] TPU order)",
      ),
    ).toBeInTheDocument();
    expect(screen.getByText("Duty Cycle: 12.5%")).toBeInTheDocument();
    expect(screen.queryByText(/^HBM:/)).not.toBeInTheDocument();
    expect(screen.queryByText(/^Type:/)).not.toBeInTheDocument();
    expect(screen.queryByText(/^Topology:/)).not.toBeInTheDocument();
  });

  it("keeps GPU and NPU rows alongside tpuRuntime rows and uses unique keys", () => {
    const errorSpy = jest.spyOn(console, "error").mockImplementation(() => {
      /* suppress expected output */
    });
    try {
      const gpus: GPUStats[] = [
        {
          uuid: "",
          name: "dev",
          index: 0,
          memoryUsed: 1024,
          memoryTotal: 4096,
        },
      ];
      const npus: NPUStats[] = [
        {
          index: 0,
          cardId: 0,
          deviceId: 0,
          name: "dev",
          memoryUsed: 2 * 1024 ** 3,
          memoryTotal: 8 * 1024 ** 3,
        },
      ];
      const tpus: TPUStats[] = [
        {
          name: "dev",
          index: 0,
          tpuType: "v6e",
          tpuTopology: "2x2",
          hbmUtilization: 0,
          memoryUsed: 0,
          memoryTotal: 0,
        },
      ];
      const tpuRuntime = [
        {
          index: 0,
          name: "dev",
          tpuType: "v6e",
          tpuTopology: "2x2",
          memoryUsed: 4 * 1024 ** 3,
          memoryTotal: 32 * 1024 ** 3,
        },
      ];

      render(
        <NodeAcceleratorMemory
          node={{ gpus, npus, tpus } as NodeDetail}
          tpuRuntime={tpuRuntime}
        />,
        { wrapper: TEST_APP_WRAPPER },
      );

      expect(screen.getByText("1.00GB/4.00GB")).toBeInTheDocument();
      expect(screen.getByText("2.00GB/8.00GB")).toBeInTheDocument();
      expect(screen.getByText("ID 0:")).toBeInTheDocument();
      expect(screen.getByText("4.00GB/32.00GB")).toBeInTheDocument();
      expect(screen.queryByText(/Bandwidth /)).not.toBeInTheDocument();
      const keyWarnings = errorSpy.mock.calls.filter(([msg]) =>
        String(msg).includes("same key"),
      );
      expect(keyWarnings).toEqual([]);
    } finally {
      errorSpy.mockRestore();
    }
  });

  it("renders tpuRuntime rows when host tpus is empty and dutyCycle is null", async () => {
    const user = userEvent.setup();
    const tpus: TPUStats[] = [];
    const tpuRuntime: TPURuntimeStats[] = [
      {
        index: 2,
        name: "12345-2",
        tpuType: "v6e",
        tpuTopology: "2x2",
        dutyCycle: null,
        memoryUsed: 8 * 1024 ** 3,
        memoryTotal: 32 * 1024 ** 3,
      },
    ];
    render(
      <NodeAcceleratorMemory
        node={{ tpus, tpuRuntime } as unknown as NodeDetail}
      />,
      { wrapper: TEST_APP_WRAPPER },
    );

    expect(screen.getByText("ID 2:")).toBeInTheDocument();
    await user.hover(screen.getByText("8.00GB/32.00GB"));
    expect(await screen.findByText("Name: 12345-2")).toBeInTheDocument();
    expect(screen.queryByText(/Duty Cycle/)).not.toBeInTheDocument();
  });

  it("renders labeled Bandwidth fallback and tooltip when tpuRuntime is empty and memoryTotal is 0", async () => {
    const user = userEvent.setup();
    const tpus: TPUStats[] = [
      {
        name: "12345-0",
        index: 0,
        tpuType: "v6e",
        tpuTopology: "2x2",
        hbmUtilization: 67.2,
        memoryUsed: 0,
        memoryTotal: 0,
      },
      {
        name: "12345-1",
        index: 1,
        tpuType: "v6e",
        tpuTopology: "2x2",
        memoryUsed: 0,
        memoryTotal: 0,
      },
    ];

    render(<NodeAcceleratorMemory node={{ tpus } as NodeDetail} />, {
      wrapper: TEST_APP_WRAPPER,
    });

    expect(screen.getByText("[0]:")).toBeInTheDocument();
    expect(screen.getByText("[1]:")).toBeInTheDocument();
    await user.hover(screen.getByText("Bandwidth 67.2%"));
    expect(await screen.findByText("Name: 12345-0")).toBeInTheDocument();
    expect(
      screen.getByText("HBM Bandwidth: 67.2% (HBM capacity unavailable)"),
    ).toBeInTheDocument();

    await user.unhover(screen.getByText("Bandwidth 67.2%"));
    await user.hover(screen.getByText("N/A"));
    expect(await screen.findByText("Name: 12345-1")).toBeInTheDocument();
    expect(
      screen.getByText("HBM Bandwidth: N/A (HBM capacity unavailable)"),
    ).toBeInTheDocument();
  });

  it("uses unique keys on mixed GPU and TPU nodes without tpuRuntime", () => {
    const errorSpy = jest.spyOn(console, "error").mockImplementation(() => {
      /* suppress expected output */
    });
    try {
      render(
        <NodeAcceleratorMemory
          node={
            {
              gpus: [
                {
                  uuid: "",
                  name: "dev",
                  index: 0,
                  memoryUsed: 512,
                  memoryTotal: 1024,
                },
              ],
              tpus: [
                {
                  name: "dev",
                  index: 0,
                  tpuType: "v6e",
                  tpuTopology: "1x1",
                  hbmUtilization: 10,
                  memoryUsed: 0,
                  memoryTotal: 0,
                },
              ],
            } as NodeDetail
          }
        />,
        { wrapper: TEST_APP_WRAPPER },
      );

      expect(screen.getByText("512.00MB/1.00GB")).toBeInTheDocument();
      expect(screen.getByText("Bandwidth 10.0%")).toBeInTheDocument();
      const keyWarnings = errorSpy.mock.calls.filter(([msg]) =>
        String(msg).includes("same key"),
      );
      expect(keyWarnings).toEqual([]);
    } finally {
      errorSpy.mockRestore();
    }
  });
});

describe("getSumAcceleratorMemoryUsage", () => {
  it("ignores NaN, non-finite, undefined, and negative usage values", () => {
    const gpus: GPUStats[] = [
      {
        uuid: "gpu-0",
        name: "A100",
        index: 0,
        memoryUsed: 1024,
        memoryTotal: 4096,
        processesPids: [{ pid: 42, gpuMemoryUsage: 256 }],
      },
      {
        uuid: "gpu-1",
        name: "A100",
        index: 1,
        memoryUsed: 1024,
        memoryTotal: 4096,
        processesPids: [{ pid: 42, gpuMemoryUsage: Number.NaN }],
      },
      {
        uuid: "gpu-2",
        name: "A100",
        index: 2,
        memoryUsed: 1024,
        memoryTotal: 4096,
        processesPids: [{ pid: 42, gpuMemoryUsage: Number.POSITIVE_INFINITY }],
      },
      {
        uuid: "gpu-3",
        name: "A100",
        index: 3,
        memoryUsed: 1024,
        memoryTotal: 4096,
        processesPids: [{ pid: 42, gpuMemoryUsage: -10 }],
      },
    ];
    const npus: NPUStats[] = [
      {
        index: 0,
        cardId: 0,
        deviceId: 0,
        name: "Ascend910",
        processesPids: [
          { pid: 42, npuMemoryUsage: undefined as unknown as number },
        ],
      },
      {
        index: 1,
        cardId: 1,
        deviceId: 1,
        name: "Ascend910",
        processesPids: [{ pid: 42, npuMemoryUsage: 128 * 1024 * 1024 }],
      },
    ];

    expect(getSumAcceleratorMemoryUsage(42, gpus, undefined, npus)).toBe(384);
    expect(getSumAcceleratorMemoryUsage(null, gpus, undefined, npus)).toBe(0);
  });
});

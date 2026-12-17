import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import React from "react";
import { NodeDetail } from "../../type/node";
import { UnifiedAcceleratorStat } from "../../util/accelerator";
import { NodeAcceleratorEntry, NodeAcceleratorView } from "./AcceleratorColumn";

describe("NodeAcceleratorEntry", () => {
  it("renders N/A without crashing when utilization is null", () => {
    const accelerator: UnifiedAcceleratorStat = {
      name: "Tesla T4",
      index: 0,
      type: "GPU",
      utilization: null as any,
      memoryUsed: 0,
      memoryTotal: 16000,
    };

    render(<NodeAcceleratorEntry slot={0} accelerator={accelerator} />);

    expect(screen.getByText("N/A")).toBeInTheDocument();
  });

  it("renders Ascend NPU details in the tooltip", async () => {
    const user = userEvent.setup();
    const accelerator: UnifiedAcceleratorStat = {
      name: "Ascend910",
      index: 0,
      type: "NPU",
      utilization: 42,
      memoryUsed: 4096,
      memoryTotal: 65536,
      rawNpu: {
        index: 0,
        cardId: 2,
        deviceId: 0,
        physicalId: 4,
        name: "Ascend910",
        utilizationAicore: 42,
        healthStatus: 0,
        temperatureC: 71,
        powerMw: 940700,
      },
    };

    render(<NodeAcceleratorEntry slot={0} accelerator={accelerator} />);
    await user.hover(screen.getByText("42.0%"));

    expect(await screen.findByText("Name: Ascend910")).toBeInTheDocument();
    expect(screen.getByText("Card/Device: 2/0")).toBeInTheDocument();
    expect(screen.getByText("Physical ID: 4")).toBeInTheDocument();
    expect(screen.getByText("Health: Healthy")).toBeInTheDocument();
    expect(screen.getByText("Temperature: 71°C")).toBeInTheDocument();
    expect(screen.getByText("Power Draw: 940.7 W")).toBeInTheDocument();
  });

  it("renders the normalized missing NPU health status", async () => {
    const user = userEvent.setup();
    const accelerator: UnifiedAcceleratorStat = {
      name: "Ascend910",
      index: 0,
      type: "NPU",
      utilization: 0,
      memoryUsed: 0,
      memoryTotal: 65536,
      rawNpu: {
        index: 0,
        cardId: 2,
        deviceId: 0,
        name: "Ascend910",
        utilizationAicore: 0,
        healthStatus: 4,
      },
    };

    render(<NodeAcceleratorEntry slot={0} accelerator={accelerator} />);
    await user.hover(screen.getByText("0.0%"));

    expect(await screen.findByText("Health: Missing")).toBeInTheDocument();
  });

  it("renders aligned TPU tooltip with HBM Bandwidth, HBM capacity, and Duty Cycle", async () => {
    const user = userEvent.setup();
    const accelerator: UnifiedAcceleratorStat = {
      name: "12345-0",
      index: 0,
      type: "TPU",
      utilization: 75.5,
      memoryUsed: 16 * 1024,
      memoryTotal: 32 * 1024,
      rawTpu: {
        name: "12345-0",
        index: 0,
        tpuType: "v6e",
        tpuTopology: "1x1",
        tensorcoreUtilization: 75.5,
        hbmUtilization: 42.3,
        dutyCycle: 88.2,
        memoryUsed: 16 * 1024 ** 3,
        memoryTotal: 32 * 1024 ** 3,
      },
    };

    render(<NodeAcceleratorEntry slot={0} accelerator={accelerator} />);
    await user.hover(screen.getByText("75.5%"));

    expect(await screen.findByText("Name: 12345-0")).toBeInTheDocument();
    expect(screen.getByText("Type: v6e")).toBeInTheDocument();
    expect(screen.getByText("Topology: 1x1")).toBeInTheDocument();
    expect(screen.getByText("Tensorcore: 75.5%")).toBeInTheDocument();
    expect(screen.getByText("HBM Bandwidth: 42.3%")).toBeInTheDocument();
    expect(screen.queryByText(/HBM Utilization/)).not.toBeInTheDocument();
    expect(screen.getByText("HBM: 16.00GB/32.00GB")).toBeInTheDocument();
    expect(screen.getByText("Duty Cycle: 88.2%")).toBeInTheDocument();
  });

  it("omits HBM and Duty Cycle in TPU tooltip when memoryTotal is 0", async () => {
    const user = userEvent.setup();
    const accelerator: UnifiedAcceleratorStat = {
      name: "12345-1",
      index: 1,
      type: "TPU",
      utilization: 12,
      memoryUsed: 0,
      memoryTotal: 0,
      rawTpu: {
        name: "12345-1",
        index: 1,
        tpuType: "v6e",
        tpuTopology: "2x2",
        tensorcoreUtilization: 12,
        hbmUtilization: 5.5,
        dutyCycle: 0,
        memoryUsed: 0,
        memoryTotal: 0,
      },
    };

    render(<NodeAcceleratorEntry slot={1} accelerator={accelerator} />);
    await user.hover(screen.getByText("12.0%"));

    expect(await screen.findByText("Name: 12345-1")).toBeInTheDocument();
    expect(screen.getByText("HBM Bandwidth: 5.5%")).toBeInTheDocument();
    expect(screen.queryByText(/^HBM:/)).not.toBeInTheDocument();
    expect(screen.queryByText(/Duty Cycle/)).not.toBeInTheDocument();
  });

  it("shows N/A instead of 0.0% when TPU utilization fields are undefined", async () => {
    const user = userEvent.setup();
    const accelerator: UnifiedAcceleratorStat = {
      name: "12345-2",
      index: 2,
      type: "TPU",
      utilization: undefined,
      memoryUsed: 0,
      memoryTotal: 0,
      rawTpu: {
        name: "12345-2",
        index: 2,
        tpuType: "",
        tpuTopology: "",
        memoryUsed: 0,
        memoryTotal: 0,
      },
    };

    render(<NodeAcceleratorEntry slot={2} accelerator={accelerator} />);
    await user.hover(screen.getByText("N/A"));

    expect(await screen.findByText("Tensorcore: N/A")).toBeInTheDocument();
    expect(screen.getByText("HBM Bandwidth: N/A")).toBeInTheDocument();
    expect(screen.queryByText(/0\.0%/)).not.toBeInTheDocument();
    expect(screen.queryByText(/^Type:/)).not.toBeInTheDocument();
    expect(screen.queryByText(/^Topology:/)).not.toBeInTheDocument();
  });

  it("shows N/A when utilization is NaN", () => {
    const accelerator: UnifiedAcceleratorStat = {
      name: "12345-3",
      index: 3,
      type: "TPU",
      utilization: Number.NaN,
      memoryUsed: 0,
      memoryTotal: 0,
    };

    render(<NodeAcceleratorEntry slot={3} accelerator={accelerator} />);
    expect(screen.getByText("N/A")).toBeInTheDocument();
  });

  it("renders aligned TPU with 0 dutyCycle and omits dutyCycle when undefined", async () => {
    const user = userEvent.setup();
    const zeroDuty: UnifiedAcceleratorStat = {
      name: "12345-0",
      index: 0,
      type: "TPU",
      utilization: 10,
      memoryUsed: 1024,
      memoryTotal: 2048,
      rawTpu: {
        name: "12345-0",
        index: 0,
        tpuType: "v6e",
        tpuTopology: "1x1",
        tensorcoreUtilization: 10,
        hbmUtilization: 0,
        dutyCycle: 0,
        memoryUsed: 1024 ** 3,
        memoryTotal: 2 * 1024 ** 3,
      },
    };
    const { rerender } = render(
      <NodeAcceleratorEntry slot={0} accelerator={zeroDuty} />,
    );
    await user.hover(screen.getByText("10.0%"));
    expect(await screen.findByText("Duty Cycle: 0.0%")).toBeInTheDocument();

    const missingDuty: UnifiedAcceleratorStat = {
      ...zeroDuty,
      utilization: 20,
      rawTpu: {
        name: "12345-0",
        index: 0,
        tpuType: "v6e",
        tpuTopology: "1x1",
        tensorcoreUtilization: 20,
        hbmUtilization: 0,
        memoryUsed: 1024 ** 3,
        memoryTotal: 2 * 1024 ** 3,
      },
    };
    rerender(<NodeAcceleratorEntry slot={0} accelerator={missingDuty} />);
    expect(screen.queryByText(/Duty Cycle/)).not.toBeInTheDocument();
  });
});

describe("NodeAcceleratorView", () => {
  it("uses unique keys on mixed GPU, TPU, and NPU nodes with matching name and index", () => {
    const errorSpy = jest.spyOn(console, "error").mockImplementation(() => {
      /* suppress expected output */
    });
    try {
      render(
        <NodeAcceleratorView
          node={
            {
              gpus: [
                {
                  uuid: "",
                  name: "dev",
                  index: 0,
                  utilizationGpu: 10,
                  memoryUsed: 100,
                  memoryTotal: 1000,
                },
              ],
              tpus: [
                {
                  name: "dev",
                  index: 0,
                  tpuType: "v6e",
                  tpuTopology: "1x1",
                  tensorcoreUtilization: 20,
                  memoryUsed: 0,
                  memoryTotal: 0,
                },
              ],
              npus: [
                {
                  index: 0,
                  cardId: 0,
                  deviceId: 0,
                  name: "dev",
                  utilizationAicore: 30,
                },
              ],
            } as NodeDetail
          }
        />,
      );

      expect(screen.getByText("10.0%")).toBeInTheDocument();
      expect(screen.getByText("20.0%")).toBeInTheDocument();
      expect(screen.getByText("30.0%")).toBeInTheDocument();
      const keyWarnings = errorSpy.mock.calls.filter(([msg]) =>
        String(msg).includes("same key"),
      );
      expect(keyWarnings).toEqual([]);
    } finally {
      errorSpy.mockRestore();
    }
  });
});

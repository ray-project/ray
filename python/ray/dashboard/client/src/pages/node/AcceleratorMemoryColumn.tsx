import { Box, Tooltip, Typography } from "@mui/material";
import React from "react";
import { RightPaddedTypography } from "../../common/CustomTypography";
import PercentageBar from "../../components/PercentageBar";
import {
  GPUStats,
  NodeDetail,
  NPUStats,
  TPURuntimeStats,
  TPUStats,
} from "../../type/node";
import { normalizeAccelerators } from "../../util/accelerator";
import { memoryConverter } from "../../util/converter";

const GRAM_COL_WIDTH = 120;

const TpuMemoryTooltip = ({ tpu }: { tpu: TPUStats }) => {
  const hasAlignedMemory =
    Number.isFinite(tpu.memoryTotal) && tpu.memoryTotal > 0;
  const hasValidUsed = Number.isFinite(tpu.memoryUsed) && tpu.memoryUsed >= 0;
  const hasDutyCycle =
    tpu.dutyCycle !== undefined &&
    tpu.dutyCycle !== null &&
    Number.isFinite(tpu.dutyCycle);
  const hasBandwidth =
    tpu.hbmUtilization !== undefined &&
    tpu.hbmUtilization !== null &&
    Number.isFinite(tpu.hbmUtilization);

  if (!hasAlignedMemory) {
    return (
      <Box>
        <Typography variant="body2">Name: {tpu.name}</Typography>
        <Typography variant="body2">
          HBM Bandwidth:{" "}
          {hasBandwidth ? `${tpu.hbmUtilization?.toFixed(1)}%` : "N/A"} (HBM
          capacity unavailable)
        </Typography>
      </Box>
    );
  }

  return (
    <Box>
      <Typography variant="body2">Name: {tpu.name}</Typography>
      {hasValidUsed && (
        <Typography variant="body2">
          HBM: {memoryConverter(tpu.memoryUsed)}/
          {memoryConverter(tpu.memoryTotal)}
        </Typography>
      )}
      {hasDutyCycle && (
        <Typography variant="body2">
          Duty Cycle: {tpu.dutyCycle?.toFixed(1)}%
        </Typography>
      )}
      {hasBandwidth && (
        <Typography variant="body2">
          HBM Bandwidth: {tpu.hbmUtilization?.toFixed(1)}%
        </Typography>
      )}
    </Box>
  );
};

const TpuRuntimeMemoryTooltip = ({
  tpuRuntime,
}: {
  tpuRuntime: TPURuntimeStats;
}) => {
  const hasValidMemory =
    Number.isFinite(tpuRuntime.memoryTotal) &&
    tpuRuntime.memoryTotal > 0 &&
    Number.isFinite(tpuRuntime.memoryUsed) &&
    tpuRuntime.memoryUsed >= 0;
  const hasDutyCycle =
    tpuRuntime.dutyCycle !== undefined &&
    tpuRuntime.dutyCycle !== null &&
    Number.isFinite(tpuRuntime.dutyCycle);

  return (
    <Box>
      <Typography variant="body2">Name: {tpuRuntime.name}</Typography>
      <Typography variant="body2">
        ID: {tpuRuntime.index} (reported by the workload runtime and indexed
        within the slice collective; may not match host [0..N-1] TPU order)
      </Typography>
      {tpuRuntime.tpuType && (
        <Typography variant="body2">Type: {tpuRuntime.tpuType}</Typography>
      )}
      {tpuRuntime.tpuTopology && (
        <Typography variant="body2">
          Topology: {tpuRuntime.tpuTopology}
        </Typography>
      )}
      {hasValidMemory && (
        <Typography variant="body2">
          HBM: {memoryConverter(tpuRuntime.memoryUsed)}/
          {memoryConverter(tpuRuntime.memoryTotal)}
        </Typography>
      )}
      {hasDutyCycle && (
        <Typography variant="body2">
          Duty Cycle: {tpuRuntime.dutyCycle?.toFixed(1)}%
        </Typography>
      )}
    </Box>
  );
};

export const NodeAcceleratorMemory = ({
  node,
  tpuRuntime,
}: {
  node: NodeDetail;
  tpuRuntime?: TPURuntimeStats[];
}) => {
  const accelerators = normalizeAccelerators(node.gpus, node.tpus, node.npus);
  const runtimeTpus = tpuRuntime ?? node.tpuRuntime ?? [];
  const hasRuntimeTpus = runtimeTpus.length > 0;

  const nodeGRAMEntries = accelerators
    .filter((acc) => !(hasRuntimeTpus && acc.type === "TPU"))
    .map((acc) => {
      const props = {
        gpuName: acc.name,
        utilization: acc.memoryUsed,
        total: acc.memoryTotal,
        slot: acc.index,
        // TPUs report HBM bandwidth % (not capacity %) even when absolute
        // capacity usage is unavailable.
        utilPercent: acc.rawTpu ? acc.rawTpu.hbmUtilization : undefined,
        tooltip: acc.rawTpu ? <TpuMemoryTooltip tpu={acc.rawTpu} /> : undefined,
      };
      return (
        <AcceleratorMemoryEntry
          key={`${acc.type}-${acc.uuid || acc.name}-${acc.index}`}
          {...props}
        />
      );
    });

  const runtimeEntries = runtimeTpus.map((rt) => (
    <AcceleratorMemoryEntry
      key={`TPURuntime-${rt.name}-${rt.index}`}
      gpuName={rt.name}
      slot={rt.index}
      label={`ID ${rt.index}`}
      utilization={rt.memoryUsed / (1024 * 1024)}
      total={rt.memoryTotal / (1024 * 1024)}
      tooltip={<TpuRuntimeMemoryTooltip tpuRuntime={rt} />}
    />
  ));

  const allEntries = [...nodeGRAMEntries, ...runtimeEntries];
  return (
    <div style={{ minWidth: 60 }}>
      {allEntries.length === 0 ? (
        <Typography color="textSecondary" component="span" variant="inherit">
          N/A
        </Typography>
      ) : (
        <div style={{ minWidth: GRAM_COL_WIDTH }}>{allEntries}</div>
      )}
    </div>
  );
};

export const WorkerAcceleratorMemory = ({
  workerPID,
  gpus,
  npus,
  tpus,
}: {
  workerPID: number | null;
  gpus?: GPUStats[];
  npus?: NPUStats[];
  tpus?: TPUStats[];
}) => {
  const accelerators = normalizeAccelerators(gpus, tpus, npus);

  const workerGRAMEntries = accelerators
    .map((acc, i) => {
      const process = acc.processesPids?.find(
        (process) => workerPID && process.pid === workerPID,
      );
      if (!process) {
        return undefined;
      }
      const props = {
        gpuName: acc.name,
        total: acc.memoryTotal,
        utilization: process.memoryUsage,
        slot: acc.index,
        // TPUs report HBM bandwidth % (not capacity %) even when absolute
        // capacity usage is unavailable.
        utilPercent: acc.rawTpu ? acc.rawTpu.hbmUtilization : undefined,
        tooltip: acc.rawTpu ? <TpuMemoryTooltip tpu={acc.rawTpu} /> : undefined,
      };
      return (
        <AcceleratorMemoryEntry
          key={`${acc.type}-${acc.uuid || acc.name}-${acc.index}`}
          showUsedWhenTotalMissing
          {...props}
        />
      );
    })
    .filter((entry) => entry !== undefined);

  return workerGRAMEntries.length === 0 ? (
    <Typography color="textSecondary" component="span" variant="inherit">
      N/A
    </Typography>
  ) : (
    <div style={{ minWidth: GRAM_COL_WIDTH }}>{workerGRAMEntries}</div>
  );
};

export const getSumAcceleratorMemoryUsage = (
  workerPID: number | null,
  gpus?: GPUStats[],
  tpus?: TPUStats[],
  npus?: NPUStats[],
) => {
  const accelerators = normalizeAccelerators(gpus, tpus, npus);

  const workerGRAMEntries = accelerators
    .map((acc, i) => {
      const process = acc.processesPids?.find(
        (process) => workerPID && process.pid === workerPID,
      );
      if (
        !process ||
        !Number.isFinite(process.memoryUsage) ||
        process.memoryUsage < 0
      ) {
        return 0;
      }
      return process.memoryUsage;
    })
    .filter((entry) => entry !== undefined);
  return workerGRAMEntries.reduce((a, b) => a + b, 0);
};

const getMemDisplayRatioNoPercent = (used: number, total: number) => {
  // Convert MiB back to bytes for the memoryConverter
  const usedBytes = used * 1024 * 1024;
  const totalBytes = total * 1024 * 1024;
  return `${memoryConverter(usedBytes)}/${memoryConverter(totalBytes)}`;
};

type AcceleratorMemoryEntryProps = {
  gpuName: string;
  slot: number;
  label?: string;
  utilization: number;
  total: number;
  utilPercent?: number;
  tooltip?: React.ReactNode;
  showUsedWhenTotalMissing?: boolean;
};

const AcceleratorMemoryEntry: React.FC<AcceleratorMemoryEntryProps> = ({
  gpuName,
  slot,
  label,
  utilization,
  total,
  utilPercent,
  tooltip,
  showUsedWhenTotalMissing = false,
}) => {
  let ratioOverride: string | undefined;
  // When HBM bandwidth percentage is present but absolute capacity is missing,
  // display a labeled bandwidth bar so it is not mistaken for capacity.
  if (
    utilPercent !== undefined &&
    utilPercent !== null &&
    Number.isFinite(utilPercent) &&
    utilPercent >= 0 &&
    (total === 0 || !Number.isFinite(total))
  ) {
    ratioOverride = `Bandwidth ${utilPercent.toFixed(1)}%`;
    utilization = utilPercent;
    total = 100;
  }

  const hasValidUtilization = Number.isFinite(utilization) && utilization >= 0;
  const hasValidTotal = Number.isFinite(total) && total > 0;
  const ratioStr =
    hasValidUtilization && hasValidTotal
      ? ratioOverride ?? getMemDisplayRatioNoPercent(utilization, total)
      : undefined;

  const memoryDisplay = ratioStr ? (
    <PercentageBar num={utilization} total={total}>
      {ratioStr}
    </PercentageBar>
  ) : (
    <Typography color="textSecondary" component="span" variant="inherit">
      {showUsedWhenTotalMissing && hasValidUtilization
        ? memoryConverter(utilization * 1024 * 1024)
        : "N/A"}
    </Typography>
  );

  return (
    <Box display="flex" flexWrap="nowrap" style={{ minWidth: GRAM_COL_WIDTH }}>
      <Tooltip title={tooltip ?? gpuName}>
        <Box display="flex" flexWrap="nowrap" flexGrow={1}>
          <RightPaddedTypography
            variant="body1"
            sx={{ whiteSpace: "nowrap", flexShrink: 0 }}
          >
            {label ?? `[${slot}]`}:{" "}
          </RightPaddedTypography>
          {memoryDisplay}
        </Box>
      </Tooltip>
    </Box>
  );
};

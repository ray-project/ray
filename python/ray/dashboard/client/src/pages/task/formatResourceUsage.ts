import { formatByteAmount } from "../../common/formatUtils";
import { TaskResourceUsage } from "../../type/task";

/**
 * Picks the unit by the size, so that a small amount that was measured doesn't show
 * as zero.
 */
export const formatBytes = (bytes: number) => {
  if (bytes >= Math.pow(1024, 3)) {
    return formatByteAmount(bytes, "gibibyte");
  }
  if (bytes >= Math.pow(1024, 2)) {
    return formatByteAmount(bytes, "mebibyte");
  }
  if (bytes >= 1024) {
    return `${(bytes / 1024).toFixed(1)} KiB`;
  }
  return `${bytes} B`;
};

const isNumber = (value?: number | null): value is number =>
  typeof value === "number";

/**
 * Describes the fields that were measured. A field that's missing wasn't measured,
 * while a zero was.
 */
export const formatResourceUsage = (usage: TaskResourceUsage) => {
  const parts: string[] = [];
  if (isNumber(usage.avg_cpu_cores)) {
    parts.push(`${usage.avg_cpu_cores.toFixed(2)} CPU cores on average`);
  }
  if (isNumber(usage.peak_cpu_cores)) {
    parts.push(`${usage.peak_cpu_cores.toFixed(2)} in the busiest second`);
  }
  if (isNumber(usage.peak_memory_bytes)) {
    parts.push(`${formatBytes(usage.peak_memory_bytes)} peak memory`);
  }
  if (isNumber(usage.start_memory_bytes)) {
    parts.push(`${formatBytes(usage.start_memory_bytes)} at the start`);
  }
  if (isNumber(usage.disk_read_bytes)) {
    parts.push(`${formatBytes(usage.disk_read_bytes)} read from disk`);
  }
  if (isNumber(usage.disk_write_bytes)) {
    parts.push(`${formatBytes(usage.disk_write_bytes)} written to disk`);
  }
  const gpuParts: string[] = [];
  if (isNumber(usage.gpu_utilization_percent)) {
    gpuParts.push(
      `${usage.gpu_utilization_percent.toFixed(0)}% GPU utilization on average`,
    );
  }
  if (isNumber(usage.peak_gpu_memory_bytes)) {
    gpuParts.push(
      `${formatBytes(usage.peak_gpu_memory_bytes)} peak GPU memory`,
    );
  }
  if (isNumber(usage.start_gpu_memory_bytes)) {
    gpuParts.push(`${formatBytes(usage.start_gpu_memory_bytes)} at the start`);
  }
  if (gpuParts.length > 0) {
    // The GPU values are read for the whole devices.
    gpuParts[gpuParts.length - 1] += " (whole GPUs, including other processes)";
    parts.push(...gpuParts);
  }
  return parts.join(", ");
};

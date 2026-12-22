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
  return parts.join(", ");
};

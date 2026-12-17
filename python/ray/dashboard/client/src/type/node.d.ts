import { Actor } from "./actor";
import { Raylet } from "./raylet";
import { Worker } from "./worker";

export type NodeDetail = {
  now: number;
  hostname: string;
  ip: string;
  cpu: number; // cpu usage
  cpus?: number[]; // Logic CPU Count, Physical CPU Count
  mem?: number[]; // total memory, free memory, memory used ratio
  gpus?: GPUStats[]; // GPU stats fetched from node, 1 entry per GPU
  npus?: NPUStats[]; // Ascend NPU stats fetched from node, 1 entry per device
  tpus?: TPUStats[]; // TPU stats fetched from node, 1 entry per TPU
  tpuRuntime?: TPURuntimeStats[]; // Unaligned TPU runtime stats when runtime IDs cannot be mapped 1:1 to host TPU indices
  bootTime: number; // start time
  loadAvg: number[][]; // recent 1，5，15 minitues system load，load per cpu http://man7.org/linux/man-pages/man3/getloadavg.3.html
  disk: {
    // disk used on root
    "/": {
      total: number;
      used: number;
      free: number;
      percent: number;
    };
    // disk used on tmp
    "/tmp": {
      total: number;
      used: number;
      free: number;
      percent: number;
    };
  };
  networkSpeed: number[]; // sent tps, received tps
  raylet: Raylet;
  logCounts: number;
  errorCounts: number;
  actors: { [id: string]: Actor };
  cmdline: string[];
  state: string;
  logicalResources?: str;
};

// Example:
// "27fcdbcd36f9227b88bf07d48769efb4471cb204adbfb4b077cd2bc7": "0.0/8.0 CPU\n  0B/25.75GiB memory\n  0B/12.88GiB object_store_memory"
type NodeLogicalResourcesMap = {
  [nodeId: string]: str;
};

export type NodeListRsp = {
  data: {
    summary: NodeDetail[];
    nodeLogicalResources: NodeLogicalResourcesMap;
  };
  result: boolean;
  msg: string;
};

export type ProcessGPUUsage = {
  // This gpu usage stats from a process
  pid: number;
  gpuMemoryUsage: number;
};

export type GPUStats = {
  // This represents stats fetched from a node about a single GPU
  uuid: string;
  index: number;
  name: string;
  utilizationGpu?: number;
  memoryUsed: number;
  memoryTotal: number;
  processesPids?: ProcessGPUUsage[];
  /** Current power draw in milliwatts (e.g. NVIDIA, AMD) */
  powerMw?: number;
  /** Temperature in Celsius (e.g. NVIDIA) */
  temperatureC?: number;
};

export type ProcessNPUUsage = {
  pid: number;
  npuMemoryUsage: number; // in bytes
};

export type NPUStats = {
  index: number;
  cardId: number;
  deviceId: number;
  physicalId?: number;
  name: string;
  utilizationAicore?: number;
  memoryUsed?: number; // in bytes
  memoryTotal?: number; // in bytes
  healthStatus?: number; // 0-3 DCMI severity, 4 means missing
  powerMw?: number;
  temperatureC?: number;
  processesPids?: ProcessNPUUsage[];
};

export type ProcessTPUUsage = {
  // This tpu usage stats from a process
  pid: number;
  tpuMemoryUsage: number; // in bytes (differs from ProcessGPUUsage which is in MiB)
};

export type TPUStats = {
  // This represents stats fetched from a node about a single TPU
  name: string;
  index: number;
  tpuType: string;
  tpuTopology: string;
  memoryUsed: number;
  memoryTotal: number;
  tensorcoreUtilization?: number;
  hbmUtilization?: number;
  dutyCycle?: number;
  processesPids?: ProcessTPUUsage[];
};

export type TPURuntimeStats = {
  index: number; // libtpu runtime device_id (may not match host PCI index)
  name: string;
  tpuType: string;
  tpuTopology: string;
  dutyCycle?: number | null; // percentage (null when absent in JSON)
  memoryUsed: number; // bytes
  memoryTotal: number; // bytes
};

export type NodeDetailExtend = {
  workers: Worker[];
  raylet: Raylet;
  actors: {
    [actorId: string]: ActorDetail;
  };
} & NodeDetail;

export type NodeDetailRsp = {
  data: {
    detail: NodeDetailExtend;
  };
  msg: string;
  result: boolean;
};

import { formatBytes, formatResourceUsage } from "./formatResourceUsage";

const GiB = Math.pow(1024, 3);
const MiB = Math.pow(1024, 2);

describe("formatResourceUsage", () => {
  it("describes the CPU, memory and disk", () => {
    expect(
      formatResourceUsage({
        avg_cpu_cores: 0.5,
        peak_cpu_cores: 2,
        start_memory_bytes: 100 * MiB,
        peak_memory_bytes: 2 * GiB,
        disk_read_bytes: 0,
        disk_write_bytes: 10 * MiB,
      }),
    ).toEqual(
      "0.50 CPU cores on average, 2.00 in the busiest second, 2.0 GiB peak memory, " +
        "100.0 MiB at the start, 0 B read from disk, 10.0 MiB written to disk",
    );
  });

  it("leaves out what wasn't measured", () => {
    expect(formatResourceUsage({ avg_cpu_cores: 0 })).toEqual(
      "0.00 CPU cores on average",
    );
  });
});

describe("formatBytes", () => {
  it.each([
    [0, "0 B"],
    [512, "512 B"],
    [4096, "4.0 KiB"],
    [1.5 * MiB, "1.5 MiB"],
    [3 * GiB, "3.0 GiB"],
  ])("formats %d bytes as %s", (bytes, text) => {
    expect(formatBytes(bytes)).toEqual(text);
  });
});

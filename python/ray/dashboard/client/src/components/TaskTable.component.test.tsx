import { act, fireEvent, render, screen } from "@testing-library/react";
import React from "react";
import { PER_JOB_PAGE_REFRESH_INTERVAL_MS } from "../common/constants";
import { Task, TypeTaskStatus, TypeTaskType } from "../type/task";
import { TEST_APP_WRAPPER } from "../util/test-utils";
import TaskTable from "./TaskTable";

const task = (id: string, start: number | null, end: number | null): Task => ({
  task_id: id,
  name: id,
  start_time_ms: start,
  end_time_ms: end,
  attempt_number: 0,
  state: TypeTaskStatus.FINISHED,
  type: TypeTaskType.NORMAL_TASK,
  job_id: "job",
  node_id: "",
  actor_id: null,
  placement_group_id: null,
  func_or_class_name: "",
  language: "PYTHON",
  required_resources: {},
  runtime_env_info: "",
  events: [],
  worker_id: null,
  profiling_data: { events: [] },
  error_type: null,
  error_message: null,
  task_log_info: {},
  call_site: null,
  label_selector: null,
});

const visibleTaskIds = () =>
  screen
    .getAllByRole("link", { name: /^task-/ })
    .map((link) => link.textContent);

describe("TaskTable duration sorting", () => {
  afterEach(() => {
    jest.useRealTimers();
  });

  it("sorts all matching tasks and returns to the first page", () => {
    const tasks = [
      task("task-match-mid", 1000, 1500),
      { ...task("task-excluded", 1000, 9000), job_id: "other", name: "long" },
      task("task-match-short", 2000, 2010),
      task("task-match-long", 1000, 2500),
    ];
    render(<TaskTable tasks={tasks} jobId="job" />, {
      wrapper: TEST_APP_WRAPPER,
    });
    fireEvent.change(screen.getByLabelText("Page Size"), {
      target: { value: "2" },
    });
    expect(visibleTaskIds()).toEqual(["task-match-mid", "task-match-short"]);
    fireEvent.click(screen.getByRole("button", { name: "Go to page 2" }));
    expect(visibleTaskIds()).toEqual(["task-match-long"]);

    const header = screen.getByRole("columnheader", { name: "Duration" });
    const button = screen.getByRole("button", { name: "Duration" });
    fireEvent.click(button);
    expect(header).toHaveAttribute("aria-sort", "descending");
    expect(visibleTaskIds()).toEqual(["task-match-long", "task-match-mid"]);
    fireEvent.click(button);
    expect(header).toHaveAttribute("aria-sort", "ascending");
    expect(visibleTaskIds()).toEqual(["task-match-short", "task-match-mid"]);

    const nameFilter = screen.getByRole("combobox", { name: "Name" });
    fireEvent.focus(nameFilter);
    fireEvent.change(nameFilter, { target: { value: "long" } });
    expect(visibleTaskIds()).toEqual(["task-match-long"]);
    fireEvent.change(nameFilter, { target: { value: "" } });
    expect(visibleTaskIds()).toEqual(["task-match-short", "task-match-mid"]);
  });

  it("moves a running task onto the first page when its duration overtakes a finished task", () => {
    jest.useFakeTimers();
    jest.setSystemTime(20000);
    const tasks = [
      task("task-finished", 1000, 11000),
      { ...task("task-running", 15000, null), state: TypeTaskStatus.RUNNING },
    ];
    render(<TaskTable tasks={tasks} />, { wrapper: TEST_APP_WRAPPER });
    fireEvent.change(screen.getByLabelText("Page Size"), {
      target: { value: "1" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Duration" }));
    expect(visibleTaskIds()).toEqual(["task-finished"]);

    act(() => {
      jest.advanceTimersByTime(PER_JOB_PAGE_REFRESH_INTERVAL_MS);
    });
    expect(visibleTaskIds()).toEqual(["task-running"]);
  });

  it("keeps the state counters in place when sorting", () => {
    const tasks = [
      task("task-short", 1000, 2000),
      { ...task("task-long", 1000, 4000), state: TypeTaskStatus.FAILED },
    ];
    render(<TaskTable tasks={tasks} />, { wrapper: TEST_APP_WRAPPER });
    const counterOrder = () =>
      screen
        .getAllByText(/^(FINISHED|FAILED)$/, { ignore: "table *" })
        .map((node) => node.textContent);
    expect(counterOrder()).toEqual(["FINISHED", "FAILED"]);
    fireEvent.click(screen.getByRole("button", { name: "Duration" }));
    expect(visibleTaskIds()).toEqual(["task-long", "task-short"]);
    expect(counterOrder()).toEqual(["FINISHED", "FAILED"]);
  });

  it("uses elapsed time for running tasks, keeps ties stable and missing durations last", () => {
    jest.useFakeTimers();
    jest.setSystemTime(3000);
    const tasks = [
      {
        ...task("task-pending", null, null),
        state: TypeTaskStatus.PENDING_NODE_ASSIGNMENT,
      },
      task("task-first", 1000, 2000),
      { ...task("task-running", 2500, null), state: TypeTaskStatus.RUNNING },
      task("task-second", 1500, 2500),
    ];
    const { rerender } = render(<TaskTable tasks={tasks} />, {
      wrapper: TEST_APP_WRAPPER,
    });
    const button = screen.getByRole("button", { name: "Duration" });
    fireEvent.click(button);
    expect(visibleTaskIds()).toEqual([
      "task-first",
      "task-second",
      "task-running",
      "task-pending",
    ]);
    fireEvent.click(button);
    expect(visibleTaskIds()).toEqual([
      "task-running",
      "task-first",
      "task-second",
      "task-pending",
    ]);

    jest.setSystemTime(5000);
    rerender(<TaskTable tasks={tasks} />);
    expect(visibleTaskIds()).toEqual([
      "task-first",
      "task-second",
      "task-running",
      "task-pending",
    ]);
    rerender(<TaskTable tasks={[...tasks, task("task-zero", 1000, 1000)]} />);
    expect(visibleTaskIds()).toEqual([
      "task-zero",
      "task-first",
      "task-second",
      "task-running",
      "task-pending",
    ]);
  });
});

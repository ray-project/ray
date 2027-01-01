import { render, screen } from "@testing-library/react";
import React from "react";
import "@testing-library/jest-dom";
import { useParams, useSearchParams } from "react-router-dom";
import { Task, TypeTaskStatus, TypeTaskType } from "../../type/task";
import { TEST_APP_WRAPPER } from "../../util/test-utils";
import { useStateApiTask } from "../state/hook/useStateApi";
import { TaskPage } from "./TaskPage";

jest.mock("react-router-dom", () => ({
  ...jest.requireActual("react-router-dom"),
  useParams: jest.fn(),
  useSearchParams: jest.fn(),
}));
jest.mock("../state/hook/useStateApi");

const mockUseParams = jest.mocked(useParams);
const mockUseSearchParams = jest.mocked(useSearchParams);
const mockUseStateApiTask = jest.mocked(useStateApiTask);

const makeTask = (overrides: Partial<Task> = {}): Task => ({
  task_id: "task_a",
  name: "preprocess",
  attempt_number: 1,
  state: TypeTaskStatus.FINISHED,
  job_id: "01000000",
  node_id: "node_a",
  actor_id: null,
  placement_group_id: null,
  type: TypeTaskType.NORMAL_TASK,
  func_or_class_name: "preprocess",
  language: "PYTHON",
  required_resources: { CPU: 1 },
  runtime_env_info: "",
  events: [],
  start_time_ms: null,
  end_time_ms: null,
  worker_id: null,
  profiling_data: { events: [] },
  error_type: null,
  error_message: null,
  task_log_info: null as any,
  call_site: null,
  label_selector: null,
  ...overrides,
});

const renderPage = (attempt: string | null, task: Task | undefined) => {
  mockUseParams.mockReturnValue({ taskId: "task_a" });
  mockUseSearchParams.mockReturnValue([
    new URLSearchParams(attempt === null ? "" : `attempt=${attempt}`),
    jest.fn(),
  ]);
  mockUseStateApiTask.mockReturnValue({ task, isLoading: false });
  render(<TaskPage />, { wrapper: TEST_APP_WRAPPER });
};

afterEach(() => {
  jest.resetAllMocks();
});

describe("TaskPage", () => {
  it("shows what the attempt in the link used", () => {
    renderPage(
      "1",
      makeTask({
        resource_usage: { avg_cpu_cores: 0.5, peak_memory_bytes: 2048 },
      }),
    );
    expect(mockUseStateApiTask).toHaveBeenCalledWith("task_a", 1);
    expect(screen.getByText("Resources used")).toBeInTheDocument();
    expect(
      screen.getByText("0.50 CPU cores on average, 2.0 KiB peak memory"),
    ).toBeInTheDocument();
    expect(screen.getByText("Exact values")).toBeInTheDocument();
    expect(screen.queryByText(/latest available/)).not.toBeInTheDocument();
  });

  it("leaves out the row when nothing was measured", () => {
    renderPage(null, makeTask());
    expect(mockUseStateApiTask).toHaveBeenCalledWith("task_a", undefined);
    expect(screen.queryByText("Resources used")).not.toBeInTheDocument();
    expect(screen.getByText("1 (latest available)")).toBeInTheDocument();
  });

  it.each(["", " ", "abc", "-1", "1.5"])(
    "shows the latest attempt when the link's attempt is %j",
    (attempt) => {
      renderPage(attempt, makeTask());
      expect(mockUseStateApiTask).toHaveBeenCalledWith("task_a", undefined);
      expect(screen.getByText("1 (latest available)")).toBeInTheDocument();
    },
  );

  it("says which attempt it didn't find", () => {
    renderPage("2", undefined);
    expect(
      screen.getByText('Attempt 2 of task with ID "task_a" not found.'),
    ).toBeInTheDocument();
  });
});

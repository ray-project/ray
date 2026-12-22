import { render, screen } from "@testing-library/react";
import React from "react";
import "@testing-library/jest-dom";
import { getTask } from "../../../service/task";
import { Task } from "../../../type/task";
import { TEST_APP_WRAPPER } from "../../../util/test-utils";
import { useStateApiTask } from "./useStateApi";

jest.mock("../../../service/task");

const mockedGetTask = jest.mocked(getTask);

const respondWith = (attemptNumbers: number[]) => {
  mockedGetTask.mockResolvedValue({
    data: {
      data: {
        result: {
          result: attemptNumbers.map(
            (attempt_number) => ({ task_id: "task_a", attempt_number } as Task),
          ),
        },
      },
    },
  } as any);
};

const ShowAttempt = ({ attemptNumber }: { attemptNumber?: number }) => {
  const { task, isLoading } = useStateApiTask("task_a", attemptNumber);
  if (isLoading) {
    return <div>loading</div>;
  }
  return <div>{task ? `attempt ${task.attempt_number}` : "not found"}</div>;
};

afterEach(() => {
  mockedGetTask.mockReset();
});

describe("useStateApiTask", () => {
  it.each([[[0, 1]], [[1, 0]]])(
    "shows the latest attempt when the link has none, whatever the order (%j)",
    async (attemptNumbers) => {
      respondWith(attemptNumbers);
      render(<ShowAttempt />, { wrapper: TEST_APP_WRAPPER });
      expect(await screen.findByText("attempt 1")).toBeInTheDocument();
      expect(mockedGetTask).toHaveBeenCalledWith("task_a", undefined);
    },
  );

  it("shows the attempt in the link", async () => {
    respondWith([0]);
    render(<ShowAttempt attemptNumber={0} />, { wrapper: TEST_APP_WRAPPER });
    expect(await screen.findByText("attempt 0")).toBeInTheDocument();
    expect(mockedGetTask).toHaveBeenCalledWith("task_a", 0);
  });

  it("doesn't show another attempt when the one in the link is missing", async () => {
    respondWith([]);
    render(<ShowAttempt attemptNumber={2} />, { wrapper: TEST_APP_WRAPPER });
    expect(await screen.findByText("not found")).toBeInTheDocument();
    expect(mockedGetTask).toHaveBeenCalledWith("task_a", 2);
  });
});

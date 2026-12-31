import { act, renderHook, waitFor } from "@testing-library/react";
import React, { PropsWithChildren } from "react";
import { SWRConfig } from "swr";
import { getJobListPage } from "../../../service/job";
import { JobListPageRsp, JobStatus, UnifiedJob } from "../../../type/job";
import { useJobList } from "./useJobList";

jest.mock("../../../service/job");

const mockedGetJobListPage = jest.mocked(getJobListPage);
const job = {
  job_id: "job-id",
  submission_id: "submission-id",
  status: JobStatus.RUNNING,
} as UnifiedJob;

const response = (data: JobListPageRsp) => ({ data } as any);

const Wrapper = ({ children }: PropsWithChildren<{}>) => (
  <SWRConfig
    value={{
      provider: () => new Map(),
      dedupingInterval: 0,
      shouldRetryOnError: false,
    }}
  >
    {children}
  </SWRConfig>
);

describe("useJobList server pagination", () => {
  beforeEach(() => {
    mockedGetJobListPage.mockReset();
    mockedGetJobListPage.mockResolvedValue(
      response({ jobs: [job], total: 30_001 }),
    );
  });

  it("requests one page and keeps the total from the server", async () => {
    const { result } = renderHook(useJobList, { wrapper: Wrapper });
    await waitFor(() => expect(result.current.isLoading).toBe(false));
    expect(mockedGetJobListPage).toHaveBeenCalledWith({ limit: 10, offset: 0 });
    expect(result.current.jobList).toEqual([job]);
    expect(result.current.total).toBe(30_001);
  });

  it("requests a new page instead of slicing the current page", async () => {
    const { result } = renderHook(useJobList, { wrapper: Wrapper });
    await waitFor(() => expect(result.current.isLoading).toBe(false));
    act(() => result.current.setPage("pageNo", 3));
    await waitFor(() =>
      expect(mockedGetJobListPage).toHaveBeenLastCalledWith({
        limit: 10,
        offset: 20,
      }),
    );
    await waitFor(() => expect(result.current.jobList).toEqual([job]));
  });

  it("sends filters to the server and resets to the first page", async () => {
    const { result } = renderHook(useJobList, { wrapper: Wrapper });
    await waitFor(() => expect(result.current.isLoading).toBe(false));
    act(() => result.current.setPage("pageNo", 3));
    await waitFor(() => expect(result.current.isLoading).toBe(false));
    act(() => result.current.changeFilter("name", "training & evaluation"));
    await waitFor(() =>
      expect(mockedGetJobListPage).toHaveBeenLastCalledWith({
        limit: 10,
        offset: 0,
        name: "training & evaluation",
      }),
    );
    expect(result.current.page.pageNo).toBe(1);
    act(() => result.current.changeFilter("status", "RUNNING"));
    await waitFor(() =>
      expect(mockedGetJobListPage).toHaveBeenLastCalledWith({
        limit: 10,
        offset: 0,
        name: "training & evaluation",
        status: "RUNNING",
      }),
    );
    act(() => result.current.changeFilter("name", ""));
    await waitFor(() =>
      expect(mockedGetJobListPage).toHaveBeenLastCalledWith({
        limit: 10,
        offset: 0,
        status: "RUNNING",
      }),
    );
  });

  it("resets the page when page size changes", async () => {
    const { result } = renderHook(useJobList, { wrapper: Wrapper });
    await waitFor(() => expect(result.current.isLoading).toBe(false));
    act(() => result.current.setPage("pageNo", 3));
    await waitFor(() => expect(result.current.isLoading).toBe(false));
    act(() => result.current.setPage("pageSize", 25));
    await waitFor(() =>
      expect(mockedGetJobListPage).toHaveBeenLastCalledWith({
        limit: 25,
        offset: 0,
      }),
    );
    expect(result.current.page).toEqual({ pageSize: 25, pageNo: 1 });
  });

  it.each([
    [0, 10],
    [-1, 1],
    [1.5, 1],
    [501, 500],
  ])("normalizes page size %s to %s", async (input, expected) => {
    const { result } = renderHook(useJobList, { wrapper: Wrapper });
    await waitFor(() => expect(result.current.isLoading).toBe(false));
    act(() => result.current.setPage("pageSize", input));
    expect(result.current.page.pageSize).toBe(expected);
    await waitFor(() => expect(result.current.isLoading).toBe(false));
  });

  it.each([15, 0])(
    "recovers when job deletion leaves %s jobs",
    async (total) => {
      const { result } = renderHook(useJobList, { wrapper: Wrapper });
      await waitFor(() => expect(result.current.isLoading).toBe(false));
      mockedGetJobListPage.mockResolvedValue(response({ jobs: [], total }));
      act(() => result.current.setPage("pageNo", 3));
      const lastPage = Math.max(1, Math.ceil(total / 10));
      await waitFor(() => expect(result.current.page.pageNo).toBe(lastPage));
      await waitFor(() =>
        expect(mockedGetJobListPage).toHaveBeenLastCalledWith({
          limit: 10,
          offset: (lastPage - 1) * 10,
        }),
      );
    },
  );

  it("displays a failed request instead of a successful request status", async () => {
    mockedGetJobListPage.mockRejectedValue(new Error("server unavailable"));
    const { result } = renderHook(useJobList, { wrapper: Wrapper });
    await waitFor(() =>
      expect(result.current.msg).toBe(
        "Failed to fetch jobs: server unavailable",
      ),
    );
    expect(result.current.jobList).toEqual([]);
  });

  it("keeps the current page when an earlier request finishes late", async () => {
    let resolveFirst: (value: any) => void = () => undefined;
    mockedGetJobListPage.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          resolveFirst = resolve;
        }),
    );
    const { result } = renderHook(useJobList, { wrapper: Wrapper });
    await waitFor(() => expect(mockedGetJobListPage).toHaveBeenCalledTimes(1));
    act(() => result.current.setPage("pageNo", 2));
    await waitFor(() => expect(result.current.jobList).toEqual([job]));
    await act(async () => {
      resolveFirst(
        response({ jobs: [{ ...job, job_id: "old-page" }], total: 30_001 }),
      );
    });
    expect(result.current.page.pageNo).toBe(2);
    expect(result.current.jobList).toEqual([job]);
  });
});

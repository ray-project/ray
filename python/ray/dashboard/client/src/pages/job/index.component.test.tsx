import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import React, { PropsWithChildren } from "react";
import { MemoryRouter } from "react-router-dom";
import { SWRConfig } from "swr";
import { getJobListPage } from "../../service/job";
import JobList from "./index";

jest.mock("../../service/job");
jest.mock("./JobRow", () => ({ JobRow: () => null }));

const mockedGetJobListPage = jest.mocked(getJobListPage);
const Wrapper = ({ children }: PropsWithChildren<{}>) => (
  <MemoryRouter>
    <SWRConfig
      value={{
        provider: () => new Map(),
        dedupingInterval: 0,
        shouldRetryOnError: false,
      }}
    >
      {children}
    </SWRConfig>
  </MemoryRouter>
);

const renderJobs = async () => {
  render(<JobList />, { wrapper: Wrapper });
  await screen.findByText(/Fetched jobs/);
  return screen.getByRole("spinbutton", { name: "Page Size" });
};

describe("Jobs page size input", () => {
  beforeEach(() => {
    mockedGetJobListPage.mockReset();
    mockedGetJobListPage.mockResolvedValue({
      data: { jobs: [], total: 1000 },
    } as any);
  });

  it("allows clearing and typing without requesting intermediate sizes", async () => {
    const input = await renderJobs();
    fireEvent.focus(input);
    fireEvent.change(input, { target: { value: "" } });
    expect(input).toHaveValue(null);
    fireEvent.change(input, { target: { value: "5" } });
    fireEvent.change(input, { target: { value: "50" } });
    expect(input).toHaveValue(50);
    expect(mockedGetJobListPage).toHaveBeenCalledTimes(1);
  });

  it("applies the edited size on blur and requests page one", async () => {
    const input = await renderJobs();
    fireEvent.click(screen.getByRole("button", { name: "Go to page 3" }));
    await waitFor(() =>
      expect(mockedGetJobListPage).toHaveBeenLastCalledWith({
        limit: 10,
        offset: 20,
      }),
    );
    fireEvent.change(input, { target: { value: "50" } });
    expect(mockedGetJobListPage).toHaveBeenCalledTimes(2);
    fireEvent.blur(input);
    await waitFor(() =>
      expect(mockedGetJobListPage).toHaveBeenLastCalledWith({
        limit: 50,
        offset: 0,
      }),
    );
    expect(mockedGetJobListPage).toHaveBeenCalledTimes(3);
  });

  it("applies on Enter without making another request on blur", async () => {
    const input = await renderJobs();
    fireEvent.change(input, { target: { value: "50" } });
    fireEvent.keyDown(input, { key: "Enter", code: "Enter" });
    await waitFor(() =>
      expect(mockedGetJobListPage).toHaveBeenLastCalledWith({
        limit: 50,
        offset: 0,
      }),
    );
    fireEvent.blur(input);
    expect(mockedGetJobListPage).toHaveBeenCalledTimes(2);
  });

  it("keeps the current page when the applied size is submitted again", async () => {
    const input = await renderJobs();
    fireEvent.click(screen.getByRole("button", { name: "Go to page 3" }));
    await waitFor(() =>
      expect(mockedGetJobListPage).toHaveBeenLastCalledWith({
        limit: 10,
        offset: 20,
      }),
    );
    fireEvent.keyDown(input, { key: "Enter", code: "Enter" });
    fireEvent.blur(input);
    expect(mockedGetJobListPage).toHaveBeenCalledTimes(2);
    expect(mockedGetJobListPage).toHaveBeenLastCalledWith({
      limit: 10,
      offset: 20,
    });
  });

  it.each(["", "0", "-1", "501", "1.5"])(
    "restores the applied size after invalid input %s",
    async (value) => {
      const input = await renderJobs();
      fireEvent.change(input, { target: { value } });
      fireEvent.blur(input);
      expect(input).toHaveValue(10);
      expect(mockedGetJobListPage).toHaveBeenCalledTimes(1);
    },
  );
});

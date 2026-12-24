import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import React from "react";
import { getGlobalEvents } from "../service/event";
import { TEST_APP_WRAPPER } from "../util/test-utils";
import EventTable from "./EventTable";

jest.mock("../service/event");

const event = {
  eventId: "event-1",
  timestamp: 1700000000,
  severity: "INFO",
  sourceType: "JOBS",
  sourceHostname: "head",
  sourcePid: 963,
  label: "job",
  message: "Started a job.",
  jobId: "01000000",
  jobName: "training",
  nodeId: "node-1",
  customFields: { attempt: 1 },
};

const renderEvents = () => {
  (getGlobalEvents as jest.Mock).mockResolvedValue({
    data: {
      data: {
        events: {
          global: [
            event,
            {
              ...event,
              eventId: "event-2",
              timestamp: event.timestamp + 1,
              message: "Job failed.\nTraceback",
            },
          ],
        },
      },
    },
  });
  render(<EventTable />, { wrapper: TEST_APP_WRAPPER });
};

it("shows event summaries and expands details for the selected event", async () => {
  const user = userEvent.setup();
  renderEvents();
  const table = await screen.findByRole("table", { name: "Events" });
  const [, latest, first] = within(table).getAllByRole("row");
  expect(latest).toHaveTextContent("Job failed. Traceback");
  expect(first).toHaveTextContent("Started a job.");
  expect(within(latest).getByText("INFO")).toBeVisible();
  expect(within(latest).getByText("JOBS")).toBeVisible();
  expect(within(latest).getByRole("link", { name: "head" })).toHaveAttribute(
    "href",
    "/cluster/nodes/node-1",
  );
  expect(screen.queryByText(/event-2/)).not.toBeInTheDocument();

  const toggle = within(latest).getByRole("button", { expanded: false });
  await user.click(toggle);
  expect(toggle).toHaveAttribute("aria-expanded", "true");
  expect(screen.getByText(/event-2/)).toBeVisible();
  expect(screen.queryByText(/event-1/)).not.toBeInTheDocument();
  expect(screen.getByRole("link", { name: "01000000" })).toHaveAttribute(
    "href",
    "/jobs/01000000",
  );
  expect(screen.getByText(/"attempt": 1/)).toBeVisible();
  await user.click(toggle);
  expect(screen.queryByText(/event-2/)).not.toBeInTheDocument();
});

it("filters the full message and reverses the event order", async () => {
  const user = userEvent.setup();
  renderEvents();
  await user.click(await screen.findByRole("button", { name: "Reverse" }));
  expect(screen.getAllByRole("row")[1]).toHaveTextContent("Started a job.");
  await user.type(screen.getByLabelText("Message"), "Traceback");
  expect(screen.queryByText("Started a job.")).not.toBeInTheDocument();
  expect(screen.getByText(/Job failed/)).toBeVisible();
});

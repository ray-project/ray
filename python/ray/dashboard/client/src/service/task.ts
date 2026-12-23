import { StateApiResponse } from "../type/stateApi";
import { Task } from "../type/task";
import { get } from "./requestHandlers";

export const getTasks = (jobId: string | undefined) => {
  let url = "api/v0/tasks?detail=1&limit=10000";
  if (jobId) {
    url += `&filter_keys=job_id&filter_predicates=%3D&filter_values=${jobId}`;
  }
  return get<StateApiResponse<Task>>(url);
};

/**
 * Gets one attempt of a task, or every attempt that Ray kept if attemptNumber is
 * undefined. The limit is there because the state API returns 100 rows by default, and
 * a task can have more attempts than that.
 */
export const getTask = (taskId: string, attemptNumber?: number) => {
  let url = `api/v0/tasks?detail=1&limit=10000&filter_keys=task_id&filter_predicates=%3D&filter_values=${encodeURIComponent(
    taskId,
  )}`;
  if (attemptNumber !== undefined) {
    url += `&filter_keys=attempt_number&filter_predicates=%3D&filter_values=${attemptNumber}`;
  }
  return get<StateApiResponse<Task>>(url);
};

export const downloadTaskTimelineHref = (jobId: string | undefined) => {
  let url = "api/v0/tasks/timeline?download=1";
  if (jobId) {
    url += `&job_id=${jobId}`;
  }
  return url;
};

import { AxiosResponse } from "axios";
import useSWR, { Key } from "swr";
import { PER_JOB_PAGE_REFRESH_INTERVAL_MS } from "../../../common/constants";
import { getTask } from "../../../service/task";
import {
  AsyncFunction,
  StateApiResponse,
  StateApiTypes,
} from "../../../type/stateApi";

export const useStateApiList = (
  key: Key,
  getFunc: AsyncFunction<AxiosResponse<StateApiResponse<StateApiTypes>>>,
) => {
  /**
   * getFunc is a method defined within ../service.
   */
  const { data } = useSWR(
    key,
    async () => {
      const rsp = await getFunc();
      if (rsp?.data?.data?.result?.result) {
        return rsp.data.data.result.result;
      } else {
        return [];
      }
    },
    { refreshInterval: PER_JOB_PAGE_REFRESH_INTERVAL_MS },
  );

  return data;
};

/**
 * Gets one attempt of a task. Without an attempt number, gets the latest attempt that
 * Ray kept.
 */
export const useStateApiTask = (
  taskId: string | undefined,
  attemptNumber?: number,
) => {
  const { data, isLoading } = useSWR(
    taskId ? ["useStateApiTask", taskId, attemptNumber] : null,
    async ([_, taskId, attemptNumber]) => {
      const rsp = await getTask(taskId, attemptNumber);
      const attempts = rsp?.data?.data?.result?.result;
      if (!attempts?.length) {
        return undefined;
      }
      return attempts.reduce((latest, attempt) =>
        attempt.attempt_number > latest.attempt_number ? attempt : latest,
      );
    },
    { refreshInterval: PER_JOB_PAGE_REFRESH_INTERVAL_MS },
  );

  return {
    task: data,
    isLoading,
  };
};

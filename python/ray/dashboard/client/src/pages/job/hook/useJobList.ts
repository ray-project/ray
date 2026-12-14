import { useEffect, useState } from "react";
import useSWR from "swr";
import { API_REFRESH_INTERVAL_MS } from "../../../common/constants";
import { getJobListPage } from "../../../service/job";

export const useJobList = () => {
  const [page, setPage] = useState({ pageSize: 10, pageNo: 1 });
  const [isRefreshing, setRefresh] = useState(true);
  const [filter, setFilter] = useState<
    {
      key: "job_id" | "submission_id" | "status" | "name";
      val: string;
    }[]
  >([]);
  const changeFilter = (
    key: "job_id" | "submission_id" | "status" | "name",
    val: string,
  ) => {
    const newFilter = filter.filter((e) => e.key !== key);
    if (val.trim() !== "") {
      newFilter.push({ key, val });
    }
    setFilter(newFilter);
    setPage((current) => ({ ...current, pageNo: 1 }));
  };
  const onSwitchChange = (event: React.ChangeEvent<HTMLInputElement>) => {
    setRefresh(event.target.checked);
  };
  const { data, error, isLoading } = useSWR(
    ["useJobList", page.pageNo, page.pageSize, filter],
    async () => {
      const rsp = await getJobListPage({
        limit: page.pageSize,
        offset: (page.pageNo - 1) * page.pageSize,
        ...Object.fromEntries(filter.map(({ key, val }) => [key, val])),
      });
      return rsp.data;
    },
    { refreshInterval: isRefreshing ? API_REFRESH_INTERVAL_MS : 0 },
  );

  // Jobs may be deleted between refreshes. Fetch the last available page if
  // the current page no longer exists, including when all jobs are removed.
  useEffect(() => {
    if (data) {
      const maxPage = Math.max(1, Math.ceil(data.total / page.pageSize));
      if (page.pageNo > maxPage) {
        setPage((current) => ({ ...current, pageNo: maxPage }));
      }
    }
  }, [data, page.pageNo, page.pageSize]);

  return {
    jobList: data?.jobs ?? [],
    total: data?.total ?? 0,
    msg: error
      ? `Failed to fetch jobs: ${error.message}`
      : data
      ? "Fetched jobs"
      : "Loading the job list...",
    isLoading,
    isRefreshing,
    onSwitchChange,
    changeFilter,
    page,
    setPage: (key: "pageSize" | "pageNo", val: number) =>
      setPage((current) => {
        const value = Math.max(
          1,
          Math.floor(val) || (key === "pageSize" ? 10 : 1),
        );
        return key === "pageSize"
          ? { pageNo: 1, pageSize: Math.min(value, 500) }
          : { ...current, pageNo: value };
      }),
  };
};

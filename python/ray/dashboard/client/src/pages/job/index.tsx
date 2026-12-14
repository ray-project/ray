import {
  Box,
  InputAdornment,
  Switch,
  Table,
  TableBody,
  TableCell,
  TableContainer,
  TableHead,
  TableRow,
  TextField,
  Typography,
} from "@mui/material";
import Autocomplete from "@mui/material/Autocomplete";
import Pagination from "@mui/material/Pagination";
import React, { useEffect, useState } from "react";
import { Outlet } from "react-router-dom";
import Loading from "../../components/Loading";
import { SearchInput } from "../../components/SearchComponent";
import TitleCard from "../../components/TitleCard";
import { HelpInfo } from "../../components/Tooltip";
import { MainNavPageInfo } from "../layout/mainNavContext";
import { useJobList } from "./hook/useJobList";
import { JobRow } from "./JobRow";

const columns = [
  { label: "Job ID" },
  {
    label: "Name",
    helpInfo: (
      <Typography>
        The job name from the <code>job_name</code> key in the job's metadata.
      </Typography>
    ),
  },
  { label: "Submission ID" },
  { label: "Entrypoint" },
  { label: "Status" },
  { label: "Status message" },
  { label: "Duration" },
  {
    label: "Tasks",
    helpInfo: (
      <Typography>
        The progress of the all submitted tasks per job. Tasks that are not yet
        submitted do not show up in the progress bar.
      </Typography>
    ),
  },
  {
    label: "Actions",
  },
  { label: "StartTime" },
  { label: "EndTime" },
  { label: "Driver Pid" },
];

const JobList = () => {
  const {
    msg,
    isLoading,
    isRefreshing,
    onSwitchChange,
    jobList,
    total,
    changeFilter,
    page,
    setPage,
  } = useJobList();

  const [pageSizeInput, setPageSizeInput] = useState(String(page.pageSize));
  useEffect(() => {
    setPageSizeInput(String(page.pageSize));
  }, [page.pageSize]);

  const applyPageSize = () => {
    const value = Number(pageSizeInput);
    if (Number.isInteger(value) && value >= 1 && value <= 500) {
      if (value !== page.pageSize) {
        setPage("pageSize", value);
      }
      setPageSizeInput(String(value));
    } else {
      setPageSizeInput(String(page.pageSize));
    }
  };

  const maxPage = Math.max(1, Math.ceil(total / page.pageSize));

  return (
    <Box sx={{ padding: 2, width: "100%" }}>
      <Loading loading={isLoading} />
      <TitleCard title="JOBS">
        Auto Refresh:
        <Switch
          checked={isRefreshing}
          onChange={(event) => {
            onSwitchChange(event);
          }}
          name="refresh"
          inputProps={{ "aria-label": "secondary checkbox" }}
        />
        <br />
        Request Status: {msg}
      </TitleCard>
      <TitleCard title="Job List">
        <TableContainer>
          <Box
            sx={{
              display: "flex",
              alignItems: "center",
              gap: 2,
              paddingTop: 1,
            }}
          >
            <SearchInput
              label="Job ID"
              onChange={(value) => changeFilter("job_id", value)}
            />
            <SearchInput
              label="Name"
              onChange={(value) => changeFilter("name", value)}
            />
            <SearchInput
              label="Submission ID"
              onChange={(value) => changeFilter("submission_id", value)}
            />
            <TextField
              sx={{ width: 120 }}
              label="Page Size"
              size="small"
              type="number"
              value={pageSizeInput}
              inputProps={{ min: 1, max: 500 }}
              onChange={({ target: { value } }) => setPageSizeInput(value)}
              onBlur={applyPageSize}
              onKeyDown={(event) => {
                if (event.key === "Enter") {
                  event.preventDefault();
                  applyPageSize();
                }
              }}
              InputProps={{
                endAdornment: (
                  <InputAdornment position="end">Per Page</InputAdornment>
                ),
              }}
            />
            <Autocomplete
              sx={{
                height: 35,
                width: 150,
                "& .MuiSvgIcon-root": {
                  color: "text.secondary",
                },
              }}
              options={["PENDING", "RUNNING", "SUCCEEDED", "STOPPED", "FAILED"]}
              onInputChange={(event, value) =>
                changeFilter("status", value.trim())
              }
              renderInput={(params) => <TextField {...params} label="Status" />}
            />
          </Box>
          <div>
            <Pagination
              count={maxPage}
              page={Math.min(page.pageNo, maxPage)}
              onChange={(e, pageNo) => setPage("pageNo", pageNo)}
            />
          </div>
          <Table>
            <TableHead>
              <TableRow>
                {columns.map(({ label, helpInfo }) => (
                  <TableCell align="center" key={label}>
                    <Box
                      display="flex"
                      justifyContent="center"
                      alignItems="center"
                    >
                      {label}
                      {helpInfo && (
                        <HelpInfo sx={{ marginLeft: 1 }}>{helpInfo}</HelpInfo>
                      )}
                    </Box>
                  </TableCell>
                ))}
              </TableRow>
            </TableHead>
            <TableBody>
              {jobList.map((job, index) => {
                const { job_id, submission_id } = job;
                return (
                  <JobRow key={job_id ?? submission_id ?? index} job={job} />
                );
              })}
            </TableBody>
          </Table>
        </TableContainer>
      </TitleCard>
    </Box>
  );
};

/**
 * Jobs page for the new information hierarchy
 */
export const JobsLayout = () => {
  return (
    <React.Fragment>
      <MainNavPageInfo
        pageInfo={{
          title: "Jobs",
          id: "jobs",
          path: "/jobs",
        }}
      />
      <Outlet />
    </React.Fragment>
  );
};

export default JobList;

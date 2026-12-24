import {
  KeyboardArrowDown,
  KeyboardArrowUp,
  SearchOutlined,
} from "@mui/icons-material";
import {
  Box,
  Button,
  IconButton,
  InputAdornment,
  LinearProgress,
  Paper,
  Table,
  TableBody,
  TableCell,
  TableContainer,
  TableHead,
  TableRow,
  TextField,
  TextFieldProps,
} from "@mui/material";
import Autocomplete from "@mui/material/Autocomplete";
import Pagination from "@mui/material/Pagination";
import dayjs from "dayjs";
import React, { useContext, useEffect, useState } from "react";
import { Link } from "react-router-dom";
import { GlobalContext } from "../App";
import { NodeLink } from "../common/links";
import { sliceToPage } from "../common/util";
import { getEvents, getGlobalEvents } from "../service/event";
import { Event } from "../type/event";
import { useFilter } from "../util/hook";
import { StatusChip } from "./StatusChip";

type EventTableProps = {
  job_id?: string;
};

const useEventTable = (props: EventTableProps) => {
  const { job_id } = props;
  const [loading, setLoading] = useState(true);
  const { changeFilter: _changeFilter, filterFunc } = useFilter();
  const [events, setEvents] = useState<Event[]>([]);
  const [pagination, setPagination] = useState({
    pageNo: 1,
    pageSize: 10,
    total: 0,
  });
  const changePage = (key: string, value: number) => {
    setPagination({ ...pagination, [key]: value });
  };
  const realLen = events.filter(filterFunc).length;
  const { pageSize } = pagination;
  const changeFilter: typeof _changeFilter = (...params) => {
    _changeFilter(...params);
    setPagination({
      ...pagination,
      pageNo: 1,
    });
  };

  useEffect(() => {
    const getEvent = async () => {
      try {
        if (job_id) {
          const rsp = await getEvents(job_id);
          if (rsp?.data?.data?.events) {
            setEvents(
              rsp.data.data.events.sort(
                (a, b) => Number(b.timestamp) - Number(a.timestamp),
              ),
            );
          }
        } else {
          const rsp = await getGlobalEvents();
          if (rsp?.data?.data?.events) {
            setEvents(
              Object.values(rsp.data.data.events)
                .reduce((a, b) => a.concat(b))
                .sort((a, b) => Number(b.timestamp) - Number(a.timestamp)),
            );
          }
        }
      } catch (e) {
      } finally {
        setLoading(false);
      }
    };

    getEvent();
  }, [job_id]);

  useEffect(() => {
    setPagination((p) => ({
      ...p,
      total: Math.ceil(realLen / p.pageSize),
      pageNo: 1,
    }));
  }, [realLen, pageSize]);

  return {
    events: sliceToPage(
      events.filter(filterFunc),
      pagination.pageNo,
      pagination.pageSize,
    ).items,
    changeFilter,
    pagination,
    changePage,
    labelOptions: Array.from(new Set(events.map((e) => e.label))),
    hostOptions: Array.from(
      new Set(events.map((e) => e.sourceHostname || e.hostName)),
    ),
    sourceOptions: Array.from(new Set(events.map((e) => e.sourceType))),
    severityOptions: Array.from(new Set(events.map((e) => e.severity))),
    loading,
    reverseEvents: () => {
      setEvents([...events.reverse()]);
    },
  };
};

const EventTable = (props: EventTableProps) => {
  const {
    events,
    changeFilter,
    pagination,
    changePage,
    labelOptions,
    hostOptions,
    sourceOptions,
    severityOptions,
    loading,
    reverseEvents,
  } = useEventTable(props);

  if (loading) {
    return <LinearProgress />;
  }

  const pageControls = pagination.total > 1 && (
    <Pagination
      sx={{ display: "flex", justifyContent: "flex-end", my: 1 }}
      count={pagination.total}
      page={pagination.pageNo}
      onChange={(_, value) => changePage("pageNo", value)}
    />
  );

  return (
    <Box sx={{ mt: 2 }}>
      <Box
        sx={{
          display: "flex",
          alignItems: "center",
          flexWrap: "wrap",
          gap: 1.5,
          mb: 2,
          "& .MuiAutocomplete-root .MuiSvgIcon-root": {
            color: "text.secondary",
          },
        }}
      >
        <Autocomplete
          sx={{ width: 200 }}
          options={labelOptions}
          onInputChange={(_: any, value: string) => {
            changeFilter("label", value.trim());
          }}
          renderInput={(params: TextFieldProps) => (
            <TextField {...params} label="Label" />
          )}
        />
        <Autocomplete
          sx={{ width: 200 }}
          options={hostOptions}
          onInputChange={(_: any, value: string) => {
            changeFilter("sourceHostname", value.trim());
          }}
          renderInput={(params: TextFieldProps) => (
            <TextField {...params} label="Host" />
          )}
        />
        <Autocomplete
          sx={{ width: 120 }}
          options={sourceOptions}
          onInputChange={(_: any, value: string) => {
            changeFilter("sourceType", value.trim());
          }}
          renderInput={(params: TextFieldProps) => (
            <TextField {...params} label="Source" />
          )}
        />
        <Autocomplete
          sx={{ width: 140 }}
          options={severityOptions}
          onInputChange={(_: any, value: string) => {
            changeFilter("severity", value.trim());
          }}
          renderInput={(params: TextFieldProps) => (
            <TextField {...params} label="Severity" />
          )}
        />
        <TextField
          sx={{ flex: "1 1 180px" }}
          label="Message"
          InputProps={{
            onChange: ({ target: { value } }) => {
              changeFilter("message", value.trim());
            },
            endAdornment: (
              <InputAdornment position="end">
                <SearchOutlined
                  sx={(theme) => ({ color: theme.palette.text.secondary })}
                />
              </InputAdornment>
            ),
          }}
        />
        <TextField
          label="Page Size"
          sx={{ width: 120 }}
          size="small"
          defaultValue={10}
          InputProps={{
            onChange: ({ target: { value } }) => {
              changePage("pageSize", Math.min(Number(value), 500) || 10);
            },
            endAdornment: (
              <InputAdornment position="end">Per Page</InputAdornment>
            ),
          }}
        />
        <Button size="small" variant="contained" onClick={reverseEvents}>
          Reverse
        </Button>
      </Box>
      {pageControls}
      {events.length === 0 ? (
        <Box sx={{ p: 2, textAlign: "center" }}>No Events Yet.</Box>
      ) : (
        <TableContainer component={Paper} variant="outlined">
          <Table
            size="small"
            aria-label="Events"
            sx={{ tableLayout: "fixed", minWidth: 800 }}
          >
            <TableHead>
              <TableRow sx={{ bgcolor: "action.hover" }}>
                <TableCell width={170}>Time</TableCell>
                <TableCell width={110}>Severity</TableCell>
                <TableCell width={125}>Source</TableCell>
                <TableCell width="22%">Host</TableCell>
                <TableCell>Message</TableCell>
                <TableCell width={56} aria-label="Details" />
              </TableRow>
            </TableHead>
            <TableBody>
              {events.map((event) => (
                <EventRow key={event.eventId} event={event} />
              ))}
            </TableBody>
          </Table>
        </TableContainer>
      )}
      {pageControls}
    </Box>
  );
};

const EventRow = ({ event }: { event: Event }) => {
  const { nodeMap } = useContext(GlobalContext);
  const [expanded, setExpanded] = useState(false);
  const {
    label,
    message,
    timestamp,
    timeStamp,
    sourceType,
    sourceHostname,
    hostName,
    sourcePid,
    pid,
    eventId,
    jobId,
    jobName,
    nodeId,
    severity,
    customFields,
  } = event;
  const hostname = sourceHostname || hostName;
  const hostNodeId = nodeId || nodeMap[hostname];
  const realTimestamp =
    timeStamp ||
    dayjs(Math.floor(timestamp * 1000)).format("YYYY-MM-DD HH:mm:ss");

  return (
    <React.Fragment>
      <TableRow hover sx={{ overflowWrap: "anywhere" }}>
        <TableCell>{realTimestamp}</TableCell>
        <TableCell>
          <StatusChip status={severity} type="severity" />
        </TableCell>
        <TableCell>{sourceType}</TableCell>
        <TableCell>
          {hostNodeId ? (
            <NodeLink nodeId={hostNodeId}>{hostname}</NodeLink>
          ) : (
            hostname
          )}
        </TableCell>
        <TableCell>
          <Box
            sx={{
              whiteSpace: "pre-wrap",
              display: "-webkit-box",
              WebkitBoxOrient: "vertical",
              WebkitLineClamp: expanded ? "unset" : 2,
              overflow: "hidden",
            }}
          >
            {message}
          </Box>
        </TableCell>
        <TableCell padding="none" align="center">
          <IconButton
            size="small"
            sx={{ color: "text.secondary" }}
            aria-label={expanded ? "Hide event details" : "Show event details"}
            aria-expanded={expanded}
            onClick={() => setExpanded(!expanded)}
          >
            {expanded ? <KeyboardArrowUp /> : <KeyboardArrowDown />}
          </IconButton>
        </TableCell>
      </TableRow>
      {expanded && (
        <TableRow>
          <TableCell
            colSpan={6}
            sx={{ bgcolor: "action.hover", overflowWrap: "anywhere", py: 1.5 }}
          >
            <Box
              sx={{
                display: "flex",
                flexWrap: "wrap",
                columnGap: 3,
                rowGap: 1,
              }}
            >
              {label && <span>Label: {label}</span>}
              <span>PID: {pid || sourcePid}</span>
              {jobId && (
                <span>
                  Job ID: <Link to={`/jobs/${jobId}`}>{jobId}</Link>
                </span>
              )}
              {jobName && <span>Job name: {jobName}</span>}
              {eventId && <span>Event ID: {eventId}</span>}
              {nodeId && <span>Node ID: {nodeId}</span>}
            </Box>
            {customFields && Object.keys(customFields).length > 0 && (
              <Box component="pre" sx={{ whiteSpace: "pre-wrap", mb: 0 }}>
                Custom fields: {JSON.stringify(customFields, null, 2)}
              </Box>
            )}
          </TableCell>
        </TableRow>
      )}
    </React.Fragment>
  );
};

export default EventTable;

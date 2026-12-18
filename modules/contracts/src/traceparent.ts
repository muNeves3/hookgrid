const TRACEPARENT_REGEX =
  /^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/;
const TRACE_ID_REGEX = /^[0-9a-f]{32}$/;
const PARENT_ID_REGEX = /^[0-9a-f]{16}$/;
const FLAGS_REGEX = /^[0-9a-f]{2}$/;

const ALL_ZERO_TRACE_ID = "00000000000000000000000000000000";
const ALL_ZERO_PARENT_ID = "0000000000000000";

export interface ParsedTraceparent {
  raw: string;
  traceId: string;
  parentId: string;
  flags: string;
}

export function parseTraceparent(
  header: string | undefined,
): ParsedTraceparent | null {
  if (header === undefined) {
    return null;
  }

  const trimmed = header.trim();
  const match = TRACEPARENT_REGEX.exec(trimmed);
  if (match === null) {
    return null;
  }

  const traceId = match[1];
  const parentId = match[2];
  const flags = match[3];

  if (
    traceId === undefined ||
    parentId === undefined ||
    flags === undefined
  ) {
    return null;
  }

  if (traceId === ALL_ZERO_TRACE_ID || parentId === ALL_ZERO_PARENT_ID) {
    return null;
  }

  return {
    raw: trimmed,
    traceId,
    parentId,
    flags,
  };
}

export function formatTraceparent(
  traceId: string,
  parentId: string,
  flags = "01",
): string {
  if (!TRACE_ID_REGEX.test(traceId) || traceId === ALL_ZERO_TRACE_ID) {
    throw new Error("Invalid W3C traceId");
  }
  if (!PARENT_ID_REGEX.test(parentId) || parentId === ALL_ZERO_PARENT_ID) {
    throw new Error("Invalid W3C parentId");
  }
  if (!FLAGS_REGEX.test(flags)) {
    throw new Error("Invalid W3C trace flags");
  }

  return `00-${traceId}-${parentId}-${flags}`;
}

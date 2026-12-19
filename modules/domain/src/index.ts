export const EVENT_STATUSES = [
  "PENDING",
  "ENQUEUED",
  "DELIVERING",
  "SUCCEEDED",
  "RETRY_SCHEDULED",
  "DLQ",
] as const;

export type EventStatus = (typeof EVENT_STATUSES)[number];

export const INITIAL_EVENT_STATUS: EventStatus = "PENDING";

const ALLOWED_TRANSITIONS: Record<EventStatus, readonly EventStatus[]> = {
  PENDING: ["ENQUEUED"],
  ENQUEUED: ["DELIVERING"],
  DELIVERING: ["SUCCEEDED", "RETRY_SCHEDULED", "DLQ"],
  RETRY_SCHEDULED: ["ENQUEUED"],
  DLQ: ["ENQUEUED"],
  SUCCEEDED: [],
};

export function canTransition(from: EventStatus, to: EventStatus): boolean {
  return ALLOWED_TRANSITIONS[from].includes(to);
}

export {
  canonicalizeJson,
  CanonicalJsonError,
  DEFAULT_CANONICAL_JSON_MAX_DEPTH,
} from "./canonical-json.js";

export {
  computeBackoffMs,
  type BackoffJitter,
  type BackoffPolicy,
} from "./backoff.js";

export {
  SIGNATURE_VERSION,
  DEFAULT_TIMESTAMP_TOLERANCE_SECONDS,
  buildSignedPayload,
  formatSignatureHeader,
  parseSignatureHeader,
  isTimestampWithinTolerance,
  selectActiveSecrets,
  type ActiveSecretsInput,
} from "./webhook-signature.js";

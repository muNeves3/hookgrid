export type { Pool, PoolClient } from "pg";

export {
  createPool,
  checkDatabaseHealth,
  type DatabaseConfig,
} from "./pool.js";

export { withTransaction, type Queryable } from "./transaction.js";

export { isPgErrorCode, InvalidCursorError } from "./errors.js";

export {
  createTenant,
  findTenantByApiKeyHash,
  type CreateTenantParams,
  type TenantAuthRecord,
} from "./tenant-repository.js";

export {
  createEndpoint,
  findEndpointById,
  listEndpointsByTenant,
  updateEndpoint,
  rotateEndpointSecret,
  type CreateEndpointParams,
  type ListEndpointsParams,
  type ListEndpointsResult,
  type RotateEndpointSecretParams,
  type RotatedEndpointSecretRecord,
} from "./endpoint-repository.js";

export {
  ingestEventWithOutbox,
  findEventWithSummary,
  type IngestEventParams,
  type IngestedEventRecord,
  type IngestEventWithOutboxResult,
} from "./event-ingestion-repository.js";

export {
  processPendingOutboxBatch,
  sanitizeErrorMessage,
  type OutboxRecord,
  type OutboxFailure,
  type OutboxPublishBatchResult,
  type OutboxBatchSummary,
  type ProcessPendingOutboxBatchOptions,
  type OutboxPublishBatchFn,
} from "./outbox-repository.js";

export {
  claimDeliveryForAttempt,
  recordDeliveryOutcome,
  type DeliveryAttemptOutcome,
  type DeliveryTerminalOrRetryStatus,
  type ClaimDeliveryForAttemptParams,
  type ClaimedDeliveryInfo,
  type ClaimedEndpointInfo,
  type ClaimDeliveryResult,
  type RecordDeliveryOutcomeInput,
  type RecordDeliveryOutcomeResult,
} from "./delivery-repository.js";

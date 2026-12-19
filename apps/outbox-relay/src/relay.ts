import { computeBackoffMs } from "@hookgrid/domain";
import { parseTraceparent } from "@hookgrid/contracts";
import {
  processPendingOutboxBatch,
  sanitizeErrorMessage,
  type OutboxBatchSummary,
  type OutboxRecord,
  type Pool,
} from "@hookgrid/persistence";
import type { MessagePublisher } from "@hookgrid/messaging";

export interface RelayLogger {
  info(obj: Record<string, unknown>, msg?: string): void;
  warn(obj: Record<string, unknown>, msg?: string): void;
  error(obj: Record<string, unknown>, msg?: string): void;
  debug(obj: Record<string, unknown>, msg?: string): void;
}

export interface RelayRuntimeConfig {
  outboxBatchSize: number;
  outboxPollIntervalMs: number;
  outboxMaxAttempts: number;
  outboxRetryBaseMs: number;
  outboxRetryMaxMs: number;
  dbStatementTimeoutMs: number;
  dbIdleTxTimeoutMs: number;
}

export interface CreateOutboxRelayOptions {
  pool: Pool;
  publisher: MessagePublisher;
  config: RelayRuntimeConfig;
  logger: RelayLogger;
  random?: () => number;
}

export interface OutboxRelaySnapshot {
  running: boolean;
  lastPollAt: string | null;
  lastSuccessAt: string | null;
  consecutiveFailures: number;
}

export interface OutboxRelay {
  runOnce(): Promise<OutboxBatchSummary>;
  start(): void;
  stop(): Promise<void>;
  isStopping(): boolean;
  getSnapshot(): OutboxRelaySnapshot;
}

function extractTraceContext(record: OutboxRecord): {
  traceId: string | undefined;
  spanId: string | undefined;
  invalidTraceparent: boolean;
} {
  if (record.traceparent !== null) {
    const parsed = parseTraceparent(record.traceparent);
    if (parsed !== null) {
      return {
        traceId: parsed.traceId,
        spanId: parsed.parentId,
        invalidTraceparent: false,
      };
    }
    return {
      traceId: undefined,
      spanId: undefined,
      invalidTraceparent: true,
    };
  }

  const headerTraceparent = record.headers.traceparent;
  if (typeof headerTraceparent === "string") {
    const parsed = parseTraceparent(headerTraceparent);
    if (parsed !== null) {
      return {
        traceId: parsed.traceId,
        spanId: parsed.parentId,
        invalidTraceparent: false,
      };
    }
  }

  return {
    traceId: undefined,
    spanId: undefined,
    invalidTraceparent: true,
  };
}

function sleepWithAbort(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0 || signal.aborted) {
    return Promise.resolve();
  }

  return new Promise((resolve) => {
    const onAbort = (): void => {
      clearTimeout(timer);
      resolve();
    };

    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);

    signal.addEventListener("abort", onAbort, { once: true });
  });
}

export function createOutboxRelay(
  options: CreateOutboxRelayOptions,
): OutboxRelay {
  const { pool, publisher, config, logger } = options;
  const randomFn = options.random ?? Math.random;

  let running = false;
  let stopping = false;
  let lastPollAt: string | null = null;
  let lastSuccessAt: string | null = null;
  let consecutiveFailures = 0;

  let abortController: AbortController | null = null;
  let loopPromise: Promise<void> | null = null;
  let inFlightTick: Promise<OutboxBatchSummary> | null = null;

  async function runOnce(): Promise<OutboxBatchSummary> {
    lastPollAt = new Date().toISOString();

    const tickPromise = processPendingOutboxBatch(
      pool,
      {
        batchSize: config.outboxBatchSize,
        maxAttempts: config.outboxMaxAttempts,
        retryBaseMs: config.outboxRetryBaseMs,
        retryMaxMs: config.outboxRetryMaxMs,
        statementTimeoutMs: config.dbStatementTimeoutMs,
        idleInTransactionSessionTimeoutMs: config.dbIdleTxTimeoutMs,
        random: randomFn,
      },
      async (records) => {
        const recordsById = new Map<string, OutboxRecord>();
        const traceById = new Map<
          string,
          { traceId: string | undefined; spanId: string | undefined }
        >();

        for (const record of records) {
          recordsById.set(record.id, record);
          const traceCtx = extractTraceContext(record);
          traceById.set(record.id, {
            traceId: traceCtx.traceId,
            spanId: traceCtx.spanId,
          });

          if (traceCtx.invalidTraceparent) {
            logger.warn(
              {
                outbox_id: record.id,
                event_id: record.eventId,
                delivery_id: record.deliveryId,
                tenant_id: record.tenantId,
                topic: record.topic,
                attempt_number: record.attemptCount + 1,
              },
              "Malformed or missing W3C traceparent on outbox record; omitting header",
            );
          }
        }

        const result = await publisher.publishOutboxBatch(records);

        for (const id of result.succeededIds) {
          const record = recordsById.get(id);
          if (record === undefined) continue;
          const trace = traceById.get(id);
          logger.debug(
            {
              outbox_id: record.id,
              event_id: record.eventId,
              delivery_id: record.deliveryId,
              tenant_id: record.tenantId,
              topic: record.topic,
              trace_id: trace?.traceId,
              span_id: trace?.spanId,
              attempt_number: record.attemptCount + 1,
            },
            "Outbox record published to broker",
          );
        }

        for (const failure of result.transientFailures) {
          const record = recordsById.get(failure.id);
          if (record === undefined) continue;
          const trace = traceById.get(failure.id);
          logger.warn(
            {
              outbox_id: record.id,
              event_id: record.eventId,
              delivery_id: record.deliveryId,
              tenant_id: record.tenantId,
              topic: record.topic,
              trace_id: trace?.traceId,
              span_id: trace?.spanId,
              attempt_number: record.attemptCount + 1,
              error: sanitizeErrorMessage(failure.error),
            },
            "Transient failure publishing outbox record",
          );
        }

        for (const failure of result.permanentFailures) {
          const record = recordsById.get(failure.id);
          if (record === undefined) continue;
          const trace = traceById.get(failure.id);
          logger.error(
            {
              outbox_id: record.id,
              event_id: record.eventId,
              delivery_id: record.deliveryId,
              tenant_id: record.tenantId,
              topic: record.topic,
              trace_id: trace?.traceId,
              span_id: trace?.spanId,
              attempt_number: record.attemptCount + 1,
              error: sanitizeErrorMessage(failure.error),
            },
            "Permanent failure publishing outbox record; marked as FAILED",
          );
        }

        return result;
      },
    );

    inFlightTick = tickPromise;

    try {
      const summary = await tickPromise;

      if (summary.hadTransientFailure) {
        consecutiveFailures += 1;
      } else {
        consecutiveFailures = 0;
        lastSuccessAt = new Date().toISOString();
      }

      if (summary.claimed > 0) {
        logger.info(
          {
            claimed: summary.claimed,
            enqueued: summary.enqueued,
            retried: summary.retried,
            failed: summary.failed,
            had_transient_failure: summary.hadTransientFailure,
          },
          "Processed outbox batch",
        );
      }

      return summary;
    } catch (err: unknown) {
      consecutiveFailures += 1;
      throw err;
    } finally {
      if (inFlightTick === tickPromise) {
        inFlightTick = null;
      }
    }
  }

  async function runLoop(signal: AbortSignal): Promise<void> {
    while (!stopping) {
      let summary: OutboxBatchSummary | null = null;
      let tickThrew = false;

      try {
        summary = await runOnce();
      } catch (err: unknown) {
        tickThrew = true;
        logger.error({ err }, "Outbox relay tick failed unexpectedly");
      }

      if (stopping) {
        break;
      }

      if (tickThrew || (summary !== null && summary.hadTransientFailure)) {
        const delayMs = computeBackoffMs(
          Math.max(1, consecutiveFailures),
          {
            baseDelayMs: config.outboxRetryBaseMs,
            maxDelayMs: config.outboxRetryMaxMs,
            jitter: "full",
          },
          randomFn(),
        );
        await sleepWithAbort(delayMs, signal);
      } else if (
        summary !== null &&
        summary.claimed >= config.outboxBatchSize
      ) {
        // Full batch drained cleanly: immediately poll next batch without sleeping.
        continue;
      } else {
        await sleepWithAbort(config.outboxPollIntervalMs, signal);
      }
    }

    running = false;
  }

  function start(): void {
    if (running) {
      return;
    }
    stopping = false;
    running = true;
    abortController = new AbortController();
    loopPromise = runLoop(abortController.signal);
  }

  async function stop(): Promise<void> {
    stopping = true;
    abortController?.abort();

    if (loopPromise !== null) {
      await loopPromise;
      loopPromise = null;
    }

    if (inFlightTick !== null) {
      try {
        await inFlightTick;
      } catch {
        // Error was already handled or propagated to the runOnce caller.
      }
    }

    running = false;
    abortController = null;
  }

  function isStopping(): boolean {
    return stopping;
  }

  function getSnapshot(): OutboxRelaySnapshot {
    return {
      running,
      lastPollAt,
      lastSuccessAt,
      consecutiveFailures,
    };
  }

  return {
    runOnce,
    start,
    stop,
    isStopping,
    getSnapshot,
  };
}

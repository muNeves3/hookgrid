import { computeBackoffMs, selectActiveSecrets } from "@hookgrid/domain";
import {
  parseTraceparent,
  WEBHOOK_HEADERS,
  webhookOutboxEnvelopeSchema,
} from "@hookgrid/contracts";
import {
  claimDeliveryForAttempt,
  recordDeliveryOutcome,
  type DeliveryAttemptOutcome,
  type DeliveryTerminalOrRetryStatus,
  type Pool,
} from "@hookgrid/persistence";
import type { ConsumedWebhookMessage } from "@hookgrid/messaging";
import {
  decryptSecret,
  SecretDecryptionError,
  signWebhookPayload,
  type WebhookSender,
  type WebhookSendResult,
} from "@hookgrid/security-egress";

export interface DeliveryLogger {
  info(obj: Record<string, unknown>, msg?: string): void;
  warn(obj: Record<string, unknown>, msg?: string): void;
  error(obj: Record<string, unknown>, msg?: string): void;
  debug(obj: Record<string, unknown>, msg?: string): void;
}

export interface DeliveryProcessorConfig {
  httpTimeoutMs: number;
  retryBaseMs: number;
  retryMaxMs: number;
}

export interface CreateDeliveryProcessorOptions {
  pool: Pool;
  sender: WebhookSender;
  encryptionKey: Buffer;
  config: DeliveryProcessorConfig;
  logger: DeliveryLogger;
  clock?: () => Date;
  random?: () => number;
}

export interface DeliveryProcessor {
  handleMessage(message: ConsumedWebhookMessage): Promise<void>;
}

interface MappedOutcome {
  nextStatus: DeliveryTerminalOrRetryStatus;
  nextAttemptAt: Date | null;
  responseStatus: number | null;
  latencyMs: number | null;
  outcome: DeliveryAttemptOutcome;
  lastErrorCode: string | null;
  errorMessage: string | null;
  responseBodyExcerpt: string | null;
}

function isRetryableHttpStatus(statusCode: number): boolean {
  return (
    statusCode === 408 ||
    statusCode === 429 ||
    (statusCode >= 500 && statusCode <= 599)
  );
}

export function createDeliveryProcessor(
  options: CreateDeliveryProcessorOptions,
): DeliveryProcessor {
  const { pool, sender, encryptionKey, config, logger } = options;
  const clock = options.clock ?? (() => new Date());
  const random = options.random ?? Math.random;

  function buildTransientOutcome(
    attemptNumber: number,
    maxAttempts: number,
    outcome: DeliveryAttemptOutcome,
    lastErrorCode: string,
    errorMessage: string,
    responseStatus: number | null,
    responseBodyExcerpt: string | null,
    latencyMs: number,
  ): MappedOutcome {
    const canRetry = attemptNumber < maxAttempts;
    if (canRetry) {
      const delayMs = Math.max(
        1,
        computeBackoffMs(
          attemptNumber,
          {
            baseDelayMs: config.retryBaseMs,
            maxDelayMs: config.retryMaxMs,
            jitter: "full",
          },
          random(),
        ),
      );
      return {
        nextStatus: "RETRY_SCHEDULED",
        nextAttemptAt: new Date(clock().getTime() + delayMs),
        responseStatus,
        latencyMs,
        outcome,
        lastErrorCode,
        errorMessage,
        responseBodyExcerpt,
      };
    }

    return {
      nextStatus: "DLQ",
      nextAttemptAt: null,
      responseStatus,
      latencyMs,
      outcome,
      lastErrorCode,
      errorMessage,
      responseBodyExcerpt,
    };
  }

  function mapSendResult(
    result: WebhookSendResult,
    attemptNumber: number,
    maxAttempts: number,
  ): MappedOutcome {
    switch (result.kind) {
      case "ssrf_blocked":
        return {
          nextStatus: "DLQ",
          nextAttemptAt: null,
          responseStatus: null,
          latencyMs: result.latencyMs,
          outcome: "SSRF_BLOCKED",
          lastErrorCode: "SSRF_BLOCKED",
          errorMessage: result.reason,
          responseBodyExcerpt: null,
        };

      case "timeout":
        return buildTransientOutcome(
          attemptNumber,
          maxAttempts,
          "TIMEOUT",
          "TIMEOUT",
          result.message,
          null,
          null,
          result.latencyMs,
        );

      case "network_error":
        return buildTransientOutcome(
          attemptNumber,
          maxAttempts,
          "RETRYABLE_ERROR",
          "NETWORK_ERROR",
          result.message,
          null,
          null,
          result.latencyMs,
        );

      case "response": {
        const { statusCode, responseBodyExcerpt, latencyMs } = result;
        if (statusCode >= 200 && statusCode <= 299) {
          return {
            nextStatus: "SUCCEEDED",
            nextAttemptAt: null,
            responseStatus: statusCode,
            latencyMs,
            outcome: "SUCCEEDED",
            lastErrorCode: null,
            errorMessage: null,
            responseBodyExcerpt,
          };
        }

        if (statusCode >= 300 && statusCode <= 399) {
          return {
            nextStatus: "DLQ",
            nextAttemptAt: null,
            responseStatus: statusCode,
            latencyMs,
            outcome: "PERMANENT_ERROR",
            lastErrorCode: "REDIRECT_NOT_FOLLOWED",
            errorMessage: `Redirect HTTP ${statusCode} is not followed`,
            responseBodyExcerpt,
          };
        }

        if (isRetryableHttpStatus(statusCode)) {
          return buildTransientOutcome(
            attemptNumber,
            maxAttempts,
            "RETRYABLE_ERROR",
            `HTTP_${statusCode}`,
            `Endpoint responded with retryable HTTP ${statusCode}`,
            statusCode,
            responseBodyExcerpt,
            latencyMs,
          );
        }

        if (statusCode >= 400 && statusCode <= 499) {
          return {
            nextStatus: "DLQ",
            nextAttemptAt: null,
            responseStatus: statusCode,
            latencyMs,
            outcome: "PERMANENT_ERROR",
            lastErrorCode: `HTTP_${statusCode}`,
            errorMessage: `Endpoint responded with permanent HTTP ${statusCode}`,
            responseBodyExcerpt,
          };
        }

        return buildTransientOutcome(
          attemptNumber,
          maxAttempts,
          "RETRYABLE_ERROR",
          `HTTP_${statusCode}`,
          `Endpoint responded with unexpected HTTP ${statusCode}`,
          statusCode,
          responseBodyExcerpt,
          latencyMs,
        );
      }
    }
  }

  return {
    async handleMessage(message: ConsumedWebhookMessage): Promise<void> {
      let rawParsed: unknown;
      try {
        rawParsed = JSON.parse(message.value);
      } catch {
        logger.error(
          {
            topic: message.topic,
            partition: message.partition,
            offset: message.offset,
          },
          "Dropping poison Kafka message with invalid JSON",
        );
        return;
      }

      const envelopeResult = webhookOutboxEnvelopeSchema.safeParse(rawParsed);
      if (!envelopeResult.success) {
        logger.error(
          {
            topic: message.topic,
            partition: message.partition,
            offset: message.offset,
            issue_count: envelopeResult.error.issues.length,
          },
          "Dropping poison Kafka message failing webhookOutboxEnvelopeSchema",
        );
        return;
      }

      const envelope = envelopeResult.data;

      if (
        (message.headers.delivery_id !== undefined &&
          message.headers.delivery_id !== envelope.deliveryId) ||
        (message.headers.tenant_id !== undefined &&
          message.headers.tenant_id !== envelope.tenantId) ||
        (message.headers.event_id !== undefined &&
          message.headers.event_id !== envelope.eventId)
      ) {
        logger.error(
          {
            topic: message.topic,
            partition: message.partition,
            offset: message.offset,
            tenant_id: envelope.tenantId,
            event_id: envelope.eventId,
            delivery_id: envelope.deliveryId,
          },
          "Dropping Kafka message due to header/envelope identity mismatch",
        );
        return;
      }

      const rawTraceparent = message.headers.traceparent;
      const parsedTraceparent = parseTraceparent(rawTraceparent);
      if (rawTraceparent !== undefined && parsedTraceparent === null) {
        logger.warn(
          {
            tenant_id: envelope.tenantId,
            event_id: envelope.eventId,
            delivery_id: envelope.deliveryId,
          },
          "Ignoring malformed traceparent header on Kafka message",
        );
      }

      const traceId = parsedTraceparent?.traceId ?? null;
      const spanId = parsedTraceparent?.parentId ?? null;

      const claim = await claimDeliveryForAttempt(pool, {
        deliveryId: envelope.deliveryId,
        tenantId: envelope.tenantId,
      });

      if (claim.kind === "already_succeeded" || claim.kind === "in_dlq") {
        logger.info(
          {
            trace_id: traceId,
            span_id: spanId,
            tenant_id: envelope.tenantId,
            event_id: envelope.eventId,
            delivery_id: envelope.deliveryId,
            skip_reason: claim.kind,
          },
          "Skipping terminal delivery (idempotent consumption)",
        );
        return;
      }

      if (claim.kind === "not_found") {
        logger.warn(
          {
            trace_id: traceId,
            span_id: spanId,
            tenant_id: envelope.tenantId,
            event_id: envelope.eventId,
            delivery_id: envelope.deliveryId,
          },
          "Skipping unknown delivery record",
        );
        return;
      }

      if (claim.kind === "not_ready") {
        logger.warn(
          {
            trace_id: traceId,
            span_id: spanId,
            tenant_id: envelope.tenantId,
            event_id: envelope.eventId,
            delivery_id: envelope.deliveryId,
            delivery_status: claim.status,
          },
          "Delivery is not ready for consumption; deferring offset commit",
        );
        throw new Error(
          `Delivery ${envelope.deliveryId} is not ready (${claim.status})`,
        );
      }

      if (claim.kind === "in_progress") {
        logger.warn(
          {
            trace_id: traceId,
            span_id: spanId,
            tenant_id: envelope.tenantId,
            event_id: envelope.eventId,
            delivery_id: envelope.deliveryId,
          },
          "Delivery is already in progress; deferring offset commit",
        );
        throw new Error(
          `Delivery ${envelope.deliveryId} is already in progress`,
        );
      }

      const { delivery, endpoint, attemptNumber } = claim;

      if (endpoint.status !== "ACTIVE") {
        await recordDeliveryOutcome(pool, {
          deliveryId: delivery.id,
          tenantId: delivery.tenantId,
          attemptNumber,
          nextStatus: "DLQ",
          nextAttemptAt: null,
          responseStatus: null,
          latencyMs: 0,
          outcome: "PERMANENT_ERROR",
          lastErrorCode: "ENDPOINT_INACTIVE",
          errorMessage: `Endpoint is ${endpoint.status}`,
          responseBodyExcerpt: null,
          traceId,
        });

        logger.info(
          {
            trace_id: traceId,
            span_id: spanId,
            tenant_id: delivery.tenantId,
            event_id: delivery.eventId,
            delivery_id: delivery.id,
            endpoint_id: endpoint.id,
            attempt_number: attemptNumber,
            outcome: "PERMANENT_ERROR",
            endpoint_status: endpoint.status,
          },
          "Moved delivery to DLQ because endpoint is not active",
        );
        return;
      }

      let currentSecret: string;
      let previousSecret: string | null = null;
      try {
        currentSecret = decryptSecret(
          endpoint.signingSecretEncrypted,
          encryptionKey,
        );
        if (endpoint.previousSecretEncrypted !== null) {
          previousSecret = decryptSecret(
            endpoint.previousSecretEncrypted,
            encryptionKey,
          );
        }
      } catch (err: unknown) {
        const errorMessage =
          err instanceof SecretDecryptionError
            ? err.message
            : "Failed to decrypt endpoint signing secret";

        await recordDeliveryOutcome(pool, {
          deliveryId: delivery.id,
          tenantId: delivery.tenantId,
          attemptNumber,
          nextStatus: "DLQ",
          nextAttemptAt: null,
          responseStatus: null,
          latencyMs: 0,
          outcome: "PERMANENT_ERROR",
          lastErrorCode: "SECRET_DECRYPTION_FAILED",
          errorMessage,
          responseBodyExcerpt: null,
          traceId,
        });

        logger.error(
          {
            trace_id: traceId,
            span_id: spanId,
            tenant_id: delivery.tenantId,
            event_id: delivery.eventId,
            delivery_id: delivery.id,
            endpoint_id: endpoint.id,
            attempt_number: attemptNumber,
            outcome: "PERMANENT_ERROR",
          },
          "Moved delivery to DLQ due to signing secret decryption failure",
        );
        return;
      }

      const now = clock();
      const activeSecrets = selectActiveSecrets({
        current: currentSecret,
        previous: previousSecret,
        previousExpiresAt: endpoint.previousSecretExpiresAt,
        now,
      });

      const rawBody = JSON.stringify(envelope);
      const timestampSec = Math.floor(now.getTime() / 1000);
      const signed = signWebhookPayload({
        rawBody,
        timestampSec,
        secrets: activeSecrets,
      });

      const headers: Record<string, string> = {
        "Content-Type": "application/json; charset=utf-8",
        "User-Agent": "HookGrid-Webhook/1.0",
        [WEBHOOK_HEADERS.eventId]: envelope.eventId,
        [WEBHOOK_HEADERS.deliveryId]: envelope.deliveryId,
        [WEBHOOK_HEADERS.timestamp]: signed.timestampHeader,
        [WEBHOOK_HEADERS.signature]: signed.signatureHeader,
      };
      if (parsedTraceparent !== null) {
        headers[WEBHOOK_HEADERS.traceparent] = parsedTraceparent.raw;
      }

      const sendResult = await sender.send({
        url: endpoint.url,
        headers,
        rawBody,
        timeoutMs: config.httpTimeoutMs,
      });

      const mapped = mapSendResult(
        sendResult,
        attemptNumber,
        endpoint.maxAttempts,
      );

      await recordDeliveryOutcome(pool, {
        deliveryId: delivery.id,
        tenantId: delivery.tenantId,
        attemptNumber,
        nextStatus: mapped.nextStatus,
        nextAttemptAt: mapped.nextAttemptAt,
        responseStatus: mapped.responseStatus,
        latencyMs: mapped.latencyMs,
        outcome: mapped.outcome,
        lastErrorCode: mapped.lastErrorCode,
        errorMessage: mapped.errorMessage,
        responseBodyExcerpt: mapped.responseBodyExcerpt,
        traceId,
      });

      logger.info(
        {
          trace_id: traceId,
          span_id: spanId,
          tenant_id: delivery.tenantId,
          event_id: delivery.eventId,
          delivery_id: delivery.id,
          endpoint_id: endpoint.id,
          attempt_number: attemptNumber,
          outcome: mapped.outcome,
          next_status: mapped.nextStatus,
          http_status: mapped.responseStatus,
          latency_ms: mapped.latencyMs,
        },
        "Webhook delivery attempt recorded",
      );
    },
  };
}

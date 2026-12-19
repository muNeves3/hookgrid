import type { LookupFunction } from "node:net";
import { Agent, request as undiciRequest } from "undici";
import {
  resolveAndValidateDestination,
  SsrfBlockedError,
  type DnsResolver,
  type SsrfPolicy,
} from "./ssrf-guard.js";

export const DEFAULT_MAX_RESPONSE_BYTES = 16_384;
export const DEFAULT_RESPONSE_EXCERPT_BYTES = 1_024;

export interface WebhookSendRequest {
  url: string;
  headers: Record<string, string>;
  rawBody: string;
  timeoutMs: number;
}

export type WebhookSendResult =
  | {
      kind: "response";
      statusCode: number;
      responseBodyExcerpt: string;
      bodyTruncated: boolean;
      latencyMs: number;
    }
  | {
      kind: "ssrf_blocked";
      reason: string;
      latencyMs: number;
    }
  | {
      kind: "timeout";
      message: string;
      latencyMs: number;
    }
  | {
      kind: "network_error";
      message: string;
      latencyMs: number;
    };

export interface WebhookSender {
  send(request: WebhookSendRequest): Promise<WebhookSendResult>;
}

export interface CreateSafeWebhookSenderOptions {
  policy: SsrfPolicy;
  dnsResolver?: DnsResolver;
  maxResponseBytes?: number;
  responseExcerptBytes?: number;
}

const TIMEOUT_ERROR_CODES = new Set([
  "UND_ERR_HEADERS_TIMEOUT",
  "UND_ERR_BODY_TIMEOUT",
  "UND_ERR_CONNECT_TIMEOUT",
  "ETIMEDOUT",
]);

function isTimeoutError(err: unknown, depth = 0): boolean {
  if (depth > 3 || err === null || typeof err !== "object") {
    return false;
  }

  if (
    "name" in err &&
    (err.name === "TimeoutError" || err.name === "AbortError")
  ) {
    return true;
  }

  if (
    "code" in err &&
    typeof err.code === "string" &&
    TIMEOUT_ERROR_CODES.has(err.code)
  ) {
    return true;
  }

  if ("cause" in err && isTimeoutError(err.cause, depth + 1)) {
    return true;
  }

  return false;
}

function sanitizeResponseExcerpt(raw: string): string {
  let result = "";
  for (let i = 0; i < raw.length; i += 1) {
    const code = raw.charCodeAt(i);
    if (code === 0x09 || code === 0x0a || code === 0x0d || (code >= 0x20 && code !== 0x7f)) {
      result += raw.charAt(i);
    } else {
      result += " ";
    }
  }
  return result.trim();
}

function formatErrorMessage(err: unknown, fallback: string): string {
  if (err instanceof Error && err.message.length > 0) {
    return err.message.slice(0, 300);
  }
  return fallback;
}

export function createSafeWebhookSender(
  options: CreateSafeWebhookSenderOptions,
): WebhookSender {
  const maxResponseBytes =
    options.maxResponseBytes ?? DEFAULT_MAX_RESPONSE_BYTES;
  const responseExcerptBytes =
    options.responseExcerptBytes ?? DEFAULT_RESPONSE_EXCERPT_BYTES;

  if (!Number.isInteger(maxResponseBytes) || maxResponseBytes < 1) {
    throw new RangeError("maxResponseBytes must be a positive integer");
  }
  if (!Number.isInteger(responseExcerptBytes) || responseExcerptBytes < 1) {
    throw new RangeError("responseExcerptBytes must be a positive integer");
  }

  return {
    async send(req: WebhookSendRequest): Promise<WebhookSendResult> {
      const startedAt = performance.now();
      const getLatencyMs = (): number =>
        Math.max(0, Math.round(performance.now() - startedAt));

      let destination;
      try {
        destination = await resolveAndValidateDestination(
          req.url,
          options.policy,
          options.dnsResolver,
        );
      } catch (err: unknown) {
        if (err instanceof SsrfBlockedError) {
          return {
            kind: "ssrf_blocked",
            reason: err.reason,
            latencyMs: getLatencyMs(),
          };
        }
        if (isTimeoutError(err)) {
          return {
            kind: "timeout",
            message: formatErrorMessage(err, "DNS resolution timed out"),
            latencyMs: getLatencyMs(),
          };
        }
        return {
          kind: "network_error",
          message: formatErrorMessage(err, "DNS resolution failed"),
          latencyMs: getLatencyMs(),
        };
      }

      const { url, pinned } = destination;

      const pinnedLookup: LookupFunction = (_hostname, opts, callback) => {
        if (opts.all) {
          callback(null, [{ address: pinned.address, family: pinned.family }]);
        } else {
          callback(null, pinned.address, pinned.family);
        }
      };

      const agent = new Agent({
        connections: 1,
        pipelining: 0,
        keepAliveTimeout: 1_000,
        connectTimeout: req.timeoutMs,
        headersTimeout: req.timeoutMs,
        bodyTimeout: req.timeoutMs,
        connect: {
          lookup: pinnedLookup,
          timeout: req.timeoutMs,
        },
      });

      try {
        const res = await undiciRequest(url, {
          method: "POST",
          dispatcher: agent,
          headers: req.headers,
          body: req.rawBody,
          headersTimeout: req.timeoutMs,
          bodyTimeout: req.timeoutMs,
          signal: AbortSignal.timeout(req.timeoutMs),
        });

        const chunks: Buffer[] = [];
        let totalBytes = 0;
        let bodyTruncated = false;

        try {
          for await (const rawChunk of res.body) {
            const chunk = Buffer.isBuffer(rawChunk)
              ? rawChunk
              : Buffer.from(
                  rawChunk instanceof Uint8Array
                    ? rawChunk
                    : String(rawChunk),
                );

            const remaining = maxResponseBytes - totalBytes;
            if (chunk.length > remaining) {
              if (remaining > 0) {
                chunks.push(chunk.subarray(0, remaining));
                totalBytes += remaining;
              }
              bodyTruncated = true;
              res.body.on("error", () => undefined);
              res.body.destroy();
              break;
            }

            chunks.push(chunk);
            totalBytes += chunk.length;
          }
        } catch (streamErr: unknown) {
          if (!bodyTruncated) {
            throw streamErr;
          }
        }

        const combined = Buffer.concat(chunks, totalBytes);
        const excerptBuf = combined.subarray(
          0,
          Math.min(combined.length, responseExcerptBytes),
        );
        const responseBodyExcerpt = sanitizeResponseExcerpt(
          excerptBuf.toString("utf8"),
        );

        return {
          kind: "response",
          statusCode: res.statusCode,
          responseBodyExcerpt,
          bodyTruncated,
          latencyMs: getLatencyMs(),
        };
      } catch (err: unknown) {
        if (isTimeoutError(err)) {
          return {
            kind: "timeout",
            message: formatErrorMessage(err, "Webhook request timed out"),
            latencyMs: getLatencyMs(),
          };
        }
        return {
          kind: "network_error",
          message: formatErrorMessage(err, "Webhook network request failed"),
          latencyMs: getLatencyMs(),
        };
      } finally {
        await agent.destroy().catch(() => undefined);
      }
    },
  };
}

import {
  Kafka,
  Partitioners,
  logLevel,
  type Producer,
} from "kafkajs";
import type { WebhookTopic } from "@hookgrid/contracts";
import {
  buildKafkaRecord,
  PermanentMessageBuildError,
  type BuiltKafkaRecord,
  type OutboxMessageInput,
} from "./message-builder.js";

export interface PublishFailure {
  id: string;
  error: string;
}

export interface PublishBatchResult {
  succeededIds: string[];
  transientFailures: PublishFailure[];
  permanentFailures: PublishFailure[];
}

export interface MessagePublisher {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  isConnected(): boolean;
  publishOutboxBatch(
    records: readonly OutboxMessageInput[],
  ): Promise<PublishBatchResult>;
}

export interface KafkaOutboxPublisherOptions {
  brokers: readonly string[];
  clientId: string;
  requestTimeoutMs: number;
  connectionTimeoutMs?: number;
  onInvalidTraceparent?: (record: OutboxMessageInput) => void;
}

const PERMANENT_KAFKA_ERROR_TYPES = new Set([
  "MESSAGE_TOO_LARGE",
  "INVALID_TOPIC_EXCEPTION",
  "RECORD_LIST_TOO_LARGE",
  "CORRUPT_MESSAGE",
  "INVALID_RECORD",
]);

const PERMANENT_KAFKA_ERROR_CODES = new Set([2, 10, 17, 18, 87]);

function isPermanentKafkaError(err: unknown, depth = 0): boolean {
  if (depth > 3 || err === null || typeof err !== "object") {
    return false;
  }

  if (
    "type" in err &&
    typeof err.type === "string" &&
    PERMANENT_KAFKA_ERROR_TYPES.has(err.type)
  ) {
    return true;
  }

  if (
    "code" in err &&
    typeof err.code === "number" &&
    PERMANENT_KAFKA_ERROR_CODES.has(err.code)
  ) {
    return true;
  }

  if (
    "message" in err &&
    typeof err.message === "string" &&
    (err.message.includes("MESSAGE_TOO_LARGE") ||
      err.message.includes("INVALID_TOPIC_EXCEPTION"))
  ) {
    return true;
  }

  if ("originalError" in err && isPermanentKafkaError(err.originalError, depth + 1)) {
    return true;
  }

  if ("cause" in err && isPermanentKafkaError(err.cause, depth + 1)) {
    return true;
  }

  return false;
}

function formatErrorMessage(err: unknown): string {
  if (err instanceof Error) {
    return err.message || err.name;
  }
  return "Kafka publish error";
}

export class KafkaOutboxPublisher implements MessagePublisher {
  private readonly kafka: Kafka;
  private readonly producer: Producer;
  private readonly requestTimeoutMs: number;
  private readonly onInvalidTraceparent?: (record: OutboxMessageInput) => void;
  private connected = false;

  constructor(options: KafkaOutboxPublisherOptions) {
    if (options.brokers.length === 0) {
      throw new RangeError("KafkaOutboxPublisher requires at least one broker");
    }

    this.requestTimeoutMs = options.requestTimeoutMs;
    this.onInvalidTraceparent = options.onInvalidTraceparent;

    const retryConfig = {
      retries: 1,
      initialRetryTime: 200,
      maxRetryTime: 500,
    };

    this.kafka = new Kafka({
      clientId: options.clientId,
      brokers: [...options.brokers],
      connectionTimeout:
        options.connectionTimeoutMs ?? Math.min(options.requestTimeoutMs, 3_000),
      requestTimeout: options.requestTimeoutMs,
      retry: retryConfig,
      logLevel: logLevel.NOTHING,
    });

    this.producer = this.kafka.producer({
      createPartitioner: Partitioners.DefaultPartitioner,
      idempotent: true,
      maxInFlightRequests: 1,
      retry: retryConfig,
    });

    this.producer.on(this.producer.events.CONNECT, () => {
      this.connected = true;
    });

    this.producer.on(this.producer.events.DISCONNECT, () => {
      this.connected = false;
    });
  }

  public async connect(): Promise<void> {
    await this.producer.connect();
    this.connected = true;
  }

  public async disconnect(): Promise<void> {
    this.connected = false;
    await this.producer.disconnect();
  }

  public isConnected(): boolean {
    return this.connected;
  }

  public async publishOutboxBatch(
    records: readonly OutboxMessageInput[],
  ): Promise<PublishBatchResult> {
    const succeededIds: string[] = [];
    const transientFailures: PublishFailure[] = [];
    const permanentFailures: PublishFailure[] = [];

    const validRecords: BuiltKafkaRecord[] = [];

    for (const record of records) {
      try {
        const built = buildKafkaRecord(record);
        if (built.invalidTraceparent) {
          this.onInvalidTraceparent?.(record);
        }
        validRecords.push(built);
      } catch (err: unknown) {
        if (err instanceof PermanentMessageBuildError) {
          permanentFailures.push({
            id: record.id,
            error: err.message,
          });
        } else {
          permanentFailures.push({
            id: record.id,
            error: formatErrorMessage(err),
          });
        }
      }
    }

    if (validRecords.length === 0) {
      return {
        succeededIds,
        transientFailures,
        permanentFailures,
      };
    }

    const groupedByTopic = new Map<WebhookTopic, BuiltKafkaRecord[]>();
    for (const item of validRecords) {
      const list = groupedByTopic.get(item.topic);
      if (list === undefined) {
        groupedByTopic.set(item.topic, [item]);
      } else {
        list.push(item);
      }
    }

    const topicMessages = Array.from(groupedByTopic.entries()).map(
      ([topic, items]) => ({
        topic,
        messages: items.map((item) => ({
          key: item.key,
          value: item.value,
          headers: item.headers,
        })),
      }),
    );

    try {
      if (!this.connected) {
        await this.connect();
      }

      await this.producer.sendBatch({
        topicMessages,
        acks: -1,
        timeout: this.requestTimeoutMs,
      });

      for (const item of validRecords) {
        succeededIds.push(item.outboxId);
      }
    } catch (err: unknown) {
      const errorMessage = formatErrorMessage(err);
      if (isPermanentKafkaError(err)) {
        for (const item of validRecords) {
          permanentFailures.push({
            id: item.outboxId,
            error: errorMessage,
          });
        }
      } else {
        for (const item of validRecords) {
          transientFailures.push({
            id: item.outboxId,
            error: errorMessage,
          });
        }
      }
    }

    return {
      succeededIds,
      transientFailures,
      permanentFailures,
    };
  }
}

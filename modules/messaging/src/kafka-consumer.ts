import {
  Kafka,
  logLevel,
  type Consumer,
  type IHeaders,
} from "kafkajs";
import { WEBHOOK_TOPICS, type WebhookTopic } from "@hookgrid/contracts";

export interface ConsumedWebhookMessage {
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
  value: string;
  headers: Record<string, string>;
}

export type WebhookMessageHandler = (
  message: ConsumedWebhookMessage,
) => Promise<void>;

export interface MessageConsumer {
  connect(): Promise<void>;
  start(handler: WebhookMessageHandler): Promise<void>;
  disconnect(): Promise<void>;
  isConnected(): boolean;
}

export interface KafkaWebhookConsumerOptions {
  brokers: readonly string[];
  clientId: string;
  groupId: string;
  topic?: WebhookTopic;
  fromBeginning?: boolean;
  concurrency?: number;
  sessionTimeoutMs?: number;
  heartbeatIntervalMs?: number;
}

const DEFAULT_CONCURRENCY = 3;
const MAX_CONCURRENCY = 32;

function decodeKafkaHeaders(rawHeaders: IHeaders | undefined): Record<string, string> {
  const headers: Record<string, string> = {};
  if (rawHeaders === undefined) {
    return headers;
  }

  for (const [key, rawValue] of Object.entries(rawHeaders)) {
    if (typeof rawValue === "string") {
      headers[key] = rawValue;
    } else if (Buffer.isBuffer(rawValue)) {
      headers[key] = rawValue.toString("utf8");
    } else if (Array.isArray(rawValue)) {
      const first = rawValue[0];
      if (typeof first === "string") {
        headers[key] = first;
      } else if (Buffer.isBuffer(first)) {
        headers[key] = first.toString("utf8");
      }
    }
  }

  return headers;
}

export class KafkaWebhookConsumer implements MessageConsumer {
  private readonly kafka: Kafka;
  private readonly consumer: Consumer;
  private readonly topic: WebhookTopic;
  private readonly fromBeginning: boolean;
  private readonly concurrency: number;
  private connected = false;
  private started = false;

  constructor(options: KafkaWebhookConsumerOptions) {
    if (options.brokers.length === 0) {
      throw new RangeError("KafkaWebhookConsumer requires at least one broker");
    }

    const concurrency = options.concurrency ?? DEFAULT_CONCURRENCY;
    if (
      !Number.isInteger(concurrency) ||
      concurrency < 1 ||
      concurrency > MAX_CONCURRENCY
    ) {
      throw new RangeError(
        `KafkaWebhookConsumer concurrency must be an integer between 1 and ${MAX_CONCURRENCY}`,
      );
    }

    this.topic = options.topic ?? WEBHOOK_TOPICS.fresh;
    this.fromBeginning = options.fromBeginning ?? false;
    this.concurrency = concurrency;

    this.kafka = new Kafka({
      clientId: options.clientId,
      brokers: [...options.brokers],
      retry: {
        initialRetryTime: 200,
        maxRetryTime: 5_000,
        retries: 5,
      },
      logLevel: logLevel.NOTHING,
    });

    this.consumer = this.kafka.consumer({
      groupId: options.groupId,
      sessionTimeout: options.sessionTimeoutMs ?? 30_000,
      heartbeatInterval: options.heartbeatIntervalMs ?? 3_000,
    });

    this.consumer.on(this.consumer.events.CONNECT, () => {
      this.connected = true;
    });

    this.consumer.on(this.consumer.events.GROUP_JOIN, () => {
      this.connected = true;
    });

    this.consumer.on(this.consumer.events.DISCONNECT, () => {
      this.connected = false;
    });

    this.consumer.on(this.consumer.events.CRASH, () => {
      this.connected = false;
    });

    this.consumer.on(this.consumer.events.STOP, () => {
      this.connected = false;
    });
  }

  public async connect(): Promise<void> {
    await this.consumer.connect();
    this.connected = true;
  }

  public async start(handler: WebhookMessageHandler): Promise<void> {
    if (this.started) {
      return;
    }

    if (!this.connected) {
      await this.connect();
    }

    await this.consumer.subscribe({
      topics: [this.topic],
      fromBeginning: this.fromBeginning,
    });

    this.started = true;

    await this.consumer.run({
      autoCommit: false,
      eachBatchAutoResolve: false,
      partitionsConsumedConcurrently: this.concurrency,
      eachBatch: async ({
        batch,
        resolveOffset,
        heartbeat,
        isRunning,
        isStale,
      }) => {
        for (const message of batch.messages) {
          if (!isRunning() || isStale()) {
            break;
          }

          const consumed: ConsumedWebhookMessage = {
            topic: batch.topic,
            partition: batch.partition,
            offset: message.offset,
            key: message.key !== null ? message.key.toString("utf8") : null,
            value:
              message.value !== null ? message.value.toString("utf8") : "",
            headers: decodeKafkaHeaders(message.headers),
          };

          await handler(consumed);

          resolveOffset(message.offset);
          const nextOffset = (BigInt(message.offset) + 1n).toString();
          await this.consumer.commitOffsets([
            {
              topic: batch.topic,
              partition: batch.partition,
              offset: nextOffset,
            },
          ]);
          await heartbeat();
        }
      },
    });
  }

  public async disconnect(): Promise<void> {
    this.connected = false;
    this.started = false;
    await this.consumer.disconnect();
  }

  public isConnected(): boolean {
    return this.connected;
  }
}

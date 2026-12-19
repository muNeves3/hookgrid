export { Kafka, logLevel as kafkaLogLevel } from "kafkajs";

export {
  buildKafkaRecord,
  PermanentMessageBuildError,
  type OutboxMessageInput,
  type BuiltKafkaRecord,
} from "./message-builder.js";

export {
  KafkaOutboxPublisher,
  type PublishFailure,
  type PublishBatchResult,
  type MessagePublisher,
  type KafkaOutboxPublisherOptions,
} from "./kafka-publisher.js";

export {
  KafkaWebhookConsumer,
  type ConsumedWebhookMessage,
  type WebhookMessageHandler,
  type MessageConsumer,
  type KafkaWebhookConsumerOptions,
} from "./kafka-consumer.js";

export {
  encryptSecret,
  decryptSecret,
  SecretDecryptionError,
} from "./secret-box.js";

export {
  signWebhookPayload,
  verifyWebhookSignature,
  type SignWebhookPayloadInput,
  type SignedWebhookPayload,
  type VerifyWebhookSignatureInput,
} from "./hmac.js";

export {
  classifyIp,
  isPublicIp,
  assertPublicIp,
  type IpClassification,
} from "./ip-classifier.js";

export {
  resolveAndValidateDestination,
  defaultDnsResolver,
  SsrfBlockedError,
  type DnsRecord,
  type DnsResolver,
  type SsrfPolicy,
  type ResolvedDestination,
} from "./ssrf-guard.js";

export {
  createSafeWebhookSender,
  DEFAULT_MAX_RESPONSE_BYTES,
  DEFAULT_RESPONSE_EXCERPT_BYTES,
  type WebhookSendRequest,
  type WebhookSendResult,
  type WebhookSender,
  type CreateSafeWebhookSenderOptions,
} from "./safe-webhook-sender.js";

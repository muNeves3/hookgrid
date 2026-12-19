export type BackoffJitter = "none" | "full";

export interface BackoffPolicy {
  baseDelayMs: number;
  maxDelayMs: number;
  jitter?: BackoffJitter;
}

export function computeBackoffMs(
  attemptNumber: number,
  policy: BackoffPolicy,
  randomSample = 0.5,
): number {
  if (!Number.isInteger(attemptNumber) || attemptNumber < 1) {
    throw new RangeError("attemptNumber must be an integer >= 1");
  }

  if (!Number.isFinite(policy.baseDelayMs) || policy.baseDelayMs <= 0) {
    throw new RangeError("policy.baseDelayMs must be a finite number > 0");
  }

  if (
    !Number.isFinite(policy.maxDelayMs) ||
    policy.maxDelayMs < policy.baseDelayMs
  ) {
    throw new RangeError(
      "policy.maxDelayMs must be a finite number >= policy.baseDelayMs",
    );
  }

  if (
    !Number.isFinite(randomSample) ||
    randomSample < 0 ||
    randomSample > 1
  ) {
    throw new RangeError("randomSample must be a finite number within [0, 1]");
  }

  const jitter: BackoffJitter = policy.jitter ?? "full";
  if (jitter !== "full" && jitter !== "none") {
    throw new RangeError("policy.jitter must be 'full' or 'none'");
  }

  const exponent = Math.min(attemptNumber - 1, 30);
  const cap = Math.min(policy.maxDelayMs, policy.baseDelayMs * 2 ** exponent);

  if (jitter === "full") {
    return Math.floor(randomSample * cap);
  }

  return Math.floor(cap);
}

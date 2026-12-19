import { lookup } from "node:dns/promises";
import { isIP } from "node:net";
import { classifyIp } from "./ip-classifier.js";

const MAX_URL_LENGTH = 2048;

export interface DnsRecord {
  address: string;
  family: 4 | 6;
}

export type DnsResolver = (hostname: string) => Promise<DnsRecord[]>;

export interface SsrfPolicy {
  allowHttp: boolean;
  unsafeAllowPrivateIps: boolean;
  allowedPorts?: readonly number[];
}

export interface ResolvedDestination {
  url: URL;
  pinned: DnsRecord;
}

export class SsrfBlockedError extends Error {
  public readonly code = "SSRF_BLOCKED" as const;
  public readonly reason: string;

  constructor(reason: string, message?: string) {
    super(message ?? `Outbound destination blocked by SSRF guard: ${reason}`);
    this.name = "SsrfBlockedError";
    this.reason = reason;
  }
}

export async function defaultDnsResolver(
  hostname: string,
): Promise<DnsRecord[]> {
  const addresses = await lookup(hostname, { all: true, verbatim: true });
  const records: DnsRecord[] = [];
  for (const entry of addresses) {
    if (entry.family === 4 || entry.family === 6) {
      records.push({
        address: entry.address,
        family: entry.family,
      });
    }
  }
  return records;
}

function stripIpv6Brackets(hostname: string): string {
  if (hostname.startsWith("[") && hostname.endsWith("]")) {
    return hostname.slice(1, -1);
  }
  return hostname;
}

export async function resolveAndValidateDestination(
  rawUrl: string,
  policy: SsrfPolicy,
  dnsResolver: DnsResolver = defaultDnsResolver,
): Promise<ResolvedDestination> {
  if (rawUrl.length === 0 || rawUrl.length > MAX_URL_LENGTH) {
    throw new SsrfBlockedError("URL_LENGTH_INVALID");
  }

  let url: URL;
  try {
    url = new URL(rawUrl);
  } catch {
    throw new SsrfBlockedError("INVALID_URL");
  }

  if (url.username !== "" || url.password !== "") {
    throw new SsrfBlockedError("EMBEDDED_CREDENTIALS");
  }

  if (policy.allowHttp) {
    if (url.protocol !== "http:" && url.protocol !== "https:") {
      throw new SsrfBlockedError("DISALLOWED_SCHEME");
    }
  } else if (url.protocol !== "https:") {
    throw new SsrfBlockedError("DISALLOWED_SCHEME");
  }

  const effectivePort =
    url.port !== "" ? Number(url.port) : url.protocol === "https:" ? 443 : 80;
  if (!Number.isInteger(effectivePort) || effectivePort < 1 || effectivePort > 65535) {
    throw new SsrfBlockedError("DISALLOWED_PORT");
  }

  const allowedPorts =
    policy.allowedPorts ?? (policy.allowHttp ? [80, 443] : [443]);
  if (!allowedPorts.includes(effectivePort)) {
    throw new SsrfBlockedError("DISALLOWED_PORT");
  }

  const hostname = stripIpv6Brackets(url.hostname);
  if (hostname.length === 0) {
    throw new SsrfBlockedError("EMPTY_HOSTNAME");
  }

  const literalFamily = isIP(hostname);
  if (literalFamily === 4 || literalFamily === 6) {
    if (!policy.unsafeAllowPrivateIps) {
      const classification = classifyIp(hostname);
      if (classification.blocked) {
        throw new SsrfBlockedError(classification.reason ?? "BLOCKED_IP");
      }
    }
    return {
      url,
      pinned: {
        address: hostname,
        family: literalFamily,
      },
    };
  }

  const records = await dnsResolver(hostname);
  if (records.length === 0) {
    throw new SsrfBlockedError("DNS_NO_RECORDS");
  }

  for (const record of records) {
    const detected = isIP(record.address);
    if (detected !== 4 && detected !== 6) {
      throw new SsrfBlockedError("INVALID_IP");
    }
    if (!policy.unsafeAllowPrivateIps) {
      const classification = classifyIp(record.address);
      if (classification.blocked) {
        throw new SsrfBlockedError(classification.reason ?? "BLOCKED_IP");
      }
    }
  }

  const pinned = records[0];
  if (pinned === undefined) {
    throw new SsrfBlockedError("DNS_NO_RECORDS");
  }

  return {
    url,
    pinned,
  };
}

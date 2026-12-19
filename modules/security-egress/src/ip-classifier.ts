import { isIP } from "node:net";

export interface IpClassification {
  version: 4 | 6;
  blocked: boolean;
  reason?: string;
}

interface Ipv4Rule {
  network: number;
  mask: number;
  reason: string;
}

interface Ipv6Rule {
  network: bigint;
  mask: bigint;
  reason: string;
}

function parseIpv4ToUint32(address: string): number | null {
  const octets = address.split(".");
  if (octets.length !== 4) {
    return null;
  }

  let result = 0;
  for (const part of octets) {
    if (!/^\d{1,3}$/.test(part)) {
      return null;
    }
    if (part.length > 1 && part.startsWith("0")) {
      return null;
    }
    const value = Number(part);
    if (!Number.isInteger(value) || value < 0 || value > 255) {
      return null;
    }
    result = ((result << 8) | value) >>> 0;
  }

  return result;
}

function ipv4Mask(prefixLen: number): number {
  if (prefixLen === 0) {
    return 0;
  }
  return (~((1 << (32 - prefixLen)) - 1)) >>> 0;
}

function makeIpv4Rule(cidr: string, reason: string): Ipv4Rule {
  const [ipStr, prefixStr] = cidr.split("/");
  if (ipStr === undefined || prefixStr === undefined) {
    throw new Error(`Invalid IPv4 CIDR rule: ${cidr}`);
  }
  const ip = parseIpv4ToUint32(ipStr);
  const prefix = Number(prefixStr);
  if (ip === null || !Number.isInteger(prefix) || prefix < 0 || prefix > 32) {
    throw new Error(`Invalid IPv4 CIDR rule: ${cidr}`);
  }
  const mask = ipv4Mask(prefix);
  return {
    network: (ip & mask) >>> 0,
    mask,
    reason,
  };
}

function parseIpv6ToBigInt(address: string): bigint | null {
  if (address.includes("%")) {
    return null;
  }

  const doubleColonParts = address.split("::");
  if (doubleColonParts.length > 2) {
    return null;
  }

  const parseSegmentList = (raw: string): number[] | null => {
    if (raw.length === 0) {
      return [];
    }
    const tokens = raw.split(":");
    const groups: number[] = [];

    for (let i = 0; i < tokens.length; i += 1) {
      const token = tokens[i];
      if (token === undefined || token.length === 0) {
        return null;
      }

      if (token.includes(".")) {
        // Dotted IPv4 suffix is only valid as the very last token
        if (i !== tokens.length - 1) {
          return null;
        }
        const ipv4 = parseIpv4ToUint32(token);
        if (ipv4 === null) {
          return null;
        }
        groups.push((ipv4 >>> 16) & 0xffff, ipv4 & 0xffff);
      } else {
        if (!/^[0-9a-fA-F]{1,4}$/.test(token)) {
          return null;
        }
        groups.push(Number.parseInt(token, 16));
      }
    }

    return groups;
  };

  let fullGroups: number[];
  if (doubleColonParts.length === 2) {
    const leftRaw = doubleColonParts[0] ?? "";
    const rightRaw = doubleColonParts[1] ?? "";
    const left = parseSegmentList(leftRaw);
    const right = parseSegmentList(rightRaw);
    if (left === null || right === null) {
      return null;
    }
    const missing = 8 - (left.length + right.length);
    if (missing < 1) {
      return null;
    }
    fullGroups = [...left, ...new Array<number>(missing).fill(0), ...right];
  } else {
    const parsed = parseSegmentList(address);
    if (parsed === null || parsed.length !== 8) {
      return null;
    }
    fullGroups = parsed;
  }

  if (fullGroups.length !== 8) {
    return null;
  }

  let value = 0n;
  for (const group of fullGroups) {
    value = (value << 16n) | BigInt(group);
  }
  return value;
}

const FULL_IPV6_MASK = (1n << 128n) - 1n;

function ipv6Mask(prefixLen: number): bigint {
  if (prefixLen === 0) {
    return 0n;
  }
  return (FULL_IPV6_MASK << BigInt(128 - prefixLen)) & FULL_IPV6_MASK;
}

function makeIpv6Rule(cidr: string, reason: string): Ipv6Rule {
  const [ipStr, prefixStr] = cidr.split("/");
  if (ipStr === undefined || prefixStr === undefined) {
    throw new Error(`Invalid IPv6 CIDR rule: ${cidr}`);
  }
  const ip = parseIpv6ToBigInt(ipStr);
  const prefix = Number(prefixStr);
  if (ip === null || !Number.isInteger(prefix) || prefix < 0 || prefix > 128) {
    throw new Error(`Invalid IPv6 CIDR rule: ${cidr}`);
  }
  const mask = ipv6Mask(prefix);
  return {
    network: ip & mask,
    mask,
    reason,
  };
}

const BLOCKED_IPV4_RULES: readonly Ipv4Rule[] = [
  makeIpv4Rule("0.0.0.0/8", "IPV4_UNSPECIFIED"),
  makeIpv4Rule("10.0.0.0/8", "IPV4_PRIVATE_RFC1918"),
  makeIpv4Rule("100.64.0.0/10", "IPV4_CGNAT"),
  makeIpv4Rule("127.0.0.0/8", "IPV4_LOOPBACK"),
  makeIpv4Rule("169.254.0.0/16", "IPV4_LINK_LOCAL_METADATA"),
  makeIpv4Rule("172.16.0.0/12", "IPV4_PRIVATE_RFC1918"),
  makeIpv4Rule("192.0.0.0/24", "IPV4_IETF_PROTOCOL"),
  makeIpv4Rule("192.0.2.0/24", "IPV4_TEST_NET_1"),
  makeIpv4Rule("192.88.99.0/24", "IPV4_6TO4_RELAY"),
  makeIpv4Rule("192.168.0.0/16", "IPV4_PRIVATE_RFC1918"),
  makeIpv4Rule("198.18.0.0/15", "IPV4_BENCHMARKING"),
  makeIpv4Rule("198.51.100.0/24", "IPV4_TEST_NET_2"),
  makeIpv4Rule("203.0.113.0/24", "IPV4_TEST_NET_3"),
  makeIpv4Rule("224.0.0.0/4", "IPV4_MULTICAST"),
  makeIpv4Rule("255.255.255.255/32", "IPV4_BROADCAST"),
  makeIpv4Rule("240.0.0.0/4", "IPV4_RESERVED"),
];

const BLOCKED_IPV6_RULES: readonly Ipv6Rule[] = [
  makeIpv6Rule("::/128", "IPV6_UNSPECIFIED"),
  makeIpv6Rule("::1/128", "IPV6_LOOPBACK"),
  makeIpv6Rule("::ffff:0:0/96", "IPV6_IPV4_MAPPED"),
  makeIpv6Rule("::/96", "IPV6_IPV4_COMPATIBLE"),
  makeIpv6Rule("64:ff9b::/96", "IPV6_NAT64"),
  makeIpv6Rule("64:ff9b:1::/48", "IPV6_NAT64_LOCAL"),
  makeIpv6Rule("100::/64", "IPV6_DISCARD"),
  makeIpv6Rule("2001::/32", "IPV6_TEREDO"),
  makeIpv6Rule("2001:db8::/32", "IPV6_DOCUMENTATION"),
  makeIpv6Rule("2002::/16", "IPV6_6TO4"),
  makeIpv6Rule("fc00::/7", "IPV6_ULA"),
  makeIpv6Rule("fe80::/10", "IPV6_LINK_LOCAL"),
  makeIpv6Rule("ff00::/8", "IPV6_MULTICAST"),
];

export function classifyIp(address: string): IpClassification {
  const version = isIP(address);
  if (version === 4) {
    const value = parseIpv4ToUint32(address);
    if (value === null) {
      return { version: 4, blocked: true, reason: "INVALID_IP" };
    }
    for (const rule of BLOCKED_IPV4_RULES) {
      if (((value & rule.mask) >>> 0) === rule.network) {
        return { version: 4, blocked: true, reason: rule.reason };
      }
    }
    return { version: 4, blocked: false };
  }

  if (version === 6) {
    const value = parseIpv6ToBigInt(address);
    if (value === null) {
      return { version: 6, blocked: true, reason: "INVALID_IP" };
    }
    for (const rule of BLOCKED_IPV6_RULES) {
      if ((value & rule.mask) === rule.network) {
        return { version: 6, blocked: true, reason: rule.reason };
      }
    }
    return { version: 6, blocked: false };
  }

  return {
    version: address.includes(":") ? 6 : 4,
    blocked: true,
    reason: "INVALID_IP",
  };
}

export function isPublicIp(address: string): boolean {
  return !classifyIp(address).blocked;
}

export function assertPublicIp(address: string): void {
  const classification = classifyIp(address);
  if (classification.blocked) {
    throw new Error(
      `Destination IP is not public (${classification.reason ?? "BLOCKED_IP"})`,
    );
  }
}

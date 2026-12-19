import { describe, expect, it } from "vitest";
import * as fc from "fast-check";
import { assertPublicIp, classifyIp, isPublicIp } from "../src/index.js";

describe("ip-classifier", () => {
  const blockedIpv4Samples = [
    "0.0.0.0",
    "0.255.255.255",
    "10.0.0.1",
    "10.255.255.254",
    "100.64.0.1",
    "100.127.255.254",
    "127.0.0.1",
    "127.255.255.254",
    "169.254.169.254",
    "169.254.0.1",
    "172.16.0.1",
    "172.31.255.254",
    "192.0.0.1",
    "192.0.2.1",
    "192.88.99.1",
    "192.168.0.1",
    "192.168.255.254",
    "198.18.0.1",
    "198.19.255.254",
    "198.51.100.1",
    "203.0.113.1",
    "224.0.0.1",
    "239.255.255.255",
    "240.0.0.1",
    "255.255.255.255",
  ];

  const blockedIpv6Samples = [
    "::",
    "::1",
    "::ffff:127.0.0.1",
    "::ffff:169.254.169.254",
    "::ffff:93.184.216.34",
    "::ffff:7f00:1",
    "::127.0.0.1",
    "::169.254.169.254",
    "64:ff9b::169.254.169.254",
    "64:ff9b::127.0.0.1",
    "64:ff9b:1::1",
    "100::1",
    "2001::1",
    "2001:db8::1",
    "2002:7f00:0001::1",
    "fc00::1",
    "fd12:3456:789a::1",
    "fe80::1",
    "febf::1",
    "ff02::1",
  ];

  const publicSamples = [
    "1.1.1.1",
    "8.8.8.8",
    "93.184.216.34",
    "100.63.255.255",
    "100.128.0.1",
    "172.15.255.255",
    "172.32.0.1",
    "198.17.255.255",
    "198.20.0.1",
    "2606:2800:220:1:248:1893:25c8:1946",
    "2001:4860:4860::8888",
  ];

  it("blocks all reserved/private IPv4 and IPv6 addresses", () => {
    for (const ip of blockedIpv4Samples) {
      const res = classifyIp(ip);
      expect(res.version, ip).toBe(4);
      expect(res.blocked, ip).toBe(true);
      expect(res.reason, ip).toBeTruthy();
      expect(isPublicIp(ip), ip).toBe(false);
      expect(() => assertPublicIp(ip), ip).toThrow();
    }

    for (const ip of blockedIpv6Samples) {
      const res = classifyIp(ip);
      expect(res.version, ip).toBe(6);
      expect(res.blocked, ip).toBe(true);
      expect(res.reason, ip).toBeTruthy();
      expect(isPublicIp(ip), ip).toBe(false);
      expect(() => assertPublicIp(ip), ip).toThrow();
    }
  });

  it("allows real public IPv4 and IPv6 addresses", () => {
    for (const ip of publicSamples) {
      const res = classifyIp(ip);
      expect(res.blocked, ip).toBe(false);
      expect(res.reason, ip).toBeUndefined();
      expect(isPublicIp(ip), ip).toBe(true);
      expect(() => assertPublicIp(ip), ip).not.toThrow();
    }
  });

  it("blocks invalid IP strings", () => {
    for (const invalid of ["", "not-an-ip", "256.0.0.1", "fe80::1%eth0", "::1::2"]) {
      const res = classifyIp(invalid);
      expect(res.blocked, invalid).toBe(true);
      expect(res.reason, invalid).toBe("INVALID_IP");
    }
  });

  it("property-tests 127.x.y.z, 10.x.y.z, 192.168.x.y, and 169.254.x.y as always blocked", () => {
    const octet = fc.integer({ min: 0, max: 255 });
    fc.assert(
      fc.property(octet, octet, octet, (a, b, c) => {
        expect(classifyIp(`127.${a}.${b}.${c}`).blocked).toBe(true);
        expect(classifyIp(`10.${a}.${b}.${c}`).blocked).toBe(true);
        expect(classifyIp(`192.168.${a}.${b}`).blocked).toBe(true);
        expect(classifyIp(`169.254.${a}.${b}`).blocked).toBe(true);
      }),
    );
  });
});

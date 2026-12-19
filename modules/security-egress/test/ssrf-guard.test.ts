import { describe, expect, it, vi } from "vitest";
import {
  resolveAndValidateDestination,
  SsrfBlockedError,
  type DnsRecord,
  type SsrfPolicy,
} from "../src/index.js";

describe("ssrf-guard resolveAndValidateDestination", () => {
  const strictPolicy: SsrfPolicy = {
    allowHttp: false,
    unsafeAllowPrivateIps: false,
  };

  it("blocks http:// when allowHttp is false, embedded credentials, and disallowed ports", async () => {
    const dnsResolver = vi.fn(async (): Promise<DnsRecord[]> => [
      { address: "93.184.216.34", family: 4 },
    ]);

    await expect(
      resolveAndValidateDestination(
        "http://hooks.example.com/events",
        strictPolicy,
        dnsResolver,
      ),
    ).rejects.toThrow(SsrfBlockedError);

    await expect(
      resolveAndValidateDestination(
        "https://user:pass@hooks.example.com/events",
        strictPolicy,
        dnsResolver,
      ),
    ).rejects.toThrow(SsrfBlockedError);

    await expect(
      resolveAndValidateDestination(
        "https://hooks.example.com:8443/events",
        strictPolicy,
        dnsResolver,
      ),
    ).rejects.toThrow(SsrfBlockedError);

    expect(dnsResolver).not.toHaveBeenCalled();
  });

  it("blocks obfuscated IPv4 literals (decimal, hex, octal) without calling DNS", async () => {
    const allowHttpStrictIp: SsrfPolicy = {
      allowHttp: true,
      unsafeAllowPrivateIps: false,
    };
    const dnsResolver = vi.fn(async (): Promise<DnsRecord[]> => []);

    for (const url of [
      "http://2130706433/hook",
      "http://0x7f000001/hook",
      "http://0177.0.0.1/hook",
      "http://[::ffff:127.0.0.1]/hook",
      "http://[::1]/hook",
    ]) {
      await expect(
        resolveAndValidateDestination(url, allowHttpStrictIp, dnsResolver),
        url,
      ).rejects.toThrow(SsrfBlockedError);
    }

    expect(dnsResolver).not.toHaveBeenCalled();
  });

  it("blocks mixed DNS responses containing both public and private IPs", async () => {
    const dnsResolver = vi.fn(async (): Promise<DnsRecord[]> => [
      { address: "93.184.216.34", family: 4 },
      { address: "169.254.169.254", family: 4 },
    ]);

    await expect(
      resolveAndValidateDestination(
        "https://mixed.example.com/hook",
        strictPolicy,
        dnsResolver,
      ),
    ).rejects.toThrow(SsrfBlockedError);

    expect(dnsResolver).toHaveBeenCalledTimes(1);
  });

  it("blocks empty DNS results", async () => {
    const dnsResolver = vi.fn(async (): Promise<DnsRecord[]> => []);

    await expect(
      resolveAndValidateDestination(
        "https://empty.example.com/hook",
        strictPolicy,
        dnsResolver,
      ),
    ).rejects.toThrow(SsrfBlockedError);
  });

  it("resolves DNS exactly once (protects against DNS rebinding TOCTOU)", async () => {
    let calls = 0;
    const rebindingResolver = vi.fn(async (): Promise<DnsRecord[]> => {
      calls += 1;
      if (calls === 1) {
        return [{ address: "93.184.216.34", family: 4 }];
      }
      return [{ address: "127.0.0.1", family: 4 }];
    });

    const resolved = await resolveAndValidateDestination(
      "https://rebind.example.com/hook",
      strictPolicy,
      rebindingResolver,
    );

    expect(rebindingResolver).toHaveBeenCalledTimes(1);
    expect(resolved.pinned).toEqual({ address: "93.184.216.34", family: 4 });
    expect(resolved.url.hostname).toBe("rebind.example.com");
  });
});

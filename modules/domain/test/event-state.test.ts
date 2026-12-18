import { describe, expect, it } from "vitest";
import * as fc from "fast-check";
import {
  canTransition,
  EVENT_STATUSES,
  type EventStatus,
} from "../src/index.js";

const statusArb = fc.constantFrom<EventStatus>(...EVENT_STATUSES);

describe("Event state machine", () => {
  it("treats SUCCEEDED as a terminal state", () => {
    fc.assert(
      fc.property(statusArb, (next) => {
        expect(canTransition("SUCCEEDED", next)).toBe(false);
      }),
    );
  });

  it("rejects illegal jumps from PENDING", () => {
    expect(canTransition("PENDING", "SUCCEEDED")).toBe(false);
    expect(canTransition("PENDING", "DLQ")).toBe(false);
    expect(canTransition("PENDING", "ENQUEUED")).toBe(true);
  });

  it("allows retry and explicit DLQ replay transitions", () => {
    expect(canTransition("RETRY_SCHEDULED", "ENQUEUED")).toBe(true);
    expect(canTransition("DLQ", "ENQUEUED")).toBe(true);
  });
});
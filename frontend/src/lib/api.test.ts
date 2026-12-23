import { describe, expect, it } from "vitest";
import { ApiError, errorMessage, toApiError } from "./api";

describe("toApiError", () => {
  it("reads the server's error envelope", () => {
    const e = toApiError(400, { error: { code: "validation_error", field: "name", message: "is required", request_id: "r1" } });
    expect(e).toBeInstanceOf(ApiError);
    expect(e.code).toBe("validation_error");
    expect(e.field).toBe("name");
    expect(e.message).toBe("name: is required");
    expect(e.requestId).toBe("r1");
  });

  it("keeps Retry-After for 429s and explains backpressure plainly", () => {
    const e = toApiError(429, { error: { code: "backpressure", message: "too many pending jobs" } }, "5");
    expect(e.retryAfter).toBe(5);
    expect(errorMessage(e)).toMatch(/queue is full/i);
  });

  it("explains an unreachable server", () => {
    expect(toApiError(0, null).message).toMatch(/can't reach/i);
  });

  it("falls back for non-JSON errors", () => {
    expect(toApiError(502, null).message).toBe("The server answered HTTP 502.");
  });
});

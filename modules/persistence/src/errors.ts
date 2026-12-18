export function isPgErrorCode(err: unknown, code: string): boolean {
  if (typeof err !== "object" || err === null || !("code" in err)) {
    return false;
  }
  return typeof err.code === "string" && err.code === code;
}

export class InvalidCursorError extends Error {
  constructor(message = "Invalid pagination cursor") {
    super(message);
    this.name = "InvalidCursorError";
  }
}

export const DEFAULT_CANONICAL_JSON_MAX_DEPTH = 32;

export class CanonicalJsonError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "CanonicalJsonError";
  }
}

function compareCodeUnits(a: string, b: string): number {
  if (a < b) return -1;
  if (a > b) return 1;
  return 0;
}

function isPlainObject(value: object): value is Record<string, unknown> {
  const proto: unknown = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function serializeValue(
  value: unknown,
  depth: number,
  maxDepth: number,
): string {
  if (depth > maxDepth) {
    throw new CanonicalJsonError(
      `JSON nesting depth exceeds maximum allowed depth of ${maxDepth}`,
    );
  }

  if (value === null) {
    return "null";
  }

  switch (typeof value) {
    case "boolean":
    case "string":
      return JSON.stringify(value);
    case "number":
      if (!Number.isFinite(value)) {
        throw new CanonicalJsonError(
          `Cannot canonicalize non-finite number: ${String(value)}`,
        );
      }
      return JSON.stringify(value);
    case "undefined":
    case "function":
    case "symbol":
    case "bigint":
      throw new CanonicalJsonError(
        `Cannot canonicalize unsupported value of type "${typeof value}"`,
      );
    case "object": {
      if (Array.isArray(value)) {
        const items: string[] = [];
        for (let i = 0; i < value.length; i += 1) {
          items.push(serializeValue(value[i], depth + 1, maxDepth));
        }
        return `[${items.join(",")}]`;
      }

      if (!isPlainObject(value)) {
        throw new CanonicalJsonError(
          "Cannot canonicalize non-plain object value",
        );
      }

      const keys = Object.keys(value).sort(compareCodeUnits);
      const entries: string[] = [];
      for (const key of keys) {
        const propValue = value[key];
        if (propValue === undefined) {
          continue;
        }
        entries.push(
          `${JSON.stringify(key)}:${serializeValue(propValue, depth + 1, maxDepth)}`,
        );
      }
      return `{${entries.join(",")}}`;
    }
    default:
      throw new CanonicalJsonError(
        `Cannot canonicalize unsupported value of type "${typeof value}"`,
      );
  }
}

export function canonicalizeJson(
  value: unknown,
  maxDepth: number = DEFAULT_CANONICAL_JSON_MAX_DEPTH,
): string {
  if (!Number.isInteger(maxDepth) || maxDepth < 0) {
    throw new CanonicalJsonError(
      `maxDepth must be a non-negative integer, received ${String(maxDepth)}`,
    );
  }

  return serializeValue(value, 0, maxDepth);
}

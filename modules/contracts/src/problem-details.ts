import { z } from "zod";

export const PROBLEM_CONTENT_TYPE = "application/problem+json";
export const PROBLEM_BASE_URI = "https://hookgrid.dev/problems";

export const PROBLEM_CODES = [
  "VALIDATION_ERROR",
  "UNAUTHORIZED",
  "FORBIDDEN",
  "NOT_FOUND",
  "CONFLICT",
  "IDEMPOTENCY_CONFLICT",
  "PAYLOAD_TOO_LARGE",
  "UNSUPPORTED_MEDIA_TYPE",
  "DATABASE_UNAVAILABLE",
  "BROKER_UNAVAILABLE",
  "INTERNAL_ERROR",
] as const;

export type ProblemCode = (typeof PROBLEM_CODES)[number];

export const problemCodeSchema = z.enum(PROBLEM_CODES);

export const problemErrorItemSchema = z.object({
  field: z.string(),
  message: z.string(),
});

export type ProblemErrorItem = z.infer<typeof problemErrorItemSchema>;

export const problemDetailsSchema = z.object({
  type: z.string(),
  title: z.string(),
  status: z.number().int().min(400).max(599),
  detail: z.string(),
  instance: z.string(),
  code: problemCodeSchema,
  traceId: z.string().optional(),
  errors: z.array(problemErrorItemSchema).optional(),
});

export type ProblemDetails = z.infer<typeof problemDetailsSchema>;

export function problemTypeUri(code: ProblemCode): string {
  return `${PROBLEM_BASE_URI}/${code.toLowerCase().replaceAll("_", "-")}`;
}

export interface AppErrorOptions {
  status: number;
  code: ProblemCode;
  title: string;
  detail: string;
  errors?: readonly ProblemErrorItem[];
}

export class AppError extends Error {
  public readonly status: number;
  public readonly code: ProblemCode;
  public readonly title: string;
  public readonly detail: string;
  public readonly errors?: readonly ProblemErrorItem[];

  constructor(options: AppErrorOptions) {
    super(options.detail);
    this.name = "AppError";
    this.status = options.status;
    this.code = options.code;
    this.title = options.title;
    this.detail = options.detail;
    this.errors = options.errors;
  }

  public toProblemDetails(instance: string, traceId?: string): ProblemDetails {
    const problem: ProblemDetails = {
      type: problemTypeUri(this.code),
      title: this.title,
      status: this.status,
      detail: this.detail,
      instance,
      code: this.code,
    };
    if (traceId !== undefined) {
      problem.traceId = traceId;
    }
    if (this.errors !== undefined && this.errors.length > 0) {
      problem.errors = [...this.errors];
    }
    return problem;
  }
}

export class ValidationError extends AppError {
  constructor(
    detail = "Request validation failed",
    errors?: readonly ProblemErrorItem[],
  ) {
    super({
      status: 400,
      code: "VALIDATION_ERROR",
      title: "Validation Error",
      detail,
      errors,
    });
    this.name = "ValidationError";
  }
}

export class UnauthorizedError extends AppError {
  constructor(detail = "Authentication credentials are missing or invalid") {
    super({
      status: 401,
      code: "UNAUTHORIZED",
      title: "Unauthorized",
      detail,
    });
    this.name = "UnauthorizedError";
  }
}

export class ForbiddenError extends AppError {
  constructor(detail = "You do not have permission to perform this action") {
    super({
      status: 403,
      code: "FORBIDDEN",
      title: "Forbidden",
      detail,
    });
    this.name = "ForbiddenError";
  }
}

export class NotFoundError extends AppError {
  constructor(detail = "The requested resource was not found") {
    super({
      status: 404,
      code: "NOT_FOUND",
      title: "Not Found",
      detail,
    });
    this.name = "NotFoundError";
  }
}

export class ConflictError extends AppError {
  constructor(detail = "The request conflicts with the current resource state") {
    super({
      status: 409,
      code: "CONFLICT",
      title: "Conflict",
      detail,
    });
    this.name = "ConflictError";
  }
}

export class IdempotencyConflictError extends AppError {
  constructor(
    detail = "Idempotency-Key was already used with a different eventType or payload",
  ) {
    super({
      status: 409,
      code: "IDEMPOTENCY_CONFLICT",
      title: "Idempotency Conflict",
      detail,
    });
    this.name = "IdempotencyConflictError";
  }
}

export class PayloadTooLargeError extends AppError {
  constructor(detail = "Request payload exceeds the maximum allowed size") {
    super({
      status: 413,
      code: "PAYLOAD_TOO_LARGE",
      title: "Payload Too Large",
      detail,
    });
    this.name = "PayloadTooLargeError";
  }
}

export class UnsupportedMediaTypeError extends AppError {
  constructor(detail = "Unsupported Content-Type header") {
    super({
      status: 415,
      code: "UNSUPPORTED_MEDIA_TYPE",
      title: "Unsupported Media Type",
      detail,
    });
    this.name = "UnsupportedMediaTypeError";
  }
}

export class DatabaseUnavailableError extends AppError {
  constructor(detail = "Database is currently unavailable") {
    super({
      status: 503,
      code: "DATABASE_UNAVAILABLE",
      title: "Service Unavailable",
      detail,
    });
    this.name = "DatabaseUnavailableError";
  }
}

export class BrokerUnavailableError extends AppError {
  constructor(detail = "Message broker is currently unavailable") {
    super({
      status: 503,
      code: "BROKER_UNAVAILABLE",
      title: "Service Unavailable",
      detail,
    });
    this.name = "BrokerUnavailableError";
  }
}

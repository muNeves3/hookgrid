import type { FastifyInstance, FastifyReply, FastifyRequest } from "fastify";
import { ZodError } from "zod";
import { CanonicalJsonError } from "@hookgrid/domain";
import {
  AppError,
  NotFoundError,
  PayloadTooLargeError,
  PROBLEM_CONTENT_TYPE,
  problemTypeUri,
  UnsupportedMediaTypeError,
  ValidationError,
  type ProblemDetails,
  type ProblemErrorItem,
} from "@hookgrid/contracts";
import { InvalidCursorError } from "@hookgrid/persistence";

function extractFastifyStatusAndCode(err: unknown): {
  statusCode?: number;
  code?: string;
} {
  if (typeof err !== "object" || err === null) {
    return {};
  }
  const statusCode =
    "statusCode" in err && typeof err.statusCode === "number"
      ? err.statusCode
      : undefined;
  const code =
    "code" in err && typeof err.code === "string" ? err.code : undefined;
  return { statusCode, code };
}

function sendProblem(
  reply: FastifyReply,
  problem: ProblemDetails,
): FastifyReply {
  return reply
    .code(problem.status)
    .type(PROBLEM_CONTENT_TYPE)
    .send(problem);
}

function getRequestInstance(request: FastifyRequest): string {
  const rawUrl = request.url;
  const queryIdx = rawUrl.indexOf("?");
  return queryIdx === -1 ? rawUrl : rawUrl.slice(0, queryIdx);
}

export function registerProblemDetailsHandlers(app: FastifyInstance): void {
  app.setNotFoundHandler((request, reply) => {
    const err = new NotFoundError(
      `Route ${request.method} ${getRequestInstance(request)} was not found`,
    );
    const problem = err.toProblemDetails(
      getRequestInstance(request),
      request.traceId,
    );
    return sendProblem(reply, problem);
  });

  app.setErrorHandler((err: unknown, request, reply) => {
    const instance = getRequestInstance(request);
    const traceId = request.traceId;

    if (err instanceof AppError) {
      return sendProblem(reply, err.toProblemDetails(instance, traceId));
    }

    if (err instanceof ZodError) {
      const errors: ProblemErrorItem[] = err.issues.map((issue) => ({
        field: issue.path.length > 0 ? issue.path.join(".") : "body",
        message: issue.message,
      }));
      const validationErr = new ValidationError(
        "Request validation failed",
        errors,
      );
      return sendProblem(
        reply,
        validationErr.toProblemDetails(instance, traceId),
      );
    }

    if (err instanceof CanonicalJsonError || err instanceof InvalidCursorError) {
      const validationErr = new ValidationError(err.message);
      return sendProblem(
        reply,
        validationErr.toProblemDetails(instance, traceId),
      );
    }

    const { statusCode, code } = extractFastifyStatusAndCode(err);

    if (code === "FST_ERR_CTP_BODY_TOO_LARGE" || statusCode === 413) {
      const tooLargeErr = new PayloadTooLargeError();
      return sendProblem(
        reply,
        tooLargeErr.toProblemDetails(instance, traceId),
      );
    }

    if (code === "FST_ERR_CTP_INVALID_MEDIA_TYPE" || statusCode === 415) {
      const unsupportedErr = new UnsupportedMediaTypeError();
      return sendProblem(
        reply,
        unsupportedErr.toProblemDetails(instance, traceId),
      );
    }

    if (
      code === "FST_ERR_CTP_INVALID_JSON_BODY" ||
      code === "FST_ERR_CTP_EMPTY_JSON_BODY" ||
      statusCode === 400
    ) {
      const malformedErr = new ValidationError("Malformed JSON request body");
      return sendProblem(
        reply,
        malformedErr.toProblemDetails(instance, traceId),
      );
    }

    request.log.error(
      {
        err,
        trace_id: traceId,
        span_id: request.spanId,
        tenant_id: request.tenantId,
      },
      "Unhandled error in ingestion-api",
    );

    const problem: ProblemDetails = {
      type: problemTypeUri("INTERNAL_ERROR"),
      title: "Internal Server Error",
      status: 500,
      detail: "An unexpected internal error occurred",
      instance,
      code: "INTERNAL_ERROR",
      traceId,
    };

    return sendProblem(reply, problem);
  });
}

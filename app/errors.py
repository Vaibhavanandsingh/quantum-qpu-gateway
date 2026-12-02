from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel


class FieldError(BaseModel):
    field: str
    message: str


class ErrorEnvelope(BaseModel):
    error: str
    code: str
    details: list[FieldError] | None = None


class APIError(Exception):
    status_code = 500
    code = "INTERNAL_ERROR"

    def __init__(
        self,
        error: str,
        *,
        details: list[dict] | None = None,
        headers: dict[str, str] | None = None,
        extra: dict | None = None,
    ) -> None:
        super().__init__(error)
        self.error = error
        self.details = details
        self.headers = headers
        self.extra = extra


class UnauthenticatedException(APIError):
    status_code = 401
    code = "UNAUTHENTICATED"


class ForbiddenException(APIError):
    status_code = 403
    code = "FORBIDDEN"


class NotFoundError(APIError):
    status_code = 404
    code = "NOT_FOUND"


class QuotaExceededException(APIError):
    status_code = 429
    code = "QUOTA_EXCEEDED"


class IdempotencyConflict(APIError):
    status_code = 409
    code = "IDEMPOTENCY_CONFLICT"


class ServiceUnavailableError(APIError):
    status_code = 503
    code = "SERVICE_UNAVAILABLE"


def error_response(
    status_code: int,
    error: str,
    code: str,
    *,
    reason: str | None = None,
    headers: dict[str, str] | None = None,
    extra: dict | None = None,
    details: list[dict] | None = None,
) -> JSONResponse:
    body: dict = {"error": error, "code": code}
    if reason is not None:
        body["reason"] = reason
    if details is not None:
        body["details"] = details
    if extra:
        body.update(extra)
    return JSONResponse(status_code=status_code, content=body, headers=headers)


def _validation_details(exc: RequestValidationError) -> list[dict]:
    details = []
    for err in exc.errors():
        loc = [str(part) for part in err.get("loc", ()) if part != "body"]
        details.append({"field": ".".join(loc) or "body", "message": err.get("msg", "invalid")})
    return details


def _malformed_json(exc: RequestValidationError) -> bool:
    return any(err.get("type") == "json_invalid" for err in exc.errors())


def register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(APIError)
    async def handle_api_error(_request: Request, exc: APIError) -> JSONResponse:
        return error_response(
            exc.status_code,
            exc.error,
            exc.code,
            headers=exc.headers,
            extra=exc.extra,
            details=exc.details,
        )

    @app.exception_handler(RequestValidationError)
    async def handle_validation(_request: Request, exc: RequestValidationError) -> JSONResponse:
        if _malformed_json(exc):
            return error_response(400, "Malformed JSON", "INVALID_REQUEST")
        return error_response(
            422,
            "Request validation failed",
            "VALIDATION_ERROR",
            details=_validation_details(exc),
        )

    @app.exception_handler(Exception)
    async def handle_unexpected(_request: Request, _exc: Exception) -> JSONResponse:
        return error_response(500, "Internal server error", "INTERNAL_ERROR")

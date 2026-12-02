import re

from starlette.requests import Request
from starlette.types import ASGIApp, Receive, Scope, Send

from app.errors import error_response
from app.middleware.auth import is_public_route, protected_path

ACCESS_MATRIX: dict[tuple[str, str], frozenset[str]] = {
    ("POST", "/v1/jobs"): frozenset({"ADMIN", "RESEARCHER", "STANDARD"}),
    ("GET", "/v1/jobs/{job_id}"): frozenset({"ADMIN", "RESEARCHER", "STANDARD"}),
    ("POST", "/v1/admin/nodes"): frozenset({"ADMIN"}),
    ("DELETE", "/v1/admin/nodes/{id}"): frozenset({"ADMIN"}),
    ("GET", "/v1/admin/users"): frozenset({"ADMIN"}),
}

_PARAM = re.compile(r"^\{.+\}$")


def normalize_path(path: str) -> str:
    if len(path) > 1 and path.endswith("/"):
        return path[:-1]
    return path


def match_allowed_roles(method: str, path: str) -> frozenset[str] | None:
    path = normalize_path(path)
    exact = ACCESS_MATRIX.get((method, path))
    if exact is not None:
        return exact
    parts = path.strip("/").split("/")
    for (rule_method, template), roles in ACCESS_MATRIX.items():
        if rule_method != method:
            continue
        template_parts = template.strip("/").split("/")
        if len(template_parts) != len(parts):
            continue
        if all(
            (bool(_PARAM.match(template_part)) and bool(part)) or template_part == part
            for template_part, part in zip(template_parts, parts, strict=True)
        ):
            return roles
    return None


def required_role(allowed: frozenset[str]) -> str:
    if allowed == frozenset({"ADMIN"}):
        return "ADMIN"
    return ",".join(sorted(allowed))


class RBACMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        request = Request(scope, receive)
        if not protected_path(request.url.path) or is_public_route(scope.get("method", ""), request.url.path):
            await self.app(scope, receive, send)
            return
        user = getattr(request.state, "user", None)
        if user is None:
            response = error_response(401, "Missing Authorization header", "UNAUTHENTICATED")
            await response(scope, receive, send)
            return
        # Read the stored weight. Do not derive it from the role string.
        request.state.tier_weight = user.tier_weight
        allowed = match_allowed_roles(request.method, request.url.path)
        if allowed is not None and user.role not in allowed:
            response = error_response(
                403,
                "Insufficient role",
                "FORBIDDEN",
                headers={"X-User-Id": str(user.id)},
                extra={"required_role": required_role(allowed)},
            )
            await response(scope, receive, send)
            return
        await self.app(scope, receive, send)

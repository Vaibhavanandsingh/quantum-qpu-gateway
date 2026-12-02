from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Receive, Scope, Send


class UserIdMiddleware:
    """Attach X-User-Id on 4xx and 5xx responses after authentication succeeds."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def send_wrapper(message):
            if message["type"] == "http.response.start":
                status = message["status"]
                user = _authenticated_user(scope)
                if user is not None and 400 <= status <= 599:
                    headers = MutableHeaders(scope=message)
                    if "x-user-id" not in headers:
                        headers["x-user-id"] = str(user.id)
            await send(message)

        await self.app(scope, receive, send_wrapper)


def _authenticated_user(scope: Scope):
    state = scope.get("state")
    if state is None:
        return None
    if isinstance(state, dict):
        return state.get("user")
    return getattr(state, "user", None)

from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.db.pool import close_pool, init_pool
from app.errors import register_exception_handlers
from app.middleware.auth import AuthMiddleware
from app.middleware.idempotency import IdempotencyMiddleware
from app.middleware.quota import QuotaMiddleware
from app.middleware.rbac import RBACMiddleware
from app.middleware.user_id import UserIdMiddleware
from app.redis_client.client import close_redis, init_redis
from app.routes.bench_auth import router as bench_auth_router
from app.routes.jobs import router as jobs_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_pool()
    try:
        await init_redis()
        yield
    finally:
        await close_redis()
        await close_pool()


app = FastAPI(title="Quantum QPU Gateway", lifespan=lifespan)
register_exception_handlers(app)
app.include_router(jobs_router)
app.include_router(bench_auth_router)


@app.get("/health")
async def health():
    return {"status": "ok"}
# Last added runs first: stamp the user id header, then authenticate, then authorize.
app.add_middleware(QuotaMiddleware)
app.add_middleware(IdempotencyMiddleware)
app.add_middleware(RBACMiddleware)
app.add_middleware(AuthMiddleware)
app.add_middleware(UserIdMiddleware)

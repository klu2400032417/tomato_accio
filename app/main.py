import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy import text

from app.api import auth, dispatch, eval as eval_api, orders, payments, riders, support
from app.core.config import get_settings
from app.core.database import dispose_db, get_engine, init_db
from app.core.errors import register_exception_handlers
from app.core.logging import configure_logging
from app.core.rate_limit import RateLimitMiddleware
from app.core.redis_client import close_redis, get_redis
from app.workers.dispatch_worker import DispatchWorker

logger = logging.getLogger("tomato.main")


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    configure_logging(settings.log_level)
    logger.info("Starting Tomato Live API")
    await init_db()
    # Warm Redis connection
    await get_redis().ping()

    worker: DispatchWorker | None = None
    worker_task: asyncio.Task | None = None
    if settings.run_embedded_worker:
        worker = DispatchWorker()
        worker_task = asyncio.create_task(worker.run())
        logger.info("Started embedded dispatch worker")

    try:
        yield
    finally:
        if worker is not None:
            worker.stop()
        if worker_task is not None:
            worker_task.cancel()
            try:
                await worker_task
            except asyncio.CancelledError:
                pass
        await close_redis()
        await dispose_db()
        logger.info("Tomato Live API shutdown complete")


def create_app() -> FastAPI:
    app = FastAPI(
        title="Tomato Live",
        description="Real-time food order dispatch and live rider tracking backend",
        version="1.0.0",
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )

    register_exception_handlers(app)
    app.add_middleware(RateLimitMiddleware)

    app.include_router(auth.router)
    app.include_router(orders.router)
    app.include_router(riders.router)
    app.include_router(payments.router)
    app.include_router(support.router)
    app.include_router(dispatch.router)
    app.include_router(eval_api.router)

    @app.get("/health", tags=["health"])
    async def health() -> dict:
        engine = get_engine()
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        await get_redis().ping()
        return {"status": "ok", "service": "tomato-live"}

    return app


app = create_app()

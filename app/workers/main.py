import asyncio
import logging
import signal

from app.core.config import get_settings
from app.core.database import dispose_db, init_db
from app.core.logging import configure_logging
from app.core.redis_client import close_redis, get_redis
from app.workers.dispatch_worker import DispatchWorker

logger = logging.getLogger("tomato.worker.main")


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    logger.info("Initializing standalone dispatch worker")
    await init_db()
    await get_redis().ping()

    worker = DispatchWorker()
    loop = asyncio.get_running_loop()

    def _handle_signal() -> None:
        logger.info("Received shutdown signal")
        worker.stop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _handle_signal)
        except NotImplementedError:
            pass

    try:
        await worker.run()
    finally:
        await close_redis()
        await dispose_db()


if __name__ == "__main__":
    asyncio.run(main())

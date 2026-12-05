import asyncio
import logging
import time
import websockets
from dataclasses import dataclass
from order_book.initialise_order_book_stream import initialise_order_book_stream
from wb_sockets.verifying import run_verification
from wb_sockets import list_subscriptions
from utils import logger as logger_config
from utils import config_loader

logger_config.setup_logger()
logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Config:
    binance_uri: str
    binance_api: str
    order_book_initial_snapshot_depth: int
    order_book_verification_depth: int
    timeout_sec_order_book_snapshot_fetch: int
    timeout_sec_order_book_message_stream_sync: int
    timeout_sec_order_book_verification: int


def build_config(config_param) -> Config:
    return Config(
        binance_uri=config_param["binance"]["uri"],
        binance_api=config_param["binance"]["api"],
        order_book_initial_snapshot_depth=config_param["order_book"][
            "initial_snapshot_depth"
        ],
        order_book_verification_depth=config_param["order_book"]["verification_depth"],
        timeout_sec_order_book_snapshot_fetch=config_param["timeout_sec"][
            "order_book_snapshot_fetch"
        ],
        timeout_sec_order_book_message_stream_sync=config_param["timeout_sec"][
            "order_book_message_stream_sync"
        ],
        timeout_sec_order_book_verification=config_param["timeout_sec"][
            "order_book_verification"
        ],
    )


async def run_code(runtime:int, config: Config):
    # Initilise tasks as None for the case when the error is raised before they're defined
    # This is useful as it allows to cancel them neatly at the finally block of run_code()
    # irrespectively of the point where error occurs
    ws_ingestion_task = None
    ws_processing_task = None

    async with websockets.connect(config.binance_uri) as websocket:
        logger.info("Connected to server")
        try:
            try:
                await list_subscriptions(websocket)
            except asyncio.TimeoutError:
                logger.error("Can't subscribe to the requested channel")
                raise
            except Exception:
                logger.error("Error at the subscription stage")
                raise

            match_found = asyncio.Event()
            verification_snapshot_timestamp = [None]
            stop_fetching_verification_snapshots = asyncio.Event()
            stale_snapshot = asyncio.Event()

            try:
                order_book, ws_ingestion_task, ws_processing_task = (
                    await initialise_order_book_stream(
                        websocket,
                        match_found,
                        verification_snapshot_timestamp,
                        stop_fetching_verification_snapshots,
                        stale_snapshot,
                        config.timeout_sec_order_book_snapshot_fetch,
                        config.timeout_sec_order_book_message_stream_sync,
                        config.order_book_initial_snapshot_depth,
                        config.binance_api,
                    )
                )
            except Exception:
                logger.error("Error at the initialisation stage")
                raise

            tasks = [ws_ingestion_task, ws_processing_task]
            await asyncio.wait(tasks, timeout=runtime)

        finally:
            logger.debug("Finally block actually runs")
            if both_tasks_running(ws_ingestion_task, ws_processing_task):
                logger.debug("Both tasks are running")
                try:
                    verification_passed = await asyncio.wait_for(
                        run_verification(
                            match_found,
                            stop_fetching_verification_snapshots,
                            stale_snapshot,
                            verification_snapshot_timestamp,
                            order_book,
                            config.order_book_verification_depth,
                            config.binance_api,
                        ),
                        config.timeout_sec_order_book_verification,
                    )
                    if verification_passed:
                        logger.info("Verification is successful")
                    else:
                        logger.error("Verification has failed")
                except asyncio.TimeoutError:
                    logger.error("Verification has timed out without completion")
                except Exception:
                    logger.error("An error occurred at verification stage")

            if ws_ingestion_task:
                ws_ingestion_task.cancel()
                await asyncio.gather(ws_ingestion_task, return_exceptions=True)

            if ws_processing_task:
                ws_processing_task.cancel()
                await asyncio.gather(ws_processing_task, return_exceptions=True)

        logger.info("WebSocket connection closed")



async def run_for_duration(runtime, config: Config):
    start_time = time.monotonic()
    while time.monotonic() < start_time + runtime:
        try:
            run_code_task = asyncio.create_task(
                run_code(
                    runtime, config)
            )
            await asyncio.wait([run_code_task])
        except Exception as e:
            logger.warning(f"Restarting due to error: {e}")
            continue


def both_tasks_running(ws_ingestion_task, ws_processing_task):
    if ws_ingestion_task and ws_processing_task:
        logger.debug("Both tasks are defined")
        logger.debug(f"Ingestion task exists {ws_ingestion_task}")
        logger.debug(f"Ingesting is running: {not ws_ingestion_task.done()}")
        logger.debug(f"Processing task exists {ws_processing_task}")
        logger.debug(f"Processing is running: {not ws_processing_task.done()}")
        if not ws_processing_task.done() and not ws_ingestion_task.done():
            logger.debug("Helper returned T")
            return True
    logger.debug("Helper returned F")
    return False


def main():
    config_param = config_loader.load_config()
    config = build_config(config_param)
    asyncio.run(
        run_for_duration(
            runtime=8, config = config
    
        )
    )


if __name__ == "__main__":
    main()

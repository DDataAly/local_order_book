import asyncio
import logging
from collections import deque
from wb_sockets import ws_ingestion, fetch_order_book_snapshot, find_matching_message, ws_processing
from order_book.order_book_production import create_order_book

logger = logging.getLogger(__name__)

async def initialise_order_book_stream(websocket, 
                                       match_found: asyncio.Event, 
                                       verification_snapshot_timestamp: list, 
                                       stop_fetching_verification_snapshots: asyncio.Event,
                                       stale_snapshot: asyncio.Event,
                                       timeout_sec_order_book_snapshot_fetch: int,
                                       timeout_sec_order_book_message_stream_sync: int,
                                       order_book_initial_snapshot_depth: int,
                                       binance_api: str):
    buffer = deque([])
    ws_ingestion_task = asyncio.create_task(ws_ingestion(websocket, buffer))

    try:
        snapshot = await asyncio.wait_for(fetch_order_book_snapshot(buffer, order_book_initial_snapshot_depth, binance_api), timeout=timeout_sec_order_book_snapshot_fetch)
        logger.info('Suitable order book fetched, saving it now....')
    except asyncio.TimeoutError:
        logger.error('No suitable order book fetched, can\'t proceed')
        raise  

    try:
        await asyncio.wait_for(find_matching_message(snapshot["lastUpdateId"], buffer), timeout = timeout_sec_order_book_message_stream_sync)  
        logger.info(' Matching message is found. Starting processing') 
    except asyncio.TimeoutError:
        logger.error('No suitable Websocket stream message fetched, can\'t proceed')
        raise

    order_book = await create_order_book(snapshot)

    ws_processing_task = asyncio.create_task(ws_processing(
        order_book, 
        buffer, 
        match_found, 
        verification_snapshot_timestamp,
        stop_fetching_verification_snapshots,
        stale_snapshot))
   
    return order_book, ws_ingestion_task, ws_processing_task

# sandbox
# import asyncio 

# async def sleeper():
#     await asyncio.sleep (100)

# async def sleeper2():
#     await asyncio.sleep (1)


# async def main():
#     print(type(asyncio.sleep(1)))
#     sleeper_task = asyncio.create_task(sleeper())
#     sleeper_task2 = asyncio.create_task (sleeper2())
#     try:
#         return_value = await asyncio.wait([sleeper_task, sleeper_task2],timeout =2)
#         print(return_value)
#     except TimeoutError:
#         print('OOOups!')
#     finally:
#         print(sleeper_task.done())
#         print(sleeper_task2.done())

# asyncio.run(main())


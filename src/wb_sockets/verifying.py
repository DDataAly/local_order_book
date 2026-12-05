import asyncio
from wb_sockets import get_order_book, validate_snapshot
from order_book.order_book_class import OrderBook
import logging

logger= logging.getLogger(__name__)

async def run_comparison (verification_snapshot: dict,
                    order_book: OrderBook,
                    order_book_depth: int) -> bool:
    verification_order_book=OrderBook()
    verification_order_book.ob_bids, verification_order_book.ob_asks = await verification_order_book.extract_order_book_bids_asks(verification_snapshot)

    await order_book.prepare_local_copy_for_validation(order_book_depth)
    print(f'This is the snapshot:{verification_order_book.ob_bids}')
    print(f'This is our book: {order_book.ob_bids}')
    if order_book.ob_bids == verification_order_book.ob_bids: 
        print('bids match')
        print(f'This is the snapshot:{verification_order_book.ob_asks}')
        print(f'This is our book: {order_book.ob_asks}')
        if order_book.ob_asks == verification_order_book.ob_asks:
            logger.debug('Local order book was compared with the fresh copy - and they match!')
            return True 
    logger.debug('Local order book was compared with the fresh copy - but they do not match!')
    return False

async def run_verification(match_found: asyncio.Event,
                           stop_fetching_verification_snapshots: asyncio.Event,
                           stale_snapshot: asyncio.Event,
                           verification_snapshot_timestamp: list,
                           order_book: OrderBook,
                           order_book_verification_depth: int,
                           binance_api: str):
    logger.info('Verification stage started')
    while not stop_fetching_verification_snapshots.is_set():
        print('OUTER LOOP IS RUNNING')

        verification_snapshot = await get_order_book(order_book_verification_depth,binance_api)
        if not validate_snapshot(verification_snapshot):
            continue
        verification_snapshot_timestamp[0]=verification_snapshot["lastUpdateId"] 
        logger.debug(f'New verification snapshot timestamp is {verification_snapshot_timestamp[0]}')
        await asyncio.sleep(0.1)

        while stop_fetching_verification_snapshots.is_set() and not match_found.is_set():
            print('INNER LOOP IS RUNNING')
            match_task = asyncio.create_task(match_found.wait())
            stale_snapshot_task = asyncio.create_task(stale_snapshot.wait())
            await asyncio.wait([match_task, stale_snapshot_task], return_when = asyncio.FIRST_COMPLETED)

            stale_snapshot.clear()

            if not match_task.done():
                    match_task.cancel()
                    await asyncio.gather(match_task, return_exceptions=True)
        
            if not stale_snapshot_task.done():
                    stale_snapshot_task.cancel()
                    await asyncio.gather(stale_snapshot_task, return_exceptions=True)

        if match_found.is_set(): 
            logger.debug(f'Verification and local copies aligned, will run value comparison now...')
            records_match = await run_comparison(verification_snapshot,order_book, order_book_verification_depth)
            return records_match




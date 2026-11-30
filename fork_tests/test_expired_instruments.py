"""Mixed instrument status arrays through the installed native websocket."""
import asyncio

from aiohttp import web, WSMsgType
from nautilus_trader.core import nautilus_pyo3 as native
import pytest

from fork_tests.support import instrument, venue


@pytest.mark.parametrize('expired_first', [False, True])
def test_expired_status_preserves_neighbor_and_following_frame(expired_first):
    async def scenario():
        received = []
        finished = asyncio.Event()

        def receive(message):
            if isinstance(message, native.CryptoPerpetual):
                received.append(str(message.id))
                if str(message.id) == 'TEST2-USDT-SWAP.OKX':
                    finished.set()

        async def websocket(request):
            ws = web.WebSocketResponse()
            await ws.prepare(request)
            async for message in ws:
                if message.type != WSMsgType.TEXT:
                    continue
                if message.data == 'ping':
                    await ws.send_str('pong')
                    continue
                frame = message.json()
                assert frame['op'] == 'subscribe'
                arg = dict(channel='instruments', instType='SWAP')
                await ws.send_json(dict(event='subscribe', arg=arg))
                rows = [instrument('live', 0), instrument('expired', 1)]
                if expired_first:
                    rows.reverse()
                await ws.send_json(dict(arg=arg, data=rows))
                await ws.send_json(dict(arg=arg, data=[instrument('live', 2)]))
            return ws

        app = web.Application()
        app.router.add_get('/ws', websocket)
        async with venue(app) as address:
            client = native.OKXWebSocketClient(url=f'ws://{address}/ws')
            await asyncio.wait_for(client.connect(asyncio.get_running_loop(), [], receive), 5)
            try:
                await client.subscribe_instruments(native.OKXInstrumentType.SWAP)
                await asyncio.wait_for(finished.wait(), 5)
                expected = ['TEST0-USDT-SWAP.OKX', 'TEST1-USDT-SWAP.OKX']
                if expired_first:
                    expected.reverse()
                assert received == expected + ['TEST2-USDT-SWAP.OKX']
            finally:
                await asyncio.wait_for(client.close(), 5)
    asyncio.run(scenario())

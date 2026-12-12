"""Deterministic tests with a simulated projector (no hardware power commands)."""
import asyncio
import unittest
from event_session import EventSession, HELLO, Rejected

class Simulator:
    def __init__(self):
        self.state = '04'
        self.commands = []
        self.clients = set()
        self.connections = 0
        self.drop_on_power = False
        self.omit_event = False
        self.silent = set()
        self.reject = set()
        self.tasks = set()
        self.transitioning = False
        self.poll_during_transition = False

    async def start(self):
        self.server = await asyncio.start_server(self.handle, '127.0.0.1', 0)
        return self.server.sockets[0].getsockname()[1]

    async def close(self):
        self.server.close()
        await self.server.wait_closed()
        for w in list(self.clients):
            w.close()
        await asyncio.gather(*(w.wait_closed() for w in list(self.clients)),return_exceptions=True)
        for t in list(self.tasks):
            t.cancel()
        await asyncio.gather(*list(self.tasks),return_exceptions=True)

    async def event(self, code):
        for w in list(self.clients):
            if not w.is_closing():
                w.write(f'IMEVENT=0001 {code:02X} 00000000 00000000 T1 F1\r:'.encode())
                await w.drain()

    async def change(self, target):
        self.transitioning = True
        self.state = '02' if target == '01' else '03'
        if not self.omit_event:
            await self.event(2 if target == '01' else 4)
        await asyncio.sleep(.035)
        self.state = target
        self.transitioning = False
        if not self.omit_event:
            await self.event(3 if target == '01' else 1)

    async def handle(self, reader, writer):
        self.clients.add(writer)
        self.connections += 1
        try:
            self.assert_hello = await reader.readexactly(16)
            if self.assert_hello != HELLO:
                return
            # Fragment the handshake deliberately.
            response = HELLO[:14] + b'\x20\x00'
            writer.write(response[:7]); await writer.drain()
            await asyncio.sleep(.002)
            writer.write(response[7:]); await writer.drain()
            while True:
                command = (await reader.readuntil(b'\r')).decode().rstrip('\r')
                self.commands.append(command)
                if self.transitioning:
                    self.poll_during_transition = True
                if command in self.silent:
                    continue
                if command in self.reject:
                    writer.write(b'ERR\r:'); await writer.drain(); continue
                if command == 'PWR?':
                    writer.write(f'PWR={self.state}\r:'.encode())
                elif command in ('PWR ON','PWR OFF'):
                    writer.write(b':'); await writer.drain()
                    if self.drop_on_power:
                        writer.close()
                    t = asyncio.create_task(self.change('01' if command.endswith('ON') else '04'))
                    self.tasks.add(t); t.add_done_callback(self.tasks.discard)
                    if self.drop_on_power:
                        return
                elif command == 'ZOOM?':
                    writer.write(b'ZOOM=0742\r:')
                elif command == 'SNO?':
                    # An event interleaved before the response must not steal it.
                    await self.event(3 if self.state == '01' else 1)
                    writer.write(b'SNO=TEST123\r:')
                else:
                    writer.write(b':')
                await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            self.clients.discard(writer)
            writer.close()
            try: await writer.wait_closed()
            except Exception: pass

class Tests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sim = Simulator()
        port = await self.sim.start()
        self.states=[]; self.events=[]
        self.session=EventSession('127.0.0.1',port,on_power=self.states.append,
            on_event=self.events.append,timeout=.1,transition_timeout=.20,
            settle=.015,heartbeat=5,retry=.015)
        self.session.start()
        await self.wait(lambda:self.session.state=='off')

    async def asyncTearDown(self):
        await self.session.aclose()
        await self.sim.close()

    async def wait(self, predicate, timeout=1):
        async with asyncio.timeout(timeout):
            while not predicate(): await asyncio.sleep(.003)

    async def test_power_cycles_no_poll(self):
        for i in range(2):
            await self.session.request('PWR ON')
            await self.wait(lambda:self.session.state=='on')
            await self.session.request('POPLP 02')
            await self.session.request('PWR OFF')
            await self.wait(lambda:self.session.state=='off')
        self.assertEqual(self.sim.commands.count('PWR?'),1)
        self.assertFalse(self.sim.poll_during_transition)
        self.assertEqual(self.sim.connections,1)

    async def test_external_power_and_serialized_requests(self):
        t=asyncio.create_task(self.sim.change('01'))
        await self.wait(lambda:self.session.state=='warmup')
        await asyncio.gather(self.session.request('POPLP 02'),self.session.request('SNO?'))
        await t
        self.assertEqual(self.session.state,'on')
        self.assertFalse(self.sim.poll_during_transition)
        self.assertEqual(self.sim.commands[-2:],['POPLP 02','SNO?'])
        await self.sim.change('04')
        await self.wait(lambda:self.session.state=='off')
        self.assertEqual(self.sim.commands.count('PWR?'),1)

    async def test_disconnect_during_transition(self):
        self.sim.drop_on_power=True
        await self.session.request('PWR ON')
        await self.wait(lambda:self.session.state=='on')
        await self.session.request('POPLP 02')
        self.assertGreaterEqual(self.sim.connections,2)
        self.assertEqual(self.sim.commands.count('PWR ON'),1)
        self.assertFalse(self.sim.poll_during_transition)

    async def test_missing_event_reconciles_once(self):
        self.sim.omit_event=True
        await self.session.request('PWR ON')
        await self.wait(lambda:self.session.state=='on')
        self.assertEqual(self.sim.commands.count('PWR?'),2)
        self.assertFalse(self.sim.poll_during_transition)

    async def test_timeout_invalidates_connection_without_replaying(self):
        self.sim.silent.add('POPLP 02')
        with self.assertRaises(TimeoutError):
            await self.session.request('POPLP 02')
        await self.wait(lambda:self.sim.connections>=2 and self.session.state=='off')
        self.assertEqual(self.sim.commands.count('POPLP 02'),1)
        self.assertIn(None,self.states)
        self.assertEqual(await self.session.request('SNO?'),'TEST123')

    async def test_power_rejected(self):
        self.sim.reject.add('PWR ON')
        with self.assertRaises(Rejected):
            await self.session.request('PWR ON')
        self.assertEqual(self.session.state,'off')
        self.assertEqual(await self.session.request('SNO?'),'TEST123')
        self.assertEqual(self.sim.connections,1)

    async def test_heartbeat_not_state_poll(self):
        self.session.heartbeat=.045
        self.session._wake.set()
        await self.wait(lambda:'' in self.sim.commands)
        self.assertEqual(self.sim.commands.count('PWR?'),1)

    async def test_optional_properties_not_queried_in_standby(self):
        self.assertIsNone(await self.session.request('SNO?',require_on=True))
        self.assertNotIn('SNO?',self.sim.commands)

    async def test_zoom_query_only_while_on(self):
        self.assertIsNone(await self.session.request('ZOOM?', require_on=True))
        self.assertNotIn('ZOOM?', self.sim.commands)
        await self.sim.change('01')
        await self.wait(lambda: self.session.state == 'on')
        self.assertEqual(await self.session.request('ZOOM?', require_on=True), '0742')
        self.assertEqual(await self.session.request('ZOOM?', require_on=True), '0742')
        self.assertEqual(self.sim.commands, ['PWR?', 'ZOOM?', 'ZOOM?'])

    async def test_close_wakes_pending_waiters(self):
        self.sim.omit_event = True
        await self.session.request('PWR ON')
        blocked = asyncio.create_task(self.session.request('POPLP 02'))
        await asyncio.sleep(.005)
        self.assertFalse(blocked.done())
        await self.session.aclose()
        with self.assertRaises(ConnectionError):
            await asyncio.wait_for(blocked, .1)
        self.assertNotIn('POPLP 02', self.sim.commands)

if __name__=='__main__': unittest.main(verbosity=2)

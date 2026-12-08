"""Experimental event-driven ESC/VP.net transport (stdlib only)."""
import asyncio
import logging

LOG = logging.getLogger(__name__)
HELLO = b"ESC/VP.net\x10\x03\x00\x00\x00\x00"
POWER = {"00": "off", "01": "on", "02": "warmup", "03": "cooldown", "04": "off", "05": "off", "09": "off"}
EVENT_POWER = {1: "off", 2: "warmup", 3: "on", 4: "cooldown"}
TRANSITION = {"warmup", "cooldown"}

class Rejected(Exception):
    """The device explicitly rejected a command."""

class EventSession:
    def __init__(self, host, port=3629, *, on_power=lambda s: None,
                 on_event=lambda e: None, on_property=lambda k,v: None,
                 timeout=10, transition_timeout=75, settle=1,
                 heartbeat=300, retry=2):
        self.host, self.port = host, port
        self.on_power, self.on_event, self.on_property = on_power, on_event, on_property
        self.timeout, self.transition_timeout, self.settle = timeout, transition_timeout, settle
        self.heartbeat, self.retry = heartbeat, retry
        self.state = None
        self._reader = self._writer = self._listener = self._runner = None
        self._pending = None
        self._lock = asyncio.Lock()
        self._ready = asyncio.Event()
        self._wake = asyncio.Event()
        self._deadline = None
        self._expected = None
        self._settled = 0
        self._last_io = 0
        self._generation = 0
        self._synced = False
        self._closed = False

    def _now(self):
        return asyncio.get_running_loop().time()

    def start(self):
        if self._closed:
            raise RuntimeError("Session is closed")
        if self._runner is None or self._runner.done():
            self._runner = asyncio.create_task(self._supervise())

    def _publish(self, state):
        self.state = state
        try:
            self.on_power(state)
        except Exception:
            LOG.exception("Power callback failed")

    def _power(self, state):
        self._generation += 1
        old = self.state
        if self._expected is not None and state in ("on", "off") and state != self._expected:
            # During a commanded transition, an old-state event is not completion.
            return
        if state in TRANSITION:
            self._ready.clear()
            if self._deadline is None:
                self._deadline = self._now() + self.transition_timeout
                self._expected = "on" if state == "warmup" else "off"
        elif state in ("on", "off"):
            # A stale notification of the old state must not release a command gate.
            if self._expected is None or state == self._expected:
                if self._deadline is not None or old in TRANSITION:
                    self._settled = self._now() + self.settle
                self._deadline = self._expected = None
        self._synced = True
        self._publish(state)
        self._wake.set()

    def _drop(self, writer, reason):
        if writer is None or writer is not self._writer:
            return
        self._writer = self._reader = None
        self._ready.clear()
        self._synced = False
        if self._pending is not None:
            _, future = self._pending
            if not future.done():
                future.set_exception(ConnectionError(str(reason)))
        writer.close()
        if self.state is not None:
            self._publish(None)
        self._wake.set()

    async def _connect(self):
        writer = None
        try:
            async with asyncio.timeout(self.timeout):
                reader, writer = await asyncio.open_connection(self.host, self.port)
                writer.write(HELLO)
                await writer.drain()
                header = await reader.readexactly(16)
                if header[:10] != HELLO[:10] or header[14] != 0x20:
                    raise ConnectionError("Invalid ESC/VP.net handshake")
            self._reader, self._writer = reader, writer
            self._last_io = self._now()
            self._synced = False
            self._listener = asyncio.create_task(self._listen(reader, writer))
        except BaseException:
            if writer is not None:
                writer.close()
            raise

    async def _listen(self, reader, writer):
        try:
            while writer is self._writer:
                frame = (await reader.readuntil(b":")).decode("ascii").removesuffix(":").rstrip("\r\n")
                self._last_io = self._now()
                if frame.startswith("IMEVENT="):
                    event = frame.partition("=")[2]
                    try:
                        parts = event.split()
                        state = EVENT_POWER.get(int(parts[1], 16))
                        if state is not None:
                            self._power(state)
                        self.on_event(event)
                    except Exception:
                        LOG.exception("Malformed event or event callback: %r", frame)
                    continue
                if self._pending is None:
                    raise ConnectionError(f"Unsolicited non-event response: {frame!r}")
                command, future = self._pending
                if future.done():
                    raise ConnectionError("Response for completed request")
                if frame == "ERR":
                    future.set_exception(Rejected(command))
                    continue
                if command.endswith("?"):
                    key, sep, value = frame.partition("=")
                    if not sep or key != command[:-1]:
                        raise ConnectionError(f"Unexpected reply for {command}: {frame!r}")
                    future.set_result(value)
                elif frame == "":
                    future.set_result(None)
                else:
                    raise ConnectionError(f"Unexpected acknowledgment for {command}: {frame!r}")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._drop(writer, exc)

    async def _exchange(self, command):
        """Only called under the single command lock. Never replays a command."""
        writer = self._writer
        if writer is None:
            raise ConnectionError("Not connected")
        future = asyncio.get_running_loop().create_future()
        self._pending = (command, future)
        generation = self._generation
        try:
            async with asyncio.timeout(self.timeout):
                writer.write((command + "\r").encode("ascii"))
                await writer.drain()
                self._last_io = self._now()
                result = await future
            if command == "PWR?":
                if generation == self._generation:
                    state = POWER.get(result)
                    if state is None:
                        raise ConnectionError(f"Unrecognized power state: {result!r}")
                    self._power(state)
            elif command.endswith("?"):
                self.on_property(command[:-1], result)
            return result
        except Rejected:
            raise
        except BaseException as exc:
            self._drop(writer, exc)
            raise
        finally:
            self._pending = None
            if future.done() and not future.cancelled():
                future.exception()  # consume errors even if drain failed before awaiting
            self._wake.set()

    async def _supervise(self):
        delay = self.retry
        while not self._closed:
            try:
                if self._writer is None:
                    await self._connect()
                self._wake.clear()
                async with self._lock:
                    now = self._now()
                    if self._writer is None:
                        raise ConnectionError("Connection lost before synchronization")
                    if self._deadline is not None:
                        if now >= self._deadline:
                            # Missing terminal event: a single reconciliation query,
                            # after the conservative quiet window, never during it.
                            self._deadline = self._expected = None
                            self._synced = False
                            self._settled = 0
                        else:
                            self._ready.clear()
                    if self._deadline is None and now >= self._settled:
                        if not self._synced:
                            await self._exchange("PWR?")
                        if self._deadline is None and self.state in ("on", "off"):
                            if self._now() >= self._settled:
                                self._ready.set()
                                delay = self.retry
                                if self._now() - self._last_io >= self.heartbeat:
                                    await self._exchange("")
                    now = self._now()
                    if self._deadline is not None:
                        sleep = self._deadline - now
                    elif self._settled > now:
                        sleep = self._settled - now
                    else:
                        sleep = self.heartbeat - (now - self._last_io)
                if self._writer is None:
                    raise ConnectionError("Connection lost")
                try:
                    await asyncio.wait_for(self._wake.wait(), max(0.01, sleep))
                except TimeoutError:
                    pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOG.debug("ESC/VP.net reconnect: %s", exc)
                self._drop(self._writer, exc)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 60)

    async def request(self, command, *, require_on=False):
        if "\r" in command or "\n" in command:
            raise ValueError("One ESC/VP21 command per request")
        self.start()
        async with asyncio.timeout(self.transition_timeout * 2 + self.timeout * 3):
            while True:
                if self._closed:
                    raise ConnectionError("Session closed")
                await self._ready.wait()
                async with self._lock:
                    if self._closed:
                        raise ConnectionError("Session closed")
                    if not self._ready.is_set() or self._writer is None or self._deadline is not None:
                        continue
                    if self._now() < self._settled:
                        self._ready.clear()
                        self._wake.set()
                        continue
                    if require_on and self.state != "on":
                        return None
                    target = {"PWR ON": "on", "PWR OFF": "off"}.get(command)
                    if target is None:
                        return await self._exchange(command)
                    if self.state == target:
                        return None  # already in requested stable state
                    self._ready.clear()
                    self._expected = target
                    self._deadline = self._now() + self.transition_timeout
                    generation = self._generation
                    try:
                        result = await self._exchange(command)
                    except Rejected:
                        if generation == self._generation:
                            self._expected = self._deadline = None
                        self._wake.set()
                        raise
                    if generation == self._generation and self._writer is not None:
                        self._publish("warmup" if target == "on" else "cooldown")
                    self._wake.set()
                    return result

    def close(self):
        self._closed = True
        self._drop(self._writer, "Session closed")
        self._ready.set()  # Wake blocked callers so unload fails them promptly.
        for task in (self._runner, self._listener):
            if task is not None:
                task.cancel()

    async def aclose(self):
        tasks = [t for t in (self._runner, self._listener) if t is not None]
        writer = self._writer
        self.close()
        await asyncio.gather(*tasks, return_exceptions=True)
        if writer is not None:
            try:
                await asyncio.wait_for(writer.wait_closed(), self.timeout)
            except Exception:
                pass

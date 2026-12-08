"""TCP connection of Epson projector module."""

import asyncio
import binascii
from collections import deque
import inspect
import logging

import async_timeout
from homeassistant.const import STATE_UNKNOWN

from .const import AUTO_IRIS_MODE_CODE_MAP
from .const import COLOR_MODE_CODE_MAP
from .const import ESCVPNETNAME
from .const import ESCVPNET_CONNECT_COMMAND
from .const import IMEVENT
from .const import IMEVENT_ALARM_BIT_MAP
from .const import IMEVENT_STATUS_CODE_ABNORMAL
from .const import IMEVENT_STATUS_CODE_TO_POWER_MAP
from .const import IMEVENT_WARNING_BIT_MAP
from .const import OFF
from .const import ON
from .const import POWER_CODE_MAP
from .const import POWER_CONSUMPTION_MODE_CODE_MAP
from .const import PROPERTY_AUTO_IRIS_MODE
from .const import PROPERTY_BRIGHTNESS
from .const import PROPERTY_COLOR_MODE
from .const import PROPERTY_ERR
from .const import PROPERTY_ERR_CODE_MAP
from .const import PROPERTY_LAMP_HOURS
from .const import PROPERTY_MUTE
from .const import PROPERTY_POWER
from .const import PROPERTY_POWER_CONSUMPTION_MODE
from .const import PROPERTY_SOURCE
from .const import PROPERTY_SOURCE_LIST
from .const import PROPERTY_VOLUME
from .const import RESPONSE_ERROR
from .const import SOURCE_CODE_MAP
from .const import STATE_COOLDOWN
from .const import STATE_OFF
from .const import STATE_ON
from .const import STATE_WARMUP
from .const import STATUS_CODE_MAP
from .const import STATUS_OK
from .const import TCP_PORT
from .const import TIMEOUT_CONNECT
from .const import TIMEOUT_POWER_ON_OFF
from .const import TIMEOUT_REQUEST
from .exceptions import ProjectorErrorResponse
from .event_session import EventSession, Rejected

_LOGGER = logging.getLogger(__name__)


def hex_string_to_int(string):
    return int(string, 16)


def _get_source_name(code):
    source_name = SOURCE_CODE_MAP.get(code)
    return code if source_name is None else source_name


def _parse_source_list(response):
    parts = response.split(" ")
    if len(parts) % 2 == 1:
        _LOGGER.error(
            "_parse_source_list: Source list response has odd number of values. response=%s",
            response,
        )
    sources = []
    for i in range(len(parts) // 2):
        code = parts[2 * i]
        source_name = SOURCE_CODE_MAP.get(code)
        sources.append(code if source_name is None else source_name)
    return sources


POWER_PARSER = POWER_CODE_MAP.get
PROPERTY_PARSER_MAP = {
    PROPERTY_AUTO_IRIS_MODE: AUTO_IRIS_MODE_CODE_MAP.get,
    PROPERTY_COLOR_MODE: COLOR_MODE_CODE_MAP.get,
    PROPERTY_ERR: PROPERTY_ERR_CODE_MAP.get,
    PROPERTY_LAMP_HOURS: int,
    PROPERTY_BRIGHTNESS: int,
    PROPERTY_MUTE: lambda v: v == ON,
    PROPERTY_POWER: POWER_PARSER,
    PROPERTY_POWER_CONSUMPTION_MODE: POWER_CONSUMPTION_MODE_CODE_MAP.get,
    PROPERTY_SOURCE: _get_source_name,
    PROPERTY_SOURCE_LIST: _parse_source_list,
    PROPERTY_VOLUME: int,
}


class Projector:
    """Home Assistant adapter for the managed event-driven TCP session."""

    def __init__(self, host, port=TCP_PORT):
        self._callback = None
        self._has_errors = False
        self._tasks = set()
        self._session = EventSession(
            host, port, on_power=self._on_power,
            on_event=self._handle_imevent, on_property=self._on_property,
            timeout=TIMEOUT_REQUEST,
        )

    def set_callback(self, callback):
        self._callback = callback

    def start(self):
        self._session.start()

    def close(self):
        self._callback = None
        self._session.close()
        for task in self._tasks:
            task.cancel()

    async def async_close(self):
        self._callback = None
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        await self._session.aclose()
        await asyncio.gather(*tasks, return_exceptions=True)

    def _update_property(self, prop, value):
        if self._callback:
            result = self._callback(prop, value)
            if inspect.isawaitable(result):
                task = asyncio.ensure_future(result)
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)

    def _on_power(self, value):
        if value in (STATE_ON, STATE_OFF) and self._has_errors:
            self._has_errors = False
            self._update_property(PROPERTY_ERR, None)
        self._update_property(PROPERTY_POWER, value)

    def _on_property(self, prop, raw):
        parser = PROPERTY_PARSER_MAP.get(prop)
        self._update_property(prop, parser(raw) if parser else raw)

    async def _request(self, command, *, require_on=False):
        try:
            return await self._session.request(command, require_on=require_on)
        except Rejected as err:
            raise ProjectorErrorResponse(str(err)) from err

    async def get_property(self, prop, *, require_on=False):
        if not prop:
            return None
        raw = await self._request(f"{prop}?", require_on=require_on)
        if prop == PROPERTY_POWER:
            return self._session.state
        parser = PROPERTY_PARSER_MAP.get(prop)
        return parser(raw) if raw is not None and parser else raw

    async def set_property(self, prop, value):
        if not prop or value is None:
            return None
        await self._request(f"{prop} {value}")
        return value

    async def send_command(self, command, arg=None):
        if not command:
            return None
        return await self._request(command if arg is None else f"{command} {arg}")

    def _handle_imevent(self, value):
        # Event from projector
        parts = value.split(" ")
        _LOGGER.debug('_handle_imevent: imevent value="%s"', value)

        if len(parts) < 2:
            _LOGGER.warning("_handle_imevent: Value unexpectedly only has 2 parts.")
            return

        if len(parts) >= 3:
            warning_bitmask = hex_string_to_int(parts[2])
            for bit, warning in IMEVENT_WARNING_BIT_MAP.items():
                if (warning_bitmask & (1 << bit)) > 0:
                    _LOGGER.warning('_handle_imevent: imevent warning="%s"', warning)

        power_code = hex_string_to_int(parts[1])
        if power_code == IMEVENT_STATUS_CODE_ABNORMAL:
            if len(parts) < 4:
                _LOGGER.warning(
                    "_handle_imevent: Value unexpectedly has less than 4 parts."
                )
                return
            _LOGGER.error(
                "_handle_imevent: imevent abnormal power code. Alarm Bitmask=%s",
                parts[3],
            )
            alarm_bitmask = hex_string_to_int(parts[3])
            errors = []
            for bit, alarm in IMEVENT_ALARM_BIT_MAP.items():
                if (alarm_bitmask & (1 << bit)) > 0:
                    _LOGGER.error('_handle_imevent: imevent alarm="%s"', alarm)
                    errors.append(alarm)
            if len(errors) > 0:
                self._has_errors = True
                self._update_property(PROPERTY_ERR, ", ".join(errors))
        else:
            power = IMEVENT_STATUS_CODE_TO_POWER_MAP.get(power_code)
            if power is None:
                _LOGGER.warning(
                    '_handle_imevent: unsupported power_code="%s"', power_code
                )
            else:
                pass  # Power already handled by EventSession.

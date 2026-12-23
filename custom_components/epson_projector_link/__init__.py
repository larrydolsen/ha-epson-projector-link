"""The epson integration."""

import asyncio
import logging

from homeassistant.components.media_player import DOMAIN as MEDIA_PLAYER_PLATFORM
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_HOST, CONF_SCAN_INTERVAL
from homeassistant.core import HomeAssistant

from .const import CONF_POLL_PROPERTIES, CONF_PROPERTIES_SCAN_INTERVAL, DOMAIN
from .projector import Projector

PLATFORMS = [MEDIA_PLAYER_PLATFORM]

_LOGGER = logging.getLogger(__name__)


def create_projector(data):
    return Projector(
        host=data[CONF_HOST],
    )


async def async_setup_entry(hass: HomeAssistant, config_entry: ConfigEntry) -> bool:
    """Set up epson from a config entry."""
    projector = create_projector(config_entry.data)
    hass.data.setdefault(DOMAIN, {})
    hass.data[DOMAIN][config_entry.entry_id] = projector

    await hass.config_entries.async_forward_entry_setups(config_entry, PLATFORMS)

    config_entry.async_on_unload(config_entry.add_update_listener(update_listener))

    return True


async def update_listener(hass: HomeAssistant, config_entry: ConfigEntry) -> None:
    """Apply polling options without overwriting host data, then reload."""
    # Older versions copied the whole data mapping to options. Only these
    # three keys are actual options; a stale host must never replace data.
    data = dict(config_entry.data)
    for key in (CONF_SCAN_INTERVAL, CONF_PROPERTIES_SCAN_INTERVAL, CONF_POLL_PROPERTIES):
        if key in config_entry.options:
            data[key] = config_entry.options[key]

    if data != config_entry.data:
        # Updating data fires this listener again, when the mappings agree.
        hass.config_entries.async_update_entry(entry=config_entry, data=data)
        return

    await hass.config_entries.async_reload(config_entry.entry_id)


async def async_unload_entry(hass: HomeAssistant, config_entry: ConfigEntry):
    """Unload a config entry."""
    unloaded = all(
        await asyncio.gather(
            *[
                hass.config_entries.async_forward_entry_unload(config_entry, platform)
                for platform in PLATFORMS
            ]
        )
    )
    if unloaded:
        projector = hass.data[DOMAIN].pop(config_entry.entry_id)
        await projector.async_close()
    return unloaded

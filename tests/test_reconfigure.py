"""Isolated reconfigure and update-listener checks without Home Assistant installed.

The HA flow API calls are stubbed; the actual method bodies are loaded from the
integration source. Hardware and full HA integration are verified separately.
"""
import ast
import asyncio
import logging
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock

ROOT = Path(__file__).resolve().parents[1] / "custom_components" / "epson_projector_link"
HOST, SCAN, POLL, POLL_SCAN = "host", "scan_interval", "poll_properties", "poll_properties_scan_interval"


def load_method(path, class_name, name, globals_):
    tree = ast.parse(path.read_text())
    scope = tree if class_name is None else next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == class_name)
    node = next(n for n in scope.body if isinstance(n, ast.AsyncFunctionDef) and n.name == name)
    for arg in node.args.args:
        arg.annotation = None
    node.returns = None
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec"), globals_)
    return globals_[name]


class FlowTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.entry = SimpleNamespace(data={HOST: "projector-old", SCAN: 60}, unique_id="serial")
        self.projector = SimpleNamespace(get_property=AsyncMock(return_value="serial"), async_close=AsyncMock())
        self.create = Mock(return_value=self.projector)
        self.flow = SimpleNamespace(
            _get_reconfigure_entry=lambda: self.entry,
            async_set_unique_id=AsyncMock(),
            _abort_if_unique_id_mismatch=Mock(),
            async_update_and_abort=Mock(return_value="updated"),
            async_show_form=Mock(return_value="form"),
        )
        self.method = load_method(ROOT / "config_flow.py", "EpsonProjectorLinkFlowHandler", "async_step_reconfigure", {
            "asyncio": asyncio, "CONF_HOST": HOST, "PROPERTY_SERIAL_NUMBER": "SNO",
            "create_projector": self.create, "_LOGGER": logging.getLogger(__name__),
            "vol": SimpleNamespace(Schema=lambda d: d, Required=lambda key, default: key),
        })

    async def test_form_and_unchanged_host_do_not_connect(self):
        self.assertEqual(await self.method(self.flow), "form")
        self.assertEqual(await self.method(self.flow, {HOST: "projector-old"}), "updated")
        self.create.assert_not_called()

    async def test_matching_serial_updates_existing_entry_only(self):
        self.assertEqual(await self.method(self.flow, {HOST: " projector-new "}), "updated")
        self.create.assert_called_once_with({HOST: "projector-new", SCAN: 60})
        self.projector.get_property.assert_awaited_once_with("SNO")
        self.projector.async_close.assert_awaited_once()
        self.flow.async_set_unique_id.assert_awaited_once_with("serial")
        self.flow._abort_if_unique_id_mismatch.assert_called_once()
        self.flow.async_update_and_abort.assert_called_once_with(self.entry, data_updates={HOST: "projector-new"})

    async def test_wrong_serial_is_not_saved(self):
        self.projector.get_property.return_value = "different"
        self.flow._abort_if_unique_id_mismatch.side_effect = ValueError("mismatch")
        with self.assertRaises(ValueError):
            await self.method(self.flow, {HOST: "projector-new"})
        self.projector.async_close.assert_awaited_once()
        self.flow.async_update_and_abort.assert_not_called()

    async def test_timeout_is_not_saved(self):
        self.projector.get_property.side_effect = TimeoutError()
        self.assertEqual(await self.method(self.flow, {HOST: "projector-new"}), "form")
        self.assertEqual(self.flow.async_show_form.call_args.kwargs["errors"], {"base": "cannot_find_projector"})
        self.projector.async_close.assert_awaited_once()
        self.flow.async_update_and_abort.assert_not_called()

    async def test_missing_serial_is_not_saved(self):
        self.projector.get_property.return_value = None
        self.assertEqual(await self.method(self.flow, {HOST: "projector-new"}), "form")
        self.projector.async_close.assert_awaited_once()
        self.flow.async_update_and_abort.assert_not_called()


class ListenerTests(unittest.IsolatedAsyncioTestCase):
    async def test_legacy_options_cannot_restore_old_host(self):
        entry = SimpleNamespace(data={HOST: "projector-new", SCAN: 60}, options={HOST: "projector-old", SCAN: 60}, entry_id="entry")
        entries = SimpleNamespace(async_update_entry=Mock(), async_reload=AsyncMock())
        method = load_method(ROOT / "__init__.py", None, "update_listener", {
            "CONF_SCAN_INTERVAL": SCAN, "CONF_POLL_PROPERTIES": POLL, "CONF_PROPERTIES_SCAN_INTERVAL": POLL_SCAN,
        })
        await method(SimpleNamespace(config_entries=entries), entry)
        entries.async_update_entry.assert_not_called()
        entries.async_reload.assert_awaited_once_with("entry")

    async def test_polling_options_copy_then_reload(self):
        entry = SimpleNamespace(data={HOST: "projector-new", SCAN: 60}, options={HOST: "projector-old", SCAN: 120}, entry_id="entry")
        def update(*, entry, data):
            entry.data = data
        entries = SimpleNamespace(async_update_entry=Mock(side_effect=update), async_reload=AsyncMock())
        hass = SimpleNamespace(config_entries=entries)
        method = load_method(ROOT / "__init__.py", None, "update_listener", {
            "CONF_SCAN_INTERVAL": SCAN, "CONF_POLL_PROPERTIES": POLL, "CONF_PROPERTIES_SCAN_INTERVAL": POLL_SCAN,
        })
        await method(hass, entry)
        self.assertEqual(entry.data, {HOST: "projector-new", SCAN: 120})
        entries.async_reload.assert_not_awaited()
        await method(hass, entry)  # Core fires the listener again on data change.
        entries.async_reload.assert_awaited_once_with("entry")

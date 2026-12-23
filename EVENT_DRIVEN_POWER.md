# Event-driven power — experimental candidate

This branch is based on the original v1.2.3 release (`1bc9eac`) and retains the existing integration domain, configuration-entry identity and lens/picture-memory services. It is not a released or hardware-qualified version.

## Design

- A single managed, serialized ESC/VP.net TCP session.
- IMEVENT power-state notifications, initial synchronization, and recovery synchronization. No scheduled power-state queries.
- Suppress commands during transitions; reconcile after 75 seconds if no terminal event arrives. Wait one second after transition completion before sending additional commands.
- An idle null-command heartbeat after 300 seconds, suppressed during transitions.
- Reconnect with bounded backoff after EOF or timeout; never automatically replay a command with hardware side effects.
- Existing optional non-power property polling remains available and only queries while powered on. The legacy power scan interval is retained for configuration compatibility but no longer used.
- Close the session and fail waiting callers on unload.

## Reproduce transport tests

Run from the repository root using Python 3.11 or later:

```sh
PYTHONPATH=custom_components/epson_projector_link/projector python -m unittest discover -s tests -v
python -m compileall -q custom_components/epson_projector_link
```

Nine transport tests passed in a local loopback simulation. The complete Home Assistant integration has not yet been executed or hardware-qualified. In particular, test startup, standby, repeated transitions, external controls, lens recall, reconnect and heartbeat against the actual projector.

## Deployment

Keep theater automations disabled during commissioning. Back up the original component and the Home Assistant configuration, retain the v1.2.3 rollback path, and do not delete the existing config entry. Restart Home Assistant after changing integration files; verify the installed candidate version and state synchronization before enabling the theater controller. Do not merge or submit upstream until compatibility and hardware tests are complete.

## On-demand zoom readback (candidate 2)

`epson_projector_link.get_zoom_position` requires an action response and a target media player. The response is keyed by entity ID, with a `zoom` field containing the raw `ZOOM?` reply. The action uses the existing serialized session and sends no zoom query in standby. It neither moves the lens nor adds polling. Raw encoding and repeatability must be confirmed on the LS11000 before numeric conversion or automatic lens recall is enabled. The simulated transport test covers the returned wire value and standby suppression.

## Host reconfiguration (candidate 3)

The Reconfigure action changes only the existing entry's host after reading the serial number at the proposed new address and matching it to the existing unique ID. The temporary session is closed before the entry reloads, and validation never sends power or lens commands. Only actual polling options may be copied into entry data; a stale host in legacy options cannot overwrite a reconfigured address.

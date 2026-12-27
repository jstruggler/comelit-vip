# Fork development

The `main` branch tracks the approved baseline; use `develop` for integration and testing. Do not install the development branch in a production Home Assistant instance.

## Imported development baseline

The development branch contains reusable changes for the 6741W, including inbound video, local RTSP handling, access command handling, and an experimental ring-bound G.711 A-law (PCMA) transport. It is not a complete audio/intercom feature. The experimental transport has no registered HA answer service or public microphone input in this import. No automatic answer is enabled. The installation-specific diagnostic probe and its setup hook are deliberately excluded; they are not required for the generic integration. Keep site-specific policies, addresses and credentials outside the public source tree.

## Validation and release checklist

- Run the upstream CI and isolated ring audio tests with Python 3.14.2 or newer and supported Home Assistant versions.
- Validate inbound video, RTSP, door/actuator behavior and session/registration recovery against the existing integration.
- Validate actual audio negotiation and call lifecycle on a physical panel in a controlled test; fake-panel tests alone are insufficient.
- Update version metadata and changelog only after review and acceptance. Keep the upstream MIT license and attribution.
- Publish only a reviewed, tagged stable release. Keep a rollback package and do not switch HACS to this fork until the migration plan is validated.

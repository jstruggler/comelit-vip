# Fork development

The `main` branch tracks the approved baseline; use `develop` for integration and testing. Do not install the development branch in a production Home Assistant instance.

## Release 0.2.0

Version 0.2.0 contains reusable changes for the 6741W: ring-bound inbound video, a local RTSP relay, access-command compatibility, and experimental G.711 A-law (PCMA) transport. It is not a full audio/intercom feature. An administrator-only diagnostic probe can be enabled by an explicit local YAML policy, but no service is registered by default. Keep site-specific policies, addresses and credentials outside the public source tree. No automatic answer is enabled.

`docs/release-integrity-0.2.0.json` inventories the integration's Python, JSON and YAML source files (including translations and service descriptions). The file is generated from the reviewed integration sources; approve it from the reviewed committed revision, not from an untrusted local installation. A deployment verifier must compare exact hashes, reject missing or extra source files and symlinks, and retain the previous known-good profile for rollback. Images, caches and files outside the integration are not covered by this source inventory.

## Validation and release checklist

- Run lint, unit/integration tests, HACS and hassfest checks on the supported test matrix.
- Verify existing config entry, entity IDs, registration, RTSP and inbound video with a physical panel.
- Validate explicit door/actuator commands in controlled tests with somebody on site; no automatic access commands.
- Validate ring lifecycle and native monitor/app behaviour in controlled tests. Any experimental audio negotiation remains a separate acceptance item; fake-panel tests alone are insufficient. Do not claim functional bidirectional audio until verified.
- Validate the site's existing integrity guard, the old and new profiles, rejection of partial installs, and rollback.
- Publish only a reviewed, tagged stable release. Keep a rollback package and do not switch HACS to this fork until the migration plan is validated.

Keep the upstream MIT license and attribution.

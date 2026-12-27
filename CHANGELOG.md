# Changelog

## 0.2.0 — candidate (not released)

- Ring-scoped inbound video and dedicated live camera.
- Local RTSP relay and first-frame snapshot support.
- Reuse the matching active CTP connection for explicit door release; preserve the actuator path.
- Experimental, ring-scoped G.711 A-law audio probe, disabled by default, with administrator authorization and opt-in local safety policy.
- Compatibility and automated regression tests; preserve integration domain and existing config-entry identities.
- Source integrity inventory for controlled deployment and rollback.

Pending: physical-panel acceptance, site integrity-guard migration and HACS migration. Full audio playback, microphone input, and routine call answering are not included.

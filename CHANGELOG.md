# Changelog

## 0.2.0 — 2026-12-27

- Ring-scoped inbound video and dedicated live camera.
- Local RTSP relay and first-frame snapshot support.
- Reuse the matching active CTP connection for explicit door release; preserve the actuator path.
- Experimental, ring-scoped G.711 A-law audio probe, disabled by default, with administrator authorization and opt-in local safety policy.
- Compatibility and automated regression tests; preserve integration domain and existing config-entry identities.
- Source integrity inventory for controlled deployment and rollback.

Validation: five automated CI checks passed, and the 6741W physical acceptance covered live video, ring events, video notification, native monitor and app answering, explicit relay operation during a call, and normal call/stream termination. Integration identity was preserved during controlled deployment. The optional audio probe remains experimental; successful physical audio negotiation has not been established. Full audio playback, microphone input, and routine HA call answering are not included. HACS adoption is a separate installation-specific step.

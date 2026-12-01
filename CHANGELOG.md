# Changelog

## v0.1.0 (unreleased)

First release.

- `blobmsg`: lossless encoder/decoder for all blobmsg types with strict
  validation and size/depth limits; strict struct and map mapping
  (`Decode`, `Encode`, `UnmarshalInto`, `Table.Map`) with explicit
  integer widths, overflow checks and duplicate-key errors.
- Connection: `Dial` with default and legacy socket paths, lookup and
  listing (exact, `prefix*`, all) with method signatures, calls
  (`Call`, `CallMany`, `CallEach`, `CallInto`, by path or id), typed
  status errors, message size check before sending, request and write
  timeouts.
- Objects: exported methods with signatures, multiple and deferred
  replies, caller user/group, bounded handler pool with overload status.
- Events: listeners with exact/prefix patterns, sending.
- Subscriptions: subscribe/watch by path or id, notifications with and
  without replies, subscriber presence callbacks, target removal.
- Lifetime: idempotent `Close` and `CloseOnDone(ctx)` on every
  registration; lazy connect and automatic reconnect restoring objects,
  listeners and path subscriptions.
- Verified against ubusd, the ubus CLI and libubus of OpenWrt 21.02 and
  25.12 on arm64, arm/v7 and amd64 (`compat/`).

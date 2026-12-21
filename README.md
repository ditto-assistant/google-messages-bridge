# Ditto Google Messages bridge

An independent AGPL-3.0 service that adapts
[`mautrix/gmessages`' libgm](https://github.com/mautrix/gmessages) to Ditto's
small HTTPS connector contract. It pairs a Google Messages web session with an
Android phone, reads SMS/RCS history, keeps an incremental cursor, and sends
text messages through the paired phone. New connections use Google Messages'
linked-device QR flow, so users never need to copy Google session cookies into
Ditto. The older Google-account/cookie flow remains available only as a
compatibility fallback for deployments where QR pairing is unavailable.

The service is separate from Ditto's private backend because libgm is
AGPL-3.0. It runs as one always-on instance: pairing and the unofficial
Google Messages web protocol both require a live, stateful connection.

## Configuration

- `BRIDGE_TOKEN` (required): at least 32 characters; every `/v1/*` request must
  use it as a bearer token.
- `PORT` (optional): HTTP port, default `8080`. Set `PORT=0` to bind an
  ephemeral OS-assigned port (the actual bound address and port are logged in
  the startup JSON `listening` event).
- `BIND_HOST` (optional): listen address, default all interfaces. Desktop launches use `127.0.0.1` to keep the local bridge off the network.
- `BRIDGE_EXIT_ON_STDIN_EOF` (optional): when set to `1`/`true`, exit cleanly
  as soon as stdin closes so a parent process crash leaves no orphan bridge.
- `BRIDGE_PARENT_PID` (optional): positive parent PID (> 1); when set, poll
  parent liveness and trigger graceful shutdown if the parent exits.
- `LOG_LEVEL` (optional): `debug`, `info`, `warn`, or `error`; default `info`.

## Releasing desktop sidecar binaries

`.github/workflows/release.yml` builds reproducible stripped static binaries
(`CGO_ENABLED=0 -trimpath -buildvcs=false -ldflags="-s -w -buildid="`) for
`darwin-arm64`, `darwin-x64`, `linux-x64`, and `win-x64`, generates
`SHA256SUMS.txt`, and publishes them on GitHub Releases when dispatched
manually (`workflow_dispatch`, creating a draft release by default) or when a
`v*` tag is pushed.

macOS Developer ID signing and notarization are gated behind repository
variable `MACOS_SIGNING_ENABLED=true` (plus optional `APPLE_TEAM_ID` /
`MACOS_CODESIGN_IDENTITY` overrides) and signing secrets matching `ditto-app`
(`MAC_CSC_LINK`, `MAC_CSC_KEY_PASSWORD`, `APPLE_API_KEY_P8`,
`APPLE_API_KEY_ID`, `APPLE_API_ISSUER`). When `MACOS_SIGNING_ENABLED` is unset,
the signing job skips cleanly without failing the release workflow. Published
(non-draft) releases are immutable and never clobbered on re-runs, and manual
dispatches are restricted to `refs/heads/main` and bound to `--target "$GITHUB_SHA"`.

`GET /health` is unauthenticated and contains no account data. The five
authenticated endpoints are `POST /v1/connect`, `POST /v1/sync`,
`POST /v1/thread-messages`, `POST /v1/send` (supports up to 5 attachments,
10 MiB each / 25 MiB total), and `POST /v1/media/download` (25 MiB cap); their
wire format is documented in Ditto backend's
`docs/google-messages-bridge-api.md`.

Successful `sync`, `thread-messages`, and `send` responses may carry an
optional `refreshedSession` string: Google rotates session cookies on its
responses, and the bridge surfaces the re-serialized session blob whenever
the live cookies no longer match the ones the presented session was opened
with. Callers should persist the refreshed blob in place of the stored one
(and keep using it for later requests); ignoring it is safe, but rotation
then only survives until the bridge restarts or the session idles out.
`media/download` streams raw bytes and cannot carry the field, so rotation
observed during a download is reported by the next JSON-endpoint response.
The field is the bridge-side port of
[mautrix/gmessages PR #219](https://github.com/mautrix/gmessages/pull/219);
a future libgm release with that change may replace the polling with its
`events.CookiesUpdated` event.

## Local development

```sh
export BRIDGE_TOKEN="$(openssl rand -hex 32)"
go test ./...
go run .
```

Do not expose a local instance without TLS. Production should terminate HTTPS
at the platform edge, keep exactly one instance, disable CPU throttling, and
store `BRIDGE_TOKEN` in a managed secret store.

## Operational limits

- Pairing flows expire after five minutes.
- Request bodies are capped at 1 MiB.
- Initial history is bounded to 30 days and 200 conversations.
- Sync responses contain at most the caller's requested limit (maximum 500).
- Sessions idle for 30 minutes are disconnected and can be reconstructed from
  the encrypted session returned to Ditto.

Google Messages web is an unofficial protocol. Pairing can expire, the Android
phone must remain online, and Google can change or revoke the flow at any time.
Google has removed QR pairing for some accounts and regions; those users cannot
use the QR-first Ditto flow until a secure first-party Google-account handoff is
available. A normal Google OAuth token does not grant access to personal
Messages/RCS, so the bridge does not present OAuth as if it did.

### Google verification and diagnostics

The bridge uses the `libgm` package from mautrix-gmessages v0.2612.0.
It does not run the Matrix login connector. When Google requires additional
device verification during phone lookup (403, code 49), the bridge reports
that requirement separately from a generic lookup denial and stops. A
successful Google account sign-in alone does not establish a paired session.

The library logger is limited to info or higher because its verbose HTTP
logs can include response bodies. Bridge pairing diagnostics use bounded
error categories. Keep credentials, provider responses and user messages
out of bug reports.

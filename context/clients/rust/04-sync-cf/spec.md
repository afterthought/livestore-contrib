# Rust Client sync-cf — Spec

Builds on [requirements.md](./requirements.md).

## Status

Draft.

## Transports

`transport.rs` speaks Effect RPC over WebSocket text frames (`Request`, `Ack`,
`Chunk`, `Exit`, `Ping`/`Pong`); `http.rs` speaks the HTTP transport. Both feed a
`SyncBackend` (see [03-leader](../03-leader/spec.md)). `pull_policy.rs` owns
live-pull bookkeeping.

## Duplicate Live Pages

The backend drops live pull events at or below the last one it emitted. After a
`ServerAheadError` on the same socket the Durable Object sends a live page twice,
and the TS leader merge would reject that page.

## Upgrade Headers

`ClientOptions::upgrade_headers` gives headers for the WebSocket upgrade request,
for a deployment that admits a client by a header (the worker's `validatePayload`
sees the upgrade headers; `forwardHeaders` hands them to `onPush`/`onPull`). The
client asks the provider before every connect, the first and each reconnect, so a
server can close the socket when a token ends and the reconnect carries a fresh
one. A failing provider fails that connect attempt as a socket that cannot open
does (offline, retried). TS `makeWsSync` has no such option; its
`webSocketFactory` is the nearest hook.

## Connect Timeout

`ClientOptions::connect_timeout` bounds how long one connect may take to open the
socket: the TCP connection, TLS and the WebSocket upgrade. A connect still not
open at the limit fails as a socket that cannot open does (offline, retried). The
default, `None`, waits as the connect takes; the ping and pong times bound the
socket only once it is open. TS `makeWsSync` sets no open timeout either.

## Verification

`rust/scripts/test-live.sh` runs the transport, sync-loop, ported
sync-provider, hibernation, and Rust ⇄ TypeScript e2e tests against the pinned
core's test worker; without `LIVESTORE_SYNC_URL` those tests skip.
`tests/sync_fake.rs` covers the sync loop against an in-process scripted backend.
`tests/upgrade_headers.rs` covers the upgrade headers against an in-process server
that records each upgrade request.
`tests/connect_timeout.rs` covers the connect timeout against an in-process server
that takes the connection and never answers the upgrade.

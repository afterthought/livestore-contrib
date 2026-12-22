# DELTA-002 — A push that the leader interrupts fails the drain

Status: open

The TypeScript client session ignores a leader push that ends interrupted
(core `ClientSessionSyncProcessor.ts`, which
realizes LS.SYS.SYNC.PROC-R03), and closing the store's scope ends the
fiber that would drain it. The Rust client records the leader's interrupt
(`LeaderPushFailure::Interrupted`): a shutdown that drains ends with an error,
unless a pull has confirmed the events in the meantime
(`rust/crates/livestore/src/processor.rs`).

## Why the difference

The Rust runner is a task of its own, which no scope ends. A drain that waited
for the interrupted push would keep the runner, and through it the leader's
databases and the event log's lock, until the process ends.

Close condition: the core session fails a drain whose push the leader
interrupted, or the Rust runner ends with the store's lifetime.

//! A leader that stops drops the replies of the pushes it took, so the session's push ends
//! `Interrupted` and can never succeed. A shutdown that drains must not wait for it.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak, mpsc};
use std::time::{Duration, Instant};

use common::harness::*;
use common::session::{TODO_CREATED, TODOS};
use livestore::session::{PushFn, shutdown_fn};
use livestore::store::{Adapter, AdapterArgs};
use livestore::{
    Exit, InMemoryAdapter, LeaderPushFailure, Store, StoreError, StoreOptions, create_store,
};
use livestore_core::Event;
use livestore_schema::{MaterializeError, Schema};
use livestore_sqlite::LeaderDb;
use livestore_sync::{OnSyncError, SyncOptions};

/// Bounds a wait that hangs when the behaviour under test is broken.
const WITHIN: Duration = Duration::from_secs(10);

/// What a scripted leader saw: the ids of every batch pushed to it.
type Pushed = Arc<Mutex<Vec<Vec<String>>>>;

/// A push that the leader interrupts once `interrupt` is done.
fn interrupted_push(pushed: Pushed, interrupt: Deferred<()>) -> PushFn {
    push(move |batch: Vec<Event>| {
        pushed.lock().unwrap().push(ids(&batch));
        let interrupt = interrupt.clone();
        async move {
            interrupt.wait().await;
            Err(LeaderPushFailure::Interrupted)
        }
    })
}

fn done() -> Deferred<()> {
    let deferred = Deferred::new();
    deferred.done();
    deferred
}

async fn close(h: &Harness) -> Exit {
    tokio::time::timeout(WITHIN, h.close(Ok(())))
        .await
        .expect("the shutdown finishes")
}

fn assert_leader_stopped(exit: &Exit) {
    let message = defect_of(exit).message();
    assert!(message.contains("The leader stopped"), "{message}");
}

#[tokio::test]
async fn fails_a_drain_that_starts_after_the_leader_interrupted_the_push() {
    let pushed = Pushed::default();
    let h = Harness::new(HarnessOptions::new(interrupted_push(
        pushed.clone(),
        done(),
    )));
    h.push_ids(&["interrupted"]).unwrap();
    yield_now().await;
    assert_eq!(pushed.lock().unwrap().len(), 1);

    assert_leader_stopped(&close(&h).await);
}

#[tokio::test]
async fn fails_a_drain_when_the_leader_interrupts_the_push_during_it() {
    let interrupt = Deferred::<()>::new();
    let h = Harness::new(HarnessOptions::new(interrupted_push(
        Pushed::default(),
        interrupt.clone(),
    )));
    h.push_ids(&["interrupted"]).unwrap();

    let (exit, ()) = tokio::join!(close(&h), async {
        h.processor.await_drain_started().await;
        interrupt.done();
    });

    assert_leader_stopped(&exit);
}

#[tokio::test]
async fn keeps_later_commits_queued_behind_an_interrupted_push() {
    let (pushed, interrupt) = (Pushed::default(), Deferred::<()>::new());
    let h = Harness::new(HarnessOptions::new(interrupted_push(
        pushed.clone(),
        interrupt.clone(),
    )));
    h.push_ids(&["first"]).unwrap();
    h.push_ids(&["second"]).unwrap();
    yield_now().await;
    interrupt.done();
    yield_now().await;
    h.push_ids(&["third"]).unwrap();
    yield_now().await;
    assert_eq!(h.processor.sync_state().pending.len(), 3);

    assert_leader_stopped(&close(&h).await);
    assert_eq!(*pushed.lock().unwrap(), [["first"]]);
}

#[tokio::test]
async fn fails_a_drain_whose_push_first_starts_after_the_leader_stopped() {
    let h = Harness::new(HarnessOptions::new(interrupted_push(
        Pushed::default(),
        done(),
    )));
    // No yield between the commit and the shutdown request: the push has not run yet.
    h.push_ids(&["late"]).unwrap();

    assert_leader_stopped(&close(&h).await);
}

#[tokio::test]
async fn pushes_an_interrupted_batch_again_after_a_rebase() {
    let (pushed, (pull_tx, pull)) = (Pushed::default(), pull_from_queue());
    let mut options = HarnessOptions::new(interrupted_push(pushed.clone(), done()));
    options.pull = pull;
    let h = Harness::new(options);
    let mut changes = h.processor.sync_state_changes();
    h.push_ids(&["local"]).unwrap();
    yield_now().await;

    pull_tx.send(conflicting_upstream()).unwrap();
    wait_for_state(&mut changes, |s| s.upstream_head.global == 1).await;
    yield_now().await;
    assert_eq!(*pushed.lock().unwrap(), [["local"], ["local"]]);

    assert_leader_stopped(&close(&h).await);
}

#[tokio::test]
async fn drains_after_a_pull_confirms_the_events_of_an_interrupted_push() {
    let (pull_tx, pull) = pull_from_queue();
    let mut options = HarnessOptions::new(interrupted_push(Pushed::default(), done()));
    options.pull = pull;
    let h = Harness::new(options);
    let mut changes = h.processor.sync_state_changes();
    let batch = h.push_ids(&["confirmed"]).unwrap();
    yield_now().await;

    pull_tx.send(advance(batch)).unwrap();
    wait_for_state(&mut changes, |s| s.upstream_head.global == 1).await;
    yield_now().await;

    close(&h).await.expect("nothing is left to push");
}

/// The session materializes a commit first. Every later call is the leader's and fails, after
/// `gate` lets it go.
fn failing_on_the_leader(gate: mpsc::Receiver<()>) -> Arc<Schema> {
    let table = TODOS.clone();
    let (calls, gate) = (AtomicUsize::new(0), Mutex::new(gate));
    Schema::builder()
        .table(TODOS.clone())
        .event(&TODO_CREATED, move |a, _| {
            if calls.fetch_add(1, Ordering::SeqCst) > 0 {
                let _ = gate.lock().unwrap().recv_timeout(WITHIN);
                return Err(MaterializeError::Other("the leader fails".into()));
            }
            Ok(table.insert([("id", a.id.into()), ("text", a.text.into())]))
        })
        .build()
}

struct RealLeader {
    store: Store,
    /// Gone once the store and each clone of the leader are dropped.
    databases: Weak<Mutex<LeaderDb>>,
    /// Lets the leader's materializer fail.
    fail: mpsc::Sender<()>,
    /// Done when `LiveStore` forwards the leader's cause to the store.
    forwarding: Deferred<()>,
    /// Holds that forward until done.
    forward: Deferred<()>,
}

async fn real_leader(on_sync_error: OnSyncError, store_id: &str) -> RealLeader {
    let (fail, gate) = mpsc::channel();
    let databases = Arc::new(Mutex::new(Weak::new()));
    let (forwarding, forward) = (Deferred::<()>::new(), Deferred::<()>::new());
    let inner = InMemoryAdapter {
        sync: Some(SyncOptions {
            on_sync_error,
            ..SyncOptions::default()
        }),
        on_leader: Some({
            let databases = databases.clone();
            Arc::new(move |leader| *databases.lock().unwrap() = Arc::downgrade(leader.db()))
        }),
        ..InMemoryAdapter::default()
    }
    .build();
    let adapter: Adapter = {
        let (forwarding, forward) = (forwarding.clone(), forward.clone());
        Arc::new(move |mut args: AdapterArgs| {
            let (shutdown, forwarding, forward) =
                (args.shutdown.clone(), forwarding.clone(), forward.clone());
            args.shutdown = shutdown_fn(move |exit: Result<(), StoreError>| {
                let (shutdown, forwarding, forward) =
                    (shutdown.clone(), forwarding.clone(), forward.clone());
                async move {
                    forwarding.done();
                    forward.wait().await;
                    shutdown(exit).await;
                }
            });
            inner(args)
        })
    };
    let store = create_store(StoreOptions::new(
        failing_on_the_leader(gate),
        adapter,
        store_id,
    ))
    .await
    .expect("store boots");
    let databases = databases.lock().unwrap().clone();
    RealLeader {
        store,
        databases,
        fail,
        forwarding,
        forward,
    }
}

async fn assert_let_go(databases: &Weak<Mutex<LeaderDb>>) {
    let began = Instant::now();
    while databases.strong_count() > 0 {
        assert!(
            began.elapsed() < WITHIN,
            "the leader's databases are still held"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lets_the_databases_go_when_a_shutdown_follows_the_leaders_stop() {
    let RealLeader {
        store,
        databases,
        fail,
        forwarding,
        forward,
    } = real_leader(OnSyncError::Shutdown, "stopped-then-shut").await;
    store
        .commit([common::session::todo_created("1", "one")])
        .unwrap();
    fail.send(()).unwrap();
    // The leader has stopped, and the store has not yet heard of it: the app's success exit is first.
    forwarding.wait().await;

    store.shutdown(None).await;
    forward.done();
    drop(store);

    assert_let_go(&databases).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lets_the_databases_go_when_the_leader_stops_during_the_drain() {
    let RealLeader {
        store,
        databases,
        fail,
        forward,
        ..
    } = real_leader(OnSyncError::Shutdown, "stops-while-shut").await;
    forward.done();
    store
        .commit([common::session::todo_created("1", "one")])
        .unwrap();

    let processor = store.sync_processor().clone();
    tokio::join!(store.shutdown(None), async {
        processor.await_drain_started().await;
        fail.send(()).unwrap();
    });
    drop((store, processor));

    assert_let_go(&databases).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lets_the_databases_go_when_a_stopped_leader_tells_no_one() {
    let RealLeader {
        store,
        databases,
        fail,
        ..
    } = real_leader(OnSyncError::Ignore, "stopped-and-ignored").await;
    store
        .commit([common::session::todo_created("1", "one")])
        .unwrap();
    fail.send(()).unwrap();

    store.shutdown(None).await;
    drop(store);

    assert_let_go(&databases).await;
}

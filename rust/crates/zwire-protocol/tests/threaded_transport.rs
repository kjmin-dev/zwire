//! Cross-thread and reentrant transport ordering and external source lifecycle regressions.
#![cfg(feature = "sync")]

use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use zwire_core::{SyncAtomOptions, SyncCleanupFn, SyncScope};
use zwire_protocol::{
    PatchOrigin, StatePatch, SyncExternalSource, ThreadSyncAdapter, WireCodec, WireError,
    WireValue, create_thread_sync_bridge, from_sync_external_source, register_sync_hydratable,
    sync_hydratable,
};

#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Vec<WireValue>>>);

impl ThreadSyncAdapter for Recorder {
    fn push(&self, patches: &[StatePatch]) {
        self.0
            .lock()
            .unwrap()
            .extend(patches.iter().map(|p| p.value.clone()));
    }

    fn subscribe(&self, _receive: Arc<dyn Fn(&[StatePatch]) + Send + Sync>) -> SyncCleanupFn {
        Box::new(|| {})
    }
}

#[test]
fn another_threads_newer_commit_survives_an_older_batch_flush() {
    let scope = SyncScope::new();
    let count = sync_hydratable(&scope, "n", 0_i64);
    let adapter = Recorder::default();
    let _bridge = create_thread_sync_bridge(&scope, adapter.clone());

    scope.batch(|| {
        scope.set(count, 1);
        thread::scope(|s| s.spawn(|| scope.set(count, 2)).join().unwrap());
    });

    assert_eq!(scope.get(count), 2);
    assert_eq!(adapter.0.lock().unwrap().last(), Some(&WireValue::Int(2)));
}

struct ReentrantValue {
    n: i64,
    during_encode: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl ReentrantValue {
    const fn plain(n: i64) -> Self {
        Self {
            n,
            during_encode: None,
        }
    }
}

impl PartialEq for ReentrantValue {
    fn eq(&self, other: &Self) -> bool {
        self.n == other.n
    }
}

impl WireCodec for ReentrantValue {
    fn to_wire(&self) -> WireValue {
        if let Some(callback) = &self.during_encode {
            callback();
        }
        WireValue::Int(self.n)
    }

    fn from_wire(wire: &WireValue) -> Result<Self, WireError> {
        i64::from_wire(wire).map(Self::plain)
    }
}

#[test]
fn codec_can_publish_a_newer_value_while_encoding_an_older_commit() {
    let scope = SyncScope::new();
    let value = sync_hydratable(&scope, "n", ReentrantValue::plain(0));
    let adapter = Recorder::default();
    let _bridge = create_thread_sync_bridge(&scope, adapter.clone());
    let weak = scope.downgrade();
    scope.set(
        value,
        ReentrantValue {
            n: 1,
            during_encode: Some(Arc::new(move || {
                weak.upgrade().unwrap().set(value, ReentrantValue::plain(2));
            })),
        },
    );
    assert_eq!(scope.get_arc(value).n, 2);
    assert_eq!(adapter.0.lock().unwrap().last(), Some(&WireValue::Int(2)));
}

#[derive(Default)]
struct Source {
    reads: AtomicUsize,
    listener: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

struct SourceHandle(Arc<Source>);

impl SyncExternalSource<i64> for SourceHandle {
    fn get_snapshot(&self) -> i64 {
        self.0.reads.fetch_add(1, Ordering::Relaxed);
        0
    }
    fn subscribe(&self, listener: Arc<dyn Fn() + Send + Sync>) -> SyncCleanupFn {
        *self.0.listener.lock().unwrap() = Some(listener);
        let source = Arc::clone(&self.0);
        Box::new(move || {
            source.listener.lock().unwrap().take();
        })
    }
}

#[test]
fn a_notification_captured_before_unsubscribe_cannot_poll_a_new_subscription() {
    let scope = SyncScope::new();
    let source = Arc::new(Source::default());
    let signal = from_sync_external_source(&scope, SourceHandle(Arc::clone(&source)));
    let first = scope.subscribe(signal, |_| {});
    let late = source.listener.lock().unwrap().clone().unwrap();
    drop(first);
    let _next = scope.subscribe(signal, |_| {});
    let before = source.reads.load(Ordering::Relaxed);
    late();
    assert_eq!(source.reads.load(Ordering::Relaxed), before);
}

type Deliver = Arc<dyn Fn(&[StatePatch]) + Send + Sync>;

#[derive(Clone, Default)]
struct Inbound(Arc<Mutex<Option<Deliver>>>);

impl Inbound {
    fn deliver(&self, value: i64) {
        let callback = self.0.lock().unwrap().clone().unwrap();
        callback(&[StatePatch::set(
            "n",
            WireValue::Int(value),
            PatchOrigin::Remote,
            format!("r{value}"),
        )]);
    }
}

impl ThreadSyncAdapter for Inbound {
    fn push(&self, _: &[StatePatch]) {
        panic!("remote update echoed");
    }
    fn subscribe(&self, callback: Deliver) -> SyncCleanupFn {
        *self.0.lock().unwrap() = Some(callback);
        let slot = Arc::clone(&self.0);
        Box::new(move || {
            slot.lock().unwrap().take();
        })
    }
}

#[test]
fn a_reentrant_remote_delivery_follows_the_transaction_being_applied() {
    let scope = SyncScope::new();
    let adapter = Inbound::default();
    let next = adapter.clone();
    let atom = scope.atom_with_eq(
        0_i64,
        SyncAtomOptions::new().equals(move |old, new| {
            if *old == 0 && *new == 1 {
                next.deliver(2);
            }
            old == new
        }),
    );
    register_sync_hydratable(&scope, atom, "n");
    let _bridge = create_thread_sync_bridge(&scope, adapter.clone());
    adapter.deliver(1);
    assert_eq!(scope.get(atom), 2);
}

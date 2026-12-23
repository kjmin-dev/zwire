//! An unwatched computed is found current by comparing one scope-wide counter. Whatever can
//! change its value has to move that counter, or be polled on every read.

use core::any::Any;
use core::cell::{Cell, RefCell};
use std::rc::Rc;

use zwire_core::internal::{
    AnyVal, LayerIntentRecord, create_external_signal, emit_external, get_committed_val,
    get_effective_val_and_ver, is_watching, propagate_external, push_layer_intent,
    recompute_atom_effective_value, register_keyed_atom, restore_atom_snapshot,
    strip_layer_intents, update_external_silent,
};
use zwire_core::{Atom, Computed, NodeId, Scope, Signal};

/// An external source that only tells the scope about changes while it is watched.
fn external(scope: &Scope, cell: &Rc<Cell<i64>>) -> Computed<i64> {
    let id: Rc<Cell<Option<NodeId>>> = Rc::default();
    let (poll_id, source) = (Rc::clone(&id), Rc::clone(cell));
    let poll = move |sc: &Scope| {
        update_external_silent(sc, poll_id.get().expect("created"), source.get());
    };
    let (weak, watch_id, watch_source) = (scope.downgrade(), Rc::clone(&id), Rc::clone(cell));
    let on_watched = move || {
        let sc = weak.upgrade()?;
        update_external_silent(&sc, watch_id.get()?, watch_source.get());
        None
    };
    let eq: Rc<dyn Fn(&i64, &i64) -> bool> = Rc::new(|a, b| a == b);
    let sig = create_external_signal(
        scope,
        cell.get(),
        Some(eq),
        Rc::new(poll),
        Some(Rc::new(on_watched)),
        None,
    );
    id.set(Some(sig.id()));
    sig
}

fn read(scope: &Scope, reader: Computed<String>, runs: &Cell<u32>) -> String {
    let first = scope.get(reader);
    // The second read walks, the third relies on the counter, and neither runs anything.
    let before = runs.get();
    assert_eq!(scope.get(reader), first);
    assert_eq!(scope.get(reader), first);
    assert_eq!(runs.get(), before, "nothing changed in between");
    first
}

#[test]
fn every_way_to_change_an_atom_reaches_an_unwatched_reader() {
    let scope = Scope::new();
    let other = scope.atom(0i64);
    let num = scope.atom(1i64);
    let text = scope.atom(String::from("a"));
    let gone = scope.atom(7i64);
    let gone_mid = scope.computed(move |cx| cx.get(num).min(0) + 8);
    let runs = Rc::new(Cell::new(0));
    let count = Rc::clone(&runs);
    let reader = scope.computed(move |cx| {
        count.update(|n| n + 1);
        format!(
            "{} {} {} {} {}",
            cx.get(other),
            cx.get(num),
            cx.get(text),
            cx.try_get(gone).unwrap_or(-1),
            cx.try_get(gone_mid).unwrap_or(-1)
        )
    });
    let read = || read(&scope, reader, &runs);
    assert_eq!(read(), "0 1 a 7 8");

    scope.set(num, 2);
    assert_eq!(read(), "0 2 a 7 8");
    scope.set(text, String::from("b"));
    assert_eq!(read(), "0 2 b 7 8");
    scope.update(num, |n| n + 1);
    assert_eq!(read(), "0 3 b 7 8");

    let layered: [(NodeId, AnyVal, &str); 2] = [
        (num.id(), Rc::new(30i64), "0 30 b 7 8"),
        (text.id(), Rc::new(String::from("up")), "0 3 up 7 8"),
    ];
    for (id, up, layered) in layered {
        let base = get_committed_val(&scope, id).unwrap();
        let (eff, ver) = get_effective_val_and_ver(&scope, id).unwrap();
        let push = |layer_seq| {
            let up = Rc::clone(&up);
            let updater = Rc::new(move |_: &dyn Any| Rc::clone(&up));
            push_layer_intent(&scope, id, LayerIntentRecord { layer_seq, updater }).unwrap();
        };
        push(1);
        assert_eq!(read(), layered);
        strip_layer_intents(&scope, id, 1);
        recompute_atom_effective_value(&scope, id).unwrap();
        assert_eq!(read(), "0 3 b 7 8");
        push(2);
        assert_eq!(read(), layered);
        strip_layer_intents(&scope, id, 2);
        restore_atom_snapshot(&scope, id, base, 0, &eff, ver);
        assert_eq!(read(), "0 3 b 7 8");
    }

    let (base, ver) = get_effective_val_and_ver(&scope, num.id()).unwrap();
    scope.set(num, 4);
    assert_eq!(read(), "0 4 b 7 8");
    restore_atom_snapshot(&scope, num.id(), Rc::clone(&base), ver, &base, ver);
    assert_eq!(read(), "0 3 b 7 8");

    zwire_core::internal::buffer_hydrated_value(&scope, "k".into(), Rc::new(5i64));
    register_keyed_atom(&scope, "k", num.id());
    assert_eq!(read(), "0 5 b 7 8");

    scope.dispose(gone);
    assert_eq!(read(), "0 5 b -1 8");
    scope.dispose(gone_mid);
    assert_eq!(read(), "0 5 b -1 -1");
    // The freed slots are reused by nodes the reader does not know.
    let _ = (scope.atom(100i64), scope.computed(|_| 100i64));
    assert_eq!(read(), "0 5 b -1 -1");
}

#[test]
fn an_unwatched_reader_of_an_external_source_always_polls() {
    let scope = Scope::new();
    let cell = Rc::new(Cell::new(1));
    let source = external(&scope, &cell);
    let other = scope.atom(10i64);
    let mid = scope.computed(move |cx| cx.get(source) + cx.get(other));
    let top = scope.computed(move |cx| cx.get(mid) + cx.get(other));
    for v in 1..6 {
        cell.set(v);
        assert_eq!((scope.get(top), scope.get(top)), (v + 20, v + 20));
    }
}

/// `mid` starts to read the source without changing its value, so `top` does not run again. It
/// has to notice all the same that it now reaches the source.
#[test]
fn a_reader_that_did_not_run_notices_an_external_source_below_it() {
    // With both watched, the walk over `mid` meets a `leaf` that has already run.
    for (watch_leaf, watch_mid) in [(false, false), (false, true), (true, true)] {
        let scope = Scope::new();
        let cell = Rc::new(Cell::new(5));
        let source = external(&scope, &cell);
        let (use_source, other) = (scope.atom(false), scope.atom(0i64));
        let leaf = scope.computed(move |cx| {
            if cx.get(use_source) {
                cx.get(source)
            } else {
                5
            }
        });
        let mid = scope.computed(move |cx| cx.get(leaf) + cx.get(other));
        let top = scope.computed(move |cx| cx.get(mid) + cx.get(other));
        let top_runs = Rc::new(Cell::new(0));
        let leaf_guard = watch_leaf.then(|| scope.subscribe(leaf, |_| {}));
        let mid_guard = watch_mid.then(|| scope.subscribe(mid, |_| {}));
        let count = Rc::clone(&top_runs);
        let above = scope.computed(move |cx| {
            count.update(|n| n + 1);
            cx.get(top) + cx.get(other)
        });
        assert_eq!(scope.get(above), 5);

        scope.set(use_source, true);
        assert_eq!((scope.get(above), scope.get(above)), (5, 5));
        assert_eq!(top_runs.get(), 1);

        // While `mid` is watched the source announces itself. From here on it does not.
        drop((leaf_guard, mid_guard));
        assert!(!is_watching(&scope, source.id()));
        cell.set(6);
        assert_eq!(scope.get(above), 6, "{watch_leaf} {watch_mid}");
    }
}

struct Rng(u64);

impl Rng {
    const fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 20) % n as u64) as usize
    }
}

enum Kind {
    Atom(Atom<i64>, i64),
    External(NodeId, Rc<Cell<i64>>),
    /// Reads a dependency only if the sum of those before it is not a multiple of three.
    Computed(Vec<usize>),
    Disposed,
}

fn expected(nodes: &[Kind], at: usize) -> i64 {
    match &nodes[at] {
        Kind::Atom(_, v) => *v,
        Kind::External(_, v) => v.get(),
        Kind::Computed(deps) => fold(deps.iter().map(|&d| move || expected(nodes, d))),
        Kind::Disposed => -1,
    }
}

fn fold(deps: impl Iterator<Item = impl FnOnce() -> i64>) -> i64 {
    let mut sum = 1;
    for dep in deps {
        if sum % 3 != 0 {
            sum += dep();
        }
    }
    sum % 5
}

#[test]
fn random_graphs_agree_with_a_model() {
    for seed in 1..=150u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let scope = Scope::new();
        let mut nodes: Vec<Kind> = Vec::new();
        let mut signals: Vec<Signal<i64>> = Vec::new();
        let mut subs = Vec::new();
        let seen = Rc::new(RefCell::new(Vec::new()));
        for step in 0..250 {
            let at = rng.below(nodes.len().max(1));
            let v = i64::try_from(rng.below(4)).unwrap();
            match rng.below(20) {
                _ if nodes.len() < 3 => {
                    let atom = scope.atom(v);
                    signals.push(atom.as_signal());
                    nodes.push(Kind::Atom(atom, v));
                }
                0 => {
                    let cell = Rc::new(Cell::new(v));
                    let sig = external(&scope, &cell);
                    signals.push(sig.as_signal());
                    nodes.push(Kind::External(sig.id(), cell));
                }
                1..=4 if nodes.len() < 60 => {
                    let deps: Vec<_> = (0..=rng.below(4)).map(|_| rng.below(nodes.len())).collect();
                    let sigs: Vec<_> = deps.iter().map(|&d| signals[d]).collect();
                    let sig = scope.computed(move |cx| {
                        fold(sigs.iter().map(|&s| move || cx.try_get(s).unwrap_or(-1)))
                    });
                    signals.push(sig.as_signal());
                    nodes.push(Kind::Computed(deps));
                }
                5..=9 => match &mut nodes[at] {
                    Kind::Atom(atom, model) => {
                        *model = v;
                        scope.set(*atom, v);
                    }
                    Kind::External(id, cell) => {
                        cell.set(v);
                        if is_watching(&scope, *id) {
                            emit_external(&scope, *id, v);
                        } else if v == 0 {
                            propagate_external(&scope, *id);
                        }
                    }
                    _ => {}
                },
                10 if step % 3 == 0 => {
                    scope.dispose(signals[at]);
                    nodes[at] = Kind::Disposed;
                }
                11 | 12 => {
                    let seen = Rc::clone(&seen);
                    subs.push(scope.subscribe(signals[at], move |v| seen.borrow_mut().push(*v)));
                }
                13 | 14 if !subs.is_empty() => drop(subs.swap_remove(at % subs.len())),
                _ => {}
            }
            for _ in 0..2 {
                let at = rng.below(nodes.len());
                let got = scope.try_get(signals[at]).unwrap_or(-1);
                assert_eq!(
                    got,
                    expected(&nodes, at),
                    "seed {seed} step {step} node {at}"
                );
            }
        }
    }
}

#[cfg(feature = "sync")]
mod sync {
    use core::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
    use std::sync::Arc;
    use std::thread;

    use zwire_core::internal::sync_publish_external_versioned;
    use zwire_core::{SyncAtom, SyncScope};

    /// Like the local [`super::external`]: silent unless somebody watches.
    fn external(scope: &SyncScope, cell: &Arc<AtomicI64>) -> SyncAtom<i64> {
        let atom = scope.atom(cell.load(Ordering::Relaxed));
        let (weak, source) = (scope.downgrade(), Arc::clone(cell));
        let (gate, polls) = (AtomicU64::new(0), AtomicU64::new(0));
        scope.set_external_poller(atom, move || {
            if let Some(scope) = weak.upgrade() {
                let poll = polls.fetch_add(1, Ordering::Relaxed) + 1;
                let value = source.load(Ordering::Relaxed);
                sync_publish_external_versioned(&scope, atom, &gate, poll, value, true);
            }
        });
        atom
    }

    #[test]
    fn every_way_to_change_an_atom_reaches_an_unwatched_reader() {
        let scope = SyncScope::new();
        let (other, num) = (scope.atom(0i64), scope.atom(1i64));
        let text = scope.atom(String::from("a"));
        let gone = scope.atom(7i64);
        let gone_mid = scope.computed(move |cx| cx.get(num).min(0) + 8);
        let late = scope.atom(0i64);
        let runs = Arc::new(AtomicU64::new(0));
        let count = Arc::clone(&runs);
        let reader = scope.computed(move |cx| {
            count.fetch_add(1, Ordering::Relaxed);
            let gone = (cx.try_get(gone), cx.try_get(gone_mid));
            let gone = (gone.0.unwrap_or(-1), gone.1.unwrap_or(-1));
            let (other, num, late) = (cx.get(other), cx.get(num), cx.get(late));
            format!(
                "{other} {num} {} {} {} {late}",
                cx.get(text),
                gone.0,
                gone.1
            )
        });
        let read = || {
            let first = scope.get(reader);
            let before = runs.load(Ordering::Relaxed);
            assert_eq!(
                (scope.get(reader), scope.get(reader)),
                (first.clone(), first.clone())
            );
            assert_eq!(runs.load(Ordering::Relaxed), before);
            first
        };
        assert_eq!(read(), "0 1 a 7 8 0");
        scope.set(num, 2);
        assert_eq!(read(), "0 2 a 7 8 0");
        scope.set(text, String::from("b"));
        assert_eq!(read(), "0 2 b 7 8 0");
        scope.update(num, |n| n + 1);
        assert_eq!(read(), "0 3 b 7 8 0");
        scope.dispose(gone);
        assert_eq!(read(), "0 3 b -1 8 0");
        scope.dispose(gone_mid);
        assert_eq!(read(), "0 3 b -1 -1 0");

        // An atom can get its source after it has been read.
        let (weak, gate) = (scope.downgrade(), AtomicU64::new(0));
        scope.set_external_poller(late, move || {
            let scope = weak.upgrade().unwrap();
            sync_publish_external_versioned(&scope, late, &gate, 1, 5, true);
        });
        assert_eq!(read(), "0 3 b -1 -1 5");
    }

    #[test]
    fn a_reader_that_did_not_run_notices_an_external_source_below_it() {
        for (watch_leaf, watch_mid) in [(false, false), (false, true), (true, true)] {
            let scope = SyncScope::new();
            let cell = Arc::new(AtomicI64::new(5));
            let source = external(&scope, &cell);
            let (use_source, other) = (scope.atom(false), scope.atom(0i64));
            let leaf = scope.computed(move |cx| {
                if cx.get(use_source) {
                    cx.get(source)
                } else {
                    5
                }
            });
            let mid = scope.computed(move |cx| cx.get(leaf) + cx.get(other));
            let top = scope.computed(move |cx| cx.get(mid) + cx.get(other));
            let guards = (
                watch_leaf.then(|| scope.subscribe(leaf, |_| {})),
                watch_mid.then(|| scope.subscribe(mid, |_| {})),
            );
            assert_eq!(scope.get(top), 5);
            scope.set(use_source, true);
            assert_eq!((scope.get(top), scope.get(top)), (5, 5));
            drop(guards);
            cell.store(6, Ordering::Relaxed);
            assert_eq!(scope.get(top), 6, "{watch_leaf} {watch_mid}");
        }
    }

    /// Two halves of a diamond never disagree, and once the writers are done every reader sees
    /// the last value.
    #[test]
    fn unwatched_readers_agree_while_others_write() {
        for _ in 0..20 {
            let scope = SyncScope::new();
            let (a, b) = (scope.atom(0i64), scope.atom(0i64));
            let sum = scope.computed(move |cx| cx.get(a) + cx.get(b));
            let mut top = scope.computed(move |cx| (cx.get(sum), cx.get(a) + cx.get(b)));
            for _ in 0..6 {
                let below = top;
                let left = scope.computed(move |cx| cx.get(below).0);
                let right = scope.computed(move |cx| cx.get(below).1);
                top = scope.computed(move |cx| (cx.get(left), cx.get(right)));
            }
            let done = AtomicBool::new(false);
            thread::scope(|threads| {
                let writers: Vec<_> = [a, b]
                    .map(|atom| {
                        let scope = &scope;
                        threads.spawn(move || (1..=200).for_each(|v| scope.set(atom, v)))
                    })
                    .into();
                for _ in 0..3 {
                    threads.spawn(|| {
                        let mut last = 0;
                        while !done.load(Ordering::Acquire) {
                            let (left, right) = scope.get(top);
                            assert_eq!(left, right);
                            assert!(left >= last, "a reader never goes back");
                            last = left;
                            // Watching and letting go moves the nodes between both ways to
                            // stay current.
                            if last % 16 == 0 {
                                drop(scope.subscribe(top, |_| {}));
                            }
                        }
                    });
                }
                for writer in writers {
                    writer.join().unwrap();
                }
                assert_eq!(scope.get(top), (400, 400));
                done.store(true, Ordering::Release);
            });
            assert_eq!(scope.get(top), (400, 400));
        }
    }
}

/// A computed that is known to be current without a look at its atoms must not hide them from the
/// evaluation that reads it: another thread may write one of them before the next read.
#[cfg(feature = "sync")]
#[test]
fn an_evaluation_never_mixes_values_from_before_and_after_a_write() {
    use core::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use zwire_core::SyncScope;

    for depth in 0..3 {
        for reads_before in 0..3 {
            let scope = SyncScope::new();
            let root = scope.atom(1i64);
            let mut left = scope.computed(move |cx| cx.get(root) * 2);
            let mut right = scope.computed(move |cx| cx.get(root) * 3);
            for _ in 0..depth {
                let (l, r) = (left, right);
                left = scope.computed(move |cx| cx.get(l));
                right = scope.computed(move |cx| cx.get(r));
            }
            let armed = Arc::new(AtomicBool::new(false));
            let (writer, write_now) = (scope.clone(), Arc::clone(&armed));
            let join = scope.computed(move |cx| {
                let l = cx.get(left);
                if write_now.swap(false, Ordering::SeqCst) {
                    std::thread::scope(|s| {
                        s.spawn(|| writer.update(root, |v| v + 1));
                    });
                }
                let r = cx.get(right);
                assert_eq!(l * 3, r * 2, "read two states at once");
                l + r
            });
            for round in 1..4 {
                for _ in 0..reads_before {
                    let _ = (scope.get(left), scope.get(right));
                }
                armed.store(true, Ordering::SeqCst);
                scope.update(root, |v| v + 1);
                for _ in 0..reads_before {
                    let _ = (scope.get(left), scope.get(right));
                }
                assert_eq!(scope.get(join), (1 + 2 * round) * 5);
            }
        }
    }
}

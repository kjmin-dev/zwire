use alloc::boxed::Box;
use alloc::collections::{BTreeMap, VecDeque};
use alloc::rc::{Rc, Weak};
use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use core::cell::RefCell;
use core::mem::DropGuard;

use crate::flags::{
    F_ATOM_EXT, F_ATOM_INIT, F_CHECK_MASK, F_COMP_INIT, F_DIRTY, F_DISPOSED, F_ERROR, F_EXTERNAL,
    F_HAS_HOOKS, F_HAS_VALUE, F_IS_ATOM, F_IS_COMPUTED, F_IS_EFFECT, F_PENDING, F_QUEUED,
    F_RECURSED_CHECK, F_UNWATCHED, F_USER_EFFECT, F_WATCHING,
};
use crate::internal::{
    AnyVal, AtomExt, DraftInterceptor, LayerIntentRecord, ScopeInstrumentation, WriteCaptureFn,
};
use crate::panics::{CallbackPanics, run_contained};
use crate::teardown::{Teardowns, is_sweep_due, sweep};
use crate::types::{
    Atom, AtomOptions, CleanupFn, Computed, ComputedOptions, CoreError, ErrorSource, GraphNodeInfo,
    GraphNodeKind, GraphNodeState, HookGuard, NodeId, OwnerId, ScopeMode, Signal, Subscription,
    TypedEqFn, UnwatchedCallback, WatchOptions, WatchedCallback,
};

const NONE: u32 = u32::MAX;

#[derive(Clone)]
enum ValSlot {
    I64(i64),
    U64(u64),
    F64(f64),
    I32(i32),
    U32(u32),
    Usize(usize),
    Bool(bool),
    Unit,
    Boxed(AnyVal),
}

impl ValSlot {
    #[inline]
    fn from_value<T: 'static>(value: T) -> Self {
        let tid = core::any::TypeId::of::<T>();
        let any: &dyn Any = &value;
        if tid == core::any::TypeId::of::<i64>() {
            Self::I64(*any.downcast_ref::<i64>().expect("i64"))
        } else if tid == core::any::TypeId::of::<u64>() {
            Self::U64(*any.downcast_ref::<u64>().expect("u64"))
        } else if tid == core::any::TypeId::of::<f64>() {
            Self::F64(*any.downcast_ref::<f64>().expect("f64"))
        } else if tid == core::any::TypeId::of::<i32>() {
            Self::I32(*any.downcast_ref::<i32>().expect("i32"))
        } else if tid == core::any::TypeId::of::<u32>() {
            Self::U32(*any.downcast_ref::<u32>().expect("u32"))
        } else if tid == core::any::TypeId::of::<usize>() {
            Self::Usize(*any.downcast_ref::<usize>().expect("usize"))
        } else if tid == core::any::TypeId::of::<bool>() {
            Self::Bool(*any.downcast_ref::<bool>().expect("bool"))
        } else if tid == core::any::TypeId::of::<()>() {
            Self::Unit
        } else {
            Self::Boxed(Rc::new(value))
        }
    }

    #[inline]
    fn from_any(val: AnyVal) -> Self {
        if let Some(&v) = val.downcast_ref::<i64>() {
            Self::I64(v)
        } else if let Some(&v) = val.downcast_ref::<u64>() {
            Self::U64(v)
        } else if let Some(&v) = val.downcast_ref::<f64>() {
            Self::F64(v)
        } else if let Some(&v) = val.downcast_ref::<i32>() {
            Self::I32(v)
        } else if let Some(&v) = val.downcast_ref::<u32>() {
            Self::U32(v)
        } else if let Some(&v) = val.downcast_ref::<usize>() {
            Self::Usize(v)
        } else if let Some(&v) = val.downcast_ref::<bool>() {
            Self::Bool(v)
        } else if val.is::<()>() {
            Self::Unit
        } else {
            Self::Boxed(val)
        }
    }

    #[inline]
    fn is_scalar_type<T: 'static>() -> bool {
        let tid = core::any::TypeId::of::<T>();
        tid == core::any::TypeId::of::<i64>()
            || tid == core::any::TypeId::of::<u64>()
            || tid == core::any::TypeId::of::<f64>()
            || tid == core::any::TypeId::of::<i32>()
            || tid == core::any::TypeId::of::<u32>()
            || tid == core::any::TypeId::of::<usize>()
            || tid == core::any::TypeId::of::<bool>()
            || tid == core::any::TypeId::of::<()>()
    }

    #[inline]
    fn as_any(&self) -> &dyn Any {
        match self {
            Self::I64(v) => v,
            Self::U64(v) => v,
            Self::F64(v) => v,
            Self::I32(v) => v,
            Self::U32(v) => v,
            Self::Usize(v) => v,
            Self::Bool(v) => v,
            Self::Unit => &(),
            Self::Boxed(v) => &**v,
        }
    }

    #[inline]
    fn to_any_val(&self) -> AnyVal {
        match self {
            Self::I64(v) => Rc::new(*v),
            Self::U64(v) => Rc::new(*v),
            Self::F64(v) => Rc::new(*v),
            Self::I32(v) => Rc::new(*v),
            Self::U32(v) => Rc::new(*v),
            Self::Usize(v) => Rc::new(*v),
            Self::Bool(v) => Rc::new(*v),
            Self::Unit => Rc::new(()),
            Self::Boxed(v) => Rc::clone(v),
        }
    }

    #[inline]
    fn into_rc<T: 'static>(self) -> Result<Rc<T>, CoreError> {
        match self {
            Self::Boxed(v) => v.downcast::<T>().map_err(|_| CoreError::TypeMismatch),
            other => other
                .to_any_val()
                .downcast::<T>()
                .map_err(|_| CoreError::TypeMismatch),
        }
    }

    #[inline]
    fn downcast_ref<T: 'static>(&self) -> Option<&T> {
        self.as_any().downcast_ref::<T>()
    }

    #[inline]
    fn type_id(&self) -> core::any::TypeId {
        match self {
            Self::I64(_) => core::any::TypeId::of::<i64>(),
            Self::U64(_) => core::any::TypeId::of::<u64>(),
            Self::F64(_) => core::any::TypeId::of::<f64>(),
            Self::I32(_) => core::any::TypeId::of::<i32>(),
            Self::U32(_) => core::any::TypeId::of::<u32>(),
            Self::Usize(_) => core::any::TypeId::of::<usize>(),
            Self::Bool(_) => core::any::TypeId::of::<bool>(),
            Self::Unit => core::any::TypeId::of::<()>(),
            Self::Boxed(v) => (**v).type_id(),
        }
    }

    #[inline]
    fn scalar_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::I64(a), Self::I64(b)) => a == b,
            (Self::U64(a), Self::U64(b)) => a == b,
            (Self::F64(a), Self::F64(b)) => a == b,
            (Self::I32(a), Self::I32(b)) => a == b,
            (Self::U32(a), Self::U32(b)) => a == b,
            (Self::Usize(a), Self::Usize(b)) => a == b,
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Unit, Self::Unit) => true,
            _ => false,
        }
    }
}

enum IntentSnapshot {
    Inline {
        buf: [Option<LayerIntentRecord>; 4],
        len: usize,
    },
    Heap(Vec<LayerIntentRecord>),
}

impl IntentSnapshot {
    #[inline]
    fn from_slice(src: &[LayerIntentRecord]) -> Self {
        if src.len() <= 4 {
            let mut buf: [Option<LayerIntentRecord>; 4] = [None, None, None, None];
            for (dst, item) in buf.iter_mut().zip(src.iter()) {
                *dst = Some(item.clone());
            }
            Self::Inline {
                buf,
                len: src.len(),
            }
        } else {
            Self::Heap(src.to_vec())
        }
    }

    #[inline]
    const fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => *len,
            Self::Heap(v) => v.len(),
        }
    }

    #[inline]
    fn fold(&self, init: AnyVal) -> AnyVal {
        match self {
            Self::Inline { buf, len } => {
                let mut acc = init;
                for rec in buf[..*len].iter().flatten() {
                    acc = (rec.updater)(&*acc);
                }
                acc
            }
            Self::Heap(v) => v.iter().fold(init, |prev, rec| (rec.updater)(&*prev)),
        }
    }

    #[inline]
    fn matches_updaters(&self, current: &[LayerIntentRecord]) -> bool {
        if self.len() != current.len() {
            return false;
        }
        match self {
            Self::Inline { buf, len } => buf[..*len].iter().zip(current.iter()).all(|(a, b)| {
                a.as_ref()
                    .is_some_and(|r| Rc::ptr_eq(&r.updater, &b.updater))
            }),
            Self::Heap(v) => v
                .iter()
                .zip(current.iter())
                .all(|(a, b)| Rc::ptr_eq(&a.updater, &b.updater)),
        }
    }
}

#[derive(Clone)]
enum EqFn {
    PureScalar,
    Static(fn(&dyn Any, &dyn Any) -> bool),
    Custom(Rc<dyn Fn(&dyn Any, &dyn Any) -> bool>),
}
type ErasedComputeFn = Rc<dyn Fn(&EvalContext<'_>, Option<&dyn Any>) -> ValSlot>;
type ErasedEffectFn = Rc<dyn Fn(&dyn Any)>;
type ExternalPollFn = Rc<dyn Fn(&Scope)>;

struct Link {
    dep_idx: u32,
    dep_gen: u32,
    sub_idx: u32,
    sub_gen: u32,
    ver: u64,
    prev_dep: u32,
    next_dep: u32,
    prev_sub: u32,
    next_sub: u32,
}

impl Link {
    #[inline]
    const fn dep_id(&self, scope_id: usize) -> NodeId {
        NodeId {
            scope_id,
            index: self.dep_idx,
            generation: self.dep_gen,
        }
    }

    #[inline]
    const fn sub_id(&self, scope_id: usize) -> NodeId {
        NodeId {
            scope_id,
            index: self.sub_idx,
            generation: self.sub_gen,
        }
    }

    #[inline]
    const fn dep_matches(&self, id: NodeId) -> bool {
        self.dep_idx == id.index && self.dep_gen == id.generation
    }
}

struct HookEntry {
    watched: Vec<(u64, WatchedCallback)>,
    unwatched: Vec<(u64, UnwatchedCallback)>,
    cleanups: Vec<CleanupFn>,
}

/// Removes a layer's intents. Drop them outside the borrow: updaters own user captures.
fn take_layer(intents: &mut Vec<LayerIntentRecord>, layer_seq: u64) -> Vec<LayerIntentRecord> {
    intents
        .extract_if(.., |rec| rec.layer_seq == layer_seq)
        .collect()
}

struct AtomData {
    val: ValSlot,
    eq: EqFn,
    base_ver: u64,
    ext: Option<Box<AtomExt>>,
    external_poll: Option<ExternalPollFn>,
}

impl AtomData {
    /// Detaches an extension slot that is no longer needed. Drop it outside the borrow: it can
    /// hold the last reference to a replaced base value.
    #[inline]
    #[must_use = "drop the slot after releasing the borrow"]
    fn maybe_prune_ext(&mut self) -> Option<Box<AtomExt>> {
        self.ext
            .take_if(|ext| ext.intents.is_empty() && ext.key.is_none())
    }
}

struct ComputedData {
    val: Option<ValSlot>,
    eq: EqFn,
    compute_fn: ErasedComputeFn,
    deps: u32,
    cursor: u32,
    cycle: u64,
    root_dep: Option<NodeId>,
    root_ver: u64,
    root_epoch: u64,
}

struct EffectData {
    listener: Option<ErasedEffectFn>,
    dep_link: u32,
    next_queued: u32,
}

enum NodeKind {
    Atom(AtomData),
    Computed(ComputedData),
    Effect(EffectData),
}

struct Node {
    flags: u16,
    version: u64,
    mark: u64,
    subs_head: u32,
    subs_tail: u32,
    kind: NodeKind,
}

struct NodeSlot {
    generation: u32,
    node: Option<Node>,
}

struct InstEntry {
    token: u64,
    hooks: ScopeInstrumentation,
}

enum Teardown {
    Call(CleanupFn),
    Child(WeakScope),
}

impl Teardown {
    fn run(self) {
        match self {
            Self::Call(cleanup) => cleanup(),
            Self::Child(child) => {
                if let Some(child) = child.upgrade() {
                    child.dispose_scope();
                }
            }
        }
    }
}

struct OwnerNode {
    /// Parent owner and the key of this owner in its `children`.
    parent: Option<(OwnerId, u32)>,
    children: Teardowns<OwnerId>,
    nodes: Vec<NodeId>,
    subs: Vec<Subscription>,
    cleanups: Vec<CleanupFn>,
    disposed: bool,
}

struct OwnerSlot {
    generation: u32,
    owner: Option<OwnerNode>,
}

pub(crate) struct ScopeInner {
    scope_id: usize,
    mode: ScopeMode,
    disposed: bool,
    batch_depth: i32,
    /// Bridge whose patch is being applied, or 0.
    change_origin: usize,
    cycle: u64,
    next_token: u64,
    active_sub: Option<NodeId>,
    computed_disposals: u64,
    drain_phase: u8, // 0 = pull, 1 = flush_hook, 2 = effect
    hydrating: bool,
    nodes: Vec<NodeSlot>,
    free_nodes: Vec<u32>,
    links: Vec<Option<Link>>,
    free_links: Vec<u32>,
    owners: Vec<OwnerSlot>,
    free_owners: Vec<u32>,
    stk: Vec<u32>,
    check_stk: Vec<u32>,
    qh: Option<NodeId>,
    qt: Option<NodeId>,
    hooks: BTreeMap<NodeId, HookEntry>,
    draft: Option<Rc<dyn DraftInterceptor>>,
    flush_hooks: VecDeque<(u64, Rc<dyn Fn()>)>,
    keyed: BTreeMap<String, NodeId>,
    keyed_rev: BTreeMap<NodeId, String>,
    labels: BTreeMap<NodeId, String>,
    hydrated: BTreeMap<String, AnyVal>,
    write_captures: Vec<(u64, WriteCaptureFn)>,
    inst_entries: Vec<InstEntry>,
    extensions: Option<BTreeMap<core::any::TypeId, AnyVal>>,
    teardowns: Teardowns<Teardown>,
    /// Parent scope and the key of this scope in its `teardowns`.
    parent: Option<(WeakScope, u32)>,
    scheduler: Option<Rc<dyn Fn(Box<dyn FnOnce()>)>>,
    sched_pending: bool,
}

impl ScopeInner {
    fn new(mode: ScopeMode) -> Self {
        Self {
            scope_id: crate::types::next_scope_id(),
            mode,
            disposed: false,
            change_origin: 0,
            batch_depth: if mode == ScopeMode::Ssr {
                -(1 << 29)
            } else {
                0
            },
            cycle: 0,
            next_token: 0,
            active_sub: None,
            computed_disposals: 0,
            drain_phase: 2,
            hydrating: false,
            nodes: Vec::new(),
            free_nodes: Vec::new(),
            links: Vec::new(),
            free_links: Vec::new(),
            owners: Vec::new(),
            free_owners: Vec::new(),
            stk: Vec::new(),
            check_stk: Vec::new(),
            qh: None,
            qt: None,
            hooks: BTreeMap::new(),
            draft: None,
            flush_hooks: VecDeque::new(),
            keyed: BTreeMap::new(),
            keyed_rev: BTreeMap::new(),
            labels: BTreeMap::new(),
            hydrated: BTreeMap::new(),
            write_captures: Vec::new(),
            inst_entries: Vec::new(),
            extensions: None,
            teardowns: Teardowns::default(),
            parent: None,
            scheduler: None,
            sched_pending: false,
        }
    }

    #[inline]
    fn owner(&self, id: OwnerId) -> Option<&OwnerNode> {
        let slot = self.owners.get(id.index as usize)?;
        if id.scope_id == self.scope_id && slot.generation == id.generation {
            slot.owner.as_ref()
        } else {
            None
        }
    }

    #[inline]
    fn owner_mut(&mut self, id: OwnerId) -> Option<&mut OwnerNode> {
        let slot = self.owners.get_mut(id.index as usize)?;
        if id.scope_id == self.scope_id && slot.generation == id.generation {
            slot.owner.as_mut()
        } else {
            None
        }
    }

    fn alloc_owner_node(&mut self, owner: OwnerNode) -> OwnerId {
        if let Some(index) = self.free_owners.pop() {
            let slot = &mut self.owners[index as usize];
            slot.owner = Some(owner);
            OwnerId {
                scope_id: self.scope_id,
                index,
                generation: slot.generation,
            }
        } else {
            let index = self.owners.len() as u32;
            self.owners.push(OwnerSlot {
                generation: 1,
                owner: Some(owner),
            });
            OwnerId {
                scope_id: self.scope_id,
                index,
                generation: 1,
            }
        }
    }

    #[inline]
    const fn alloc_token(&mut self) -> u64 {
        self.next_token += 1;
        self.next_token
    }

    #[inline]
    fn node(&self, id: NodeId) -> Option<&Node> {
        let slot = self.nodes.get(id.index as usize)?;
        if id.scope_id == self.scope_id && slot.generation == id.generation {
            slot.node.as_ref()
        } else {
            None
        }
    }

    #[inline]
    fn node_mut(&mut self, id: NodeId) -> Option<&mut Node> {
        let slot = self.nodes.get_mut(id.index as usize)?;
        if id.scope_id == self.scope_id && slot.generation == id.generation {
            slot.node.as_mut()
        } else {
            None
        }
    }

    fn alloc_node(&mut self, node: Node) -> NodeId {
        if let Some(index) = self.free_nodes.pop() {
            let slot = &mut self.nodes[index as usize];
            slot.node = Some(node);
            NodeId {
                scope_id: self.scope_id,
                index,
                generation: slot.generation,
            }
        } else {
            let index = self.nodes.len() as u32;
            self.nodes.push(NodeSlot {
                generation: 1,
                node: Some(node),
            });
            NodeId {
                scope_id: self.scope_id,
                index,
                generation: 1,
            }
        }
    }

    /// Frees a node's slot. Drop the node after releasing the borrow.
    #[inline]
    #[must_use = "drop the node after releasing the borrow"]
    fn retire_node(&mut self, id: NodeId) -> Option<Node> {
        let slot = &mut self.nodes[id.index as usize];
        let retired = slot.node.take();
        slot.generation = slot.generation.wrapping_add(1).max(1);
        self.free_nodes.push(id.index);
        retired
    }

    /// Ends a subscription: releases its link and its node. The flush queue is linked through the
    /// nodes, so the drain retires a queued one.
    #[inline]
    #[must_use = "drop the node after releasing the borrow"]
    fn retire_effect(
        &mut self,
        id: NodeId,
        pending_hooks: &mut Vec<(NodeId, bool)>,
    ) -> Option<Node> {
        let n = self.node_mut(id)?;
        let NodeKind::Effect(ef) = &n.kind else {
            return None;
        };
        let link_idx = ef.dep_link;
        if (n.flags & F_DISPOSED) != 0 {
            return None;
        }
        n.flags |= F_DISPOSED;
        let queued = (n.flags & F_QUEUED) != 0;
        self.unlink_sub_collect(link_idx, pending_hooks);
        self.free_link(link_idx);
        if queued { None } else { self.retire_node(id) }
    }

    fn alloc_link(&mut self, link: Link) -> u32 {
        if let Some(idx) = self.free_links.pop() {
            self.links[idx as usize] = Some(link);
            idx
        } else {
            let idx = self.links.len() as u32;
            self.links.push(Some(link));
            idx
        }
    }

    fn free_link(&mut self, idx: u32) {
        if self.links[idx as usize].take().is_some() {
            self.free_links.push(idx);
        }
    }

    #[inline]
    fn try_link(&self, idx: u32) -> Option<&Link> {
        self.links.get(idx as usize).and_then(Option::as_ref)
    }

    #[inline]
    fn link(&self, idx: u32) -> &Link {
        self.links[idx as usize]
            .as_ref()
            .expect("live link missing")
    }

    #[inline]
    fn link_mut(&mut self, idx: u32) -> &mut Link {
        self.links[idx as usize]
            .as_mut()
            .expect("live link missing")
    }

    /// Registers hooks on `dep`. Hands them back if the node is gone, so that the caller drops
    /// them after releasing the borrow.
    fn add_hook_entry(
        &mut self,
        dep: NodeId,
        token: u64,
        watched: Option<WatchedCallback>,
        unwatched: Option<UnwatchedCallback>,
    ) -> Option<(Option<WatchedCallback>, Option<UnwatchedCallback>)> {
        let Some(n) = self.node_mut(dep) else {
            return Some((watched, unwatched));
        };
        n.flags |= F_HAS_HOOKS;
        let entry = self.hooks.entry(dep).or_insert_with(|| HookEntry {
            watched: Vec::new(),
            unwatched: Vec::new(),
            cleanups: Vec::new(),
        });
        entry.watched.extend(watched.map(|w| (token, w)));
        entry.unwatched.extend(unwatched.map(|u| (token, u)));
        None
    }

    fn link_sub_collect(&mut self, link_idx: u32, pending_hooks: &mut Vec<(NodeId, bool)>) {
        let sid = self.scope_id;
        let dep = self.link(link_idx).dep_id(sid);
        let Some(dep_node) = self.node(dep) else {
            return;
        };
        let had_subs = dep_node.subs_head != NONE;
        let df = dep_node.flags;

        if !had_subs && (df & F_WATCHING) == 0 {
            if let Some(dn) = self.node_mut(dep) {
                dn.flags = (df & !F_UNWATCHED) | F_WATCHING;
            }
            if (df & F_HAS_HOOKS) != 0 {
                pending_hooks.push((dep, true));
            }
            if (df & F_UNWATCHED) != 0 {
                // Lazily promote forward-only computed dependency links to bidirectional watched links
                let mut cur_link = match &self.node(dep).expect("dep alive").kind {
                    NodeKind::Computed(c) => c.deps,
                    _ => NONE,
                };
                while cur_link != NONE {
                    let (ldep, lver, next) = {
                        let l = self.link(cur_link);
                        (l.dep_id(sid), l.ver, l.next_dep)
                    };
                    self.link_sub_collect(cur_link, pending_hooks);
                    if let Some(ldep_node) = self.node(ldep) {
                        let lv_diff = ldep_node.version != lver;
                        let lf = ldep_node.flags;
                        if let Some(comp_node) = self.node_mut(dep) {
                            if lv_diff {
                                comp_node.flags |= F_DIRTY;
                            } else if (lf & (F_DIRTY | F_PENDING)) != 0 {
                                comp_node.flags |= F_PENDING;
                            }
                        }
                    } else if let Some(comp_node) = self.node_mut(dep) {
                        comp_node.flags |= F_DIRTY;
                    }
                    cur_link = next;
                }
            }
        }

        let prev_tail = self.node(dep).map_or(NONE, |n| n.subs_tail);
        {
            let l = self.link_mut(link_idx);
            l.prev_sub = prev_tail;
            l.next_sub = NONE;
        }
        if let Some(dn) = self.node_mut(dep) {
            dn.subs_tail = link_idx;
            if prev_tail == NONE {
                dn.subs_head = link_idx;
            }
        }
        if prev_tail != NONE {
            self.link_mut(prev_tail).next_sub = link_idx;
        }
    }

    fn unlink_sub_collect(&mut self, link_idx: u32, pending_hooks: &mut Vec<(NodeId, bool)>) {
        let sid = self.scope_id;
        let (dep, prev, next) = {
            let l = self.link_mut(link_idx);
            let prev = core::mem::replace(&mut l.prev_sub, NONE);
            let next = core::mem::replace(&mut l.next_sub, NONE);
            (l.dep_id(sid), prev, next)
        };

        if next != NONE {
            self.link_mut(next).prev_sub = prev;
        } else if let Some(dn) = self.node_mut(dep) {
            dn.subs_tail = prev;
        }

        if prev != NONE {
            self.link_mut(prev).next_sub = next;
            return;
        }

        let became_empty = if let Some(dn) = self.node_mut(dep) {
            dn.subs_head = next;
            next == NONE
        } else {
            false
        };

        if became_empty {
            let df = self.node(dep).map_or(0, |n| n.flags);
            if (df & F_IS_COMPUTED) != 0 {
                if let Some(dn) = self.node_mut(dep) {
                    dn.flags = (df & !(F_WATCHING | F_PENDING)) | F_UNWATCHED;
                    if let NodeKind::Computed(c) = &mut dn.kind {
                        c.root_dep = None;
                        c.root_ver = 0;
                    }
                }
                let mut cur_link = match &self.node(dep).expect("dep alive").kind {
                    NodeKind::Computed(c) => c.deps,
                    _ => NONE,
                };
                while cur_link != NONE {
                    let next_l = self.link(cur_link).next_dep;
                    self.unlink_sub_collect(cur_link, pending_hooks);
                    cur_link = next_l;
                }
            } else if let Some(dn) = self.node_mut(dep) {
                dn.flags = df & !F_WATCHING;
            }
            if (df & F_HAS_HOOKS) != 0 {
                pending_hooks.push((dep, false));
            }
        }
    }

    fn all_deps_match_root(&self, comp_id: NodeId, root: NodeId) -> bool {
        let sid = self.scope_id;
        let Some(root_ver) = self.node(root).map(|rn| rn.version) else {
            return false;
        };
        let mut cur = match self.node(comp_id).map(|n| &n.kind) {
            Some(NodeKind::Computed(c)) => c.deps,
            _ => return false,
        };
        while cur != NONE {
            let l = self.link(cur);
            let ldep = l.dep_id(sid);
            let Some(dn) = self.node(ldep) else {
                return false;
            };
            let df = dn.flags;
            if (df & F_EXTERNAL) != 0 {
                return false;
            }
            if (df & F_IS_ATOM) != 0 {
                if ldep != root {
                    return false;
                }
            } else if let NodeKind::Computed(cd) = &dn.kind {
                if (df & F_UNWATCHED) == 0
                    || cd.root_dep != Some(root)
                    || cd.root_ver != root_ver
                    || cd.root_epoch != self.computed_disposals
                {
                    return false;
                }
            } else {
                return false;
            }
            cur = l.next_dep;
        }
        true
    }

    fn sync_rollback_effects(&mut self, atom_id: NodeId, prev_eff_ver: u64) {
        let sid = self.scope_id;
        let Some((ver, mut cur)) = self.node(atom_id).map(|n| (n.version, n.subs_head)) else {
            return;
        };
        while cur != NONE {
            let (sub_id, lv, nx) = {
                let l = self.link(cur);
                (l.sub_id(sid), l.ver, l.next_sub)
            };
            if lv == prev_eff_ver
                && self
                    .node(sub_id)
                    .is_some_and(|sn| (sn.flags & F_IS_EFFECT) != 0)
            {
                self.link_mut(cur).ver = ver;
            }
            cur = nx;
        }
    }

    fn merge_root(&mut self, dep: NodeId, sub: NodeId) {
        let Some(dep_node) = self.node(dep) else {
            return;
        };
        let df = dep_node.flags;
        let is_atom = (df & F_IS_ATOM) != 0;
        let (dr, dv) = if is_atom {
            let root = if (df & F_EXTERNAL) != 0 { sub } else { dep };
            (root, dep_node.version)
        } else if let NodeKind::Computed(cd) = &dep_node.kind {
            (cd.root_dep.unwrap_or(sub), cd.root_ver)
        } else {
            (sub, 0)
        };

        let epoch = self.computed_disposals;
        if let Some(sub_node) = self.node_mut(sub) {
            sub_node.flags |= df & F_EXTERNAL;
            if let NodeKind::Computed(sc) = &mut sub_node.kind {
                sc.root_epoch = epoch;
                if sc.root_dep == Some(sub) {
                    return;
                }
                match sc.root_dep {
                    None => {
                        sc.root_dep = Some(dr);
                        sc.root_ver = dv;
                    }
                    Some(cr) if cr != dr || sc.root_ver != dv => {
                        sc.root_dep = Some(sub);
                    }
                    Some(_) => {}
                }
            }
        }
    }

    fn link_dep_collect(
        &mut self,
        dep: NodeId,
        sub: NodeId,
        pending_hooks: &mut Vec<(NodeId, bool)>,
    ) {
        let (prev_idx, cyc, deps_head, sub_flags) = match self.node(sub) {
            Some(sn) => match &sn.kind {
                NodeKind::Computed(c) => (c.cursor, c.cycle, c.deps, sn.flags),
                _ => return,
            },
            None => return,
        };

        if prev_idx != NONE && self.link(prev_idx).dep_matches(dep) {
            return;
        }

        let next_idx = if prev_idx == NONE {
            deps_head
        } else {
            self.link(prev_idx).next_dep
        };

        let Some((dep_ver, dep_flags, dep_mark)) =
            self.node(dep).map(|n| (n.version, n.flags, n.mark))
        else {
            return;
        };

        if next_idx != NONE && self.link(next_idx).dep_matches(dep) {
            self.link_mut(next_idx).ver = dep_ver;
            if let Some(dn) = self.node_mut(dep) {
                dn.mark = cyc;
            }
            if let Some(sn) = self.node_mut(sub)
                && let NodeKind::Computed(c) = &mut sn.kind
            {
                c.cursor = next_idx;
            }
            if (sub_flags & F_UNWATCHED) != 0 {
                self.merge_root(dep, sub);
            } else if (dep_flags & F_EXTERNAL) != 0
                && let Some(sn) = self.node_mut(sub)
            {
                sn.flags |= F_EXTERNAL;
            }
            return;
        }

        // Cycle-stamp deduplication with predecessor fallback for nested C1 -> a -> C2(a) -> a
        if dep_mark >= cyc {
            if dep_mark == cyc {
                return;
            }
            let mut scan = prev_idx;
            while scan != NONE {
                let l = self.link(scan);
                if l.dep_matches(dep) {
                    if let Some(dn) = self.node_mut(dep) {
                        dn.mark = cyc;
                    }
                    return;
                }
                scan = l.prev_dep;
            }
        }

        if let Some(dn) = self.node_mut(dep) {
            dn.mark = cyc;
        }
        let new_idx = self.alloc_link(Link {
            dep_idx: dep.index,
            dep_gen: dep.generation,
            sub_idx: sub.index,
            sub_gen: sub.generation,
            ver: dep_ver,
            prev_dep: prev_idx,
            next_dep: next_idx,
            prev_sub: NONE,
            next_sub: NONE,
        });

        if prev_idx != NONE {
            self.link_mut(prev_idx).next_dep = new_idx;
        } else if let Some(sn) = self.node_mut(sub)
            && let NodeKind::Computed(c) = &mut sn.kind
        {
            c.deps = new_idx;
        }
        if next_idx != NONE {
            self.link_mut(next_idx).prev_dep = new_idx;
        }
        if let Some(sn) = self.node_mut(sub)
            && let NodeKind::Computed(c) = &mut sn.kind
        {
            c.cursor = new_idx;
        }

        if (sub_flags & F_UNWATCHED) != 0 {
            self.merge_root(dep, sub);
        } else {
            if (dep_flags & F_EXTERNAL) != 0
                && let Some(sn) = self.node_mut(sub)
            {
                sn.flags |= F_EXTERNAL;
            }
            self.link_sub_collect(new_idx, pending_hooks);
        }
    }

    fn propagate(&mut self, source: NodeId, first_edge: u32) {
        let sid = self.scope_id;
        let base = self.stk.len();
        let mut e_idx = first_edge;
        let mut err_stamp = 0u64;

        loop {
            let (is_source, sub, e_next_sub) = {
                let l = self.link(e_idx);
                (l.dep_matches(source), l.sub_id(sid), l.next_sub)
            };

            if let Some(sub_node) = self.node(sub) {
                let f = sub_node.flags;
                let sub_mark = sub_node.mark;
                if (f & F_IS_EFFECT) != 0 {
                    if (f & (F_QUEUED | F_DISPOSED)) == 0 {
                        if let Some(sn) = self.node_mut(sub) {
                            sn.flags = f | F_QUEUED;
                        }
                        if let Some(qt) = self.qt {
                            if let Some(qn) = self.node_mut(qt)
                                && let NodeKind::Effect(ef) = &mut qn.kind
                            {
                                ef.next_queued = sub.index;
                            }
                        } else {
                            self.qh = Some(sub);
                        }
                        self.qt = Some(sub);
                    }
                } else {
                    if (f & F_ERROR) != 0 && err_stamp == 0 {
                        self.cycle += 1;
                        err_stamp = self.cycle;
                    }
                    let flag = if is_source { F_DIRTY } else { F_PENDING };
                    let force_visit = err_stamp != 0 && sub_mark != err_stamp;
                    let clean = (f & (F_DIRTY | F_PENDING)) == 0 || force_visit;
                    let update_flags = clean || flag < (f & F_PENDING);
                    if (update_flags || err_stamp != 0)
                        && let Some(sn) = self.node_mut(sub)
                    {
                        if err_stamp != 0 {
                            sn.mark = err_stamp;
                        }
                        if update_flags {
                            let next_flag = if (f & F_DIRTY) != 0 { F_DIRTY } else { flag };
                            sn.flags = (f & !(F_PENDING | F_ERROR)) | next_flag;
                        }
                    }
                    if clean {
                        let child = self.node(sub).map_or(NONE, |n| n.subs_head);
                        if child != NONE {
                            if e_next_sub != NONE {
                                self.stk.push(e_next_sub);
                            }
                            e_idx = child;
                            continue;
                        }
                    }
                }
            }

            if e_next_sub != NONE {
                e_idx = e_next_sub;
            } else if self.stk.len() > base {
                e_idx = self.stk.pop().expect("len > base");
            } else {
                return;
            }
        }
    }

    /// Installs `val` and propagates. Returns whether to flush, and the value to drop outside
    /// the borrow.
    fn emit_atom_inner(&mut self, id: NodeId, val: ValSlot) -> (bool, ValSlot) {
        let Some(n) = self.node_mut(id) else {
            return (false, val);
        };
        let NodeKind::Atom(a) = &mut n.kind else {
            return (false, val);
        };
        let displaced = core::mem::replace(&mut a.val, val);
        n.version += 1;
        let subs_head = n.subs_head;
        if subs_head != NONE {
            self.propagate(id, subs_head);
        }
        (self.batch_depth == 0 && self.qh.is_some(), displaced)
    }
}

/// Withdraws a disposed or dropped scope from its parent.
#[inline]
fn detach_from_parent(parent: Option<(WeakScope, u32)>) {
    if let Some((parent, key)) = parent
        && let Some(parent) = parent.upgrade()
    {
        let removed = parent.inner.borrow_mut().teardowns.remove(key);
        drop(removed);
    }
}

impl Drop for ScopeInner {
    fn drop(&mut self) {
        detach_from_parent(self.parent.take());
        let mut panics = CallbackPanics::default();
        let mut owners = core::mem::take(&mut self.owners);
        while let Some(slot) = owners.pop() {
            if let Some(mut owner) = slot.owner {
                while let Some(mut sub) = owner.subs.pop() {
                    panics.run(|| sub.unsubscribe());
                }
                while let Some(cleanup) = owner.cleanups.pop() {
                    panics.run(cleanup);
                }
            }
        }
        let hooks = core::mem::take(&mut self.hooks);
        for (_, entry) in hooks {
            for cleanup in entry.cleanups {
                panics.run(cleanup);
            }
        }
        panics.finish();
    }
}

/// Evaluation context passed into [`Scope::computed`] closures for explicit, zero-global
/// dependency tracking.
pub struct EvalContext<'a> {
    scope: &'a Scope,
    tracking: bool,
}

impl core::fmt::Debug for EvalContext<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("EvalContext")
            .field("tracking", &self.tracking)
            .finish_non_exhaustive()
    }
}

impl EvalContext<'_> {
    /// Reads and clones the current value of `sig`, tracking it as a dependency.
    #[inline]
    pub fn get<T: Clone + 'static>(&self, sig: impl Into<Signal<T>>) -> T {
        self.try_get(sig)
            .expect("zwire: signal read failed inside computed")
    }

    /// Fallible version of [`Self::get`], returning [`CoreError::Cycle`] on circular dependencies.
    #[inline]
    pub fn try_get<T: Clone + 'static>(&self, sig: impl Into<Signal<T>>) -> Result<T, CoreError> {
        if self.tracking {
            self.scope.try_get(sig)
        } else {
            self.scope.untracked(|| self.scope.try_get(sig))
        }
    }

    /// Reads the current value as a zero-copy `Rc<T>`, tracking it as a dependency.
    #[inline]
    pub fn get_rc<T: 'static>(&self, sig: impl Into<Signal<T>>) -> Rc<T> {
        self.try_get_rc(sig)
            .expect("zwire: signal read failed inside computed")
    }

    /// Fallible zero-copy `Rc<T>` read.
    #[inline]
    pub fn try_get_rc<T: 'static>(&self, sig: impl Into<Signal<T>>) -> Result<Rc<T>, CoreError> {
        if self.tracking {
            self.scope.try_get_rc(sig)
        } else {
            self.scope.untracked(|| self.scope.try_get_rc(sig))
        }
    }

    /// Zero-copy borrow read without requiring `T: Clone`, tracking `sig` as a dependency.
    #[inline]
    pub fn with<T: 'static, R>(&self, sig: impl Into<Signal<T>>, f: impl FnOnce(&T) -> R) -> R {
        self.try_with(sig, f)
            .expect("zwire: signal read failed inside computed")
    }

    /// Fallible zero-copy borrow read.
    #[inline]
    pub fn try_with<T: 'static, R>(
        &self,
        sig: impl Into<Signal<T>>,
        f: impl FnOnce(&T) -> R,
    ) -> Result<R, CoreError> {
        if self.tracking {
            self.scope.try_with(sig, f)
        } else {
            self.scope.untracked(|| self.scope.try_with(sig, f))
        }
    }

    /// Reads and clones the current value of `sig` without recording it as a dependency.
    #[inline]
    pub fn peek<T: Clone + 'static>(&self, sig: impl Into<Signal<T>>) -> T {
        self.scope.peek(sig)
    }

    /// Fallible untracked read returning [`CoreError`] on cycles or disposed handles.
    #[inline]
    pub fn try_peek<T: Clone + 'static>(&self, sig: impl Into<Signal<T>>) -> Result<T, CoreError> {
        self.scope.try_peek(sig)
    }

    /// Runs `f` without recording any reactive dependencies.
    #[inline]
    pub fn untracked<R>(&self, f: impl FnOnce(&EvalContext<'_>) -> R) -> R {
        self.scope.untracked(|| {
            let ucx = EvalContext {
                scope: self.scope,
                tracking: false,
            };
            f(&ucx)
        })
    }

    /// Returns a reference to the owning [`Scope`].
    #[inline]
    pub const fn scope(&self) -> &Scope {
        self.scope
    }
}

/// RAII batch guard returned by [`Scope::batch_guard`] that flushes queued effects on `Drop`.
#[derive(Debug)]
#[must_use = "dropping a BatchGuard immediately flushes the batch"]
pub struct BatchGuard<'a> {
    scope: &'a Scope,
}

impl Drop for BatchGuard<'_> {
    fn drop(&mut self) {
        let should_flush = {
            let mut inner = self.scope.inner.borrow_mut();
            inner.batch_depth -= 1;
            inner.batch_depth == 0 && (inner.qh.is_some() || !inner.flush_hooks.is_empty())
        };
        if should_flush {
            // A second panic during an unwind would abort the process.
            run_contained(|| self.scope.flush_scope());
        }
    }
}

/// Zero-global single-threaded reactive scope backed by a generational node/link arena.
///
/// Cheaply `Clone` (handle-backed via `Rc<RefCell<...>>`). All user callbacks execute strictly
/// outside internal borrows so re-entrant reads, writes, and subscriptions never panic.
#[derive(Clone)]
pub struct Scope {
    inner: Rc<RefCell<ScopeInner>>,
}

impl core::fmt::Debug for Scope {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        let mut s = f.debug_struct("Scope");
        if let Ok(inner) = self.inner.try_borrow() {
            s.field("mode", &inner.mode)
                .field("nodes", &inner.nodes.len())
                .field("batch_depth", &inner.batch_depth)
                .finish_non_exhaustive()
        } else {
            s.field("state", &"<borrowed>").finish()
        }
    }
}

/// Non-owning weak handle to a [`Scope`], preventing `Rc` reference cycles inside lifecycle,
/// instrumentation, and bridge callbacks.
#[derive(Clone, Default)]
pub struct WeakScope {
    inner: Weak<RefCell<ScopeInner>>,
}

impl core::fmt::Debug for WeakScope {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("WeakScope")
            .field("alive", &(self.inner.strong_count() > 0))
            .finish()
    }
}

impl WeakScope {
    /// Attempts to upgrade this weak handle into a strong [`Scope`], returning `None` if the
    /// scope has already been dropped.
    #[inline]
    pub fn upgrade(&self) -> Option<Scope> {
        self.inner.upgrade().map(|inner| Scope { inner })
    }
}

impl Default for Scope {
    fn default() -> Self {
        Self::new()
    }
}

fn typed_partial_eq<T: PartialEq + 'static>(a: &dyn Any, b: &dyn Any) -> bool {
    match (a.downcast_ref::<T>(), b.downcast_ref::<T>()) {
        (Some(x), Some(y)) => x == y,
        _ => false,
    }
}

fn default_eq<T: PartialEq + 'static>() -> EqFn {
    if ValSlot::is_scalar_type::<T>() {
        EqFn::PureScalar
    } else {
        EqFn::Static(typed_partial_eq::<T>)
    }
}

const fn ptr_only_eq() -> EqFn {
    EqFn::Static(|_a: &dyn Any, _b: &dyn Any| false)
}

fn wrap_typed_eq<T: 'static>(eq: TypedEqFn<T>) -> EqFn {
    EqFn::Custom(Rc::new(move |a: &dyn Any, b: &dyn Any| {
        match (a.downcast_ref::<T>(), b.downcast_ref::<T>()) {
            (Some(x), Some(y)) => eq(x, y),
            _ => false,
        }
    }))
}

#[inline]
fn values_equal(eq: &EqFn, a: &ValSlot, b: &ValSlot) -> bool {
    match eq {
        EqFn::PureScalar => a.scalar_eq(b),
        EqFn::Static(f) => {
            if let (ValSlot::Boxed(ra), ValSlot::Boxed(rb)) = (a, b)
                && Rc::ptr_eq(ra, rb)
            {
                return true;
            }
            f(a.as_any(), b.as_any())
        }
        EqFn::Custom(f) => f(a.as_any(), b.as_any()),
    }
}

impl Scope {
    /// Creates an isolated client-mode reactive scope.
    pub fn new() -> Self {
        Self::with_mode(ScopeMode::Client)
    }

    /// Creates an isolated SSR-mode reactive scope where subscriptions are silent no-ops.
    pub fn ssr() -> Self {
        Self::with_mode(ScopeMode::Ssr)
    }

    /// Creates a reactive scope with the specified [`ScopeMode`].
    pub fn with_mode(mode: ScopeMode) -> Self {
        Self {
            inner: Rc::new(RefCell::new(ScopeInner::new(mode))),
        }
    }

    /// Creates a reactive scope with a custom flush scheduler.
    ///
    /// When the outermost batch completes with pending effects or flush hooks, `scheduler` is
    /// invoked with a flush thunk instead of draining synchronously. Call [`Self::flush`] to
    /// drain pending work synchronously at any time.
    pub fn with_scheduler(
        mode: ScopeMode,
        scheduler: impl Fn(Box<dyn FnOnce()>) + 'static,
    ) -> Self {
        let sc = Self::with_mode(mode);
        sc.inner.borrow_mut().scheduler = Some(Rc::new(scheduler));
        sc
    }

    /// Creates an isolated child scope that inherits this scope's mode and scheduler.
    ///
    /// Disposing the parent cascades to the child via a [`WeakScope`] (preventing `Rc` cycles).
    /// Disposing or dropping the child early is safe and leaves nothing behind in the parent.
    pub fn child_scope(&self) -> Self {
        let (mode, scheduler, parent_disposed) = {
            let inner = self.inner.borrow();
            (inner.mode, inner.scheduler.clone(), inner.disposed)
        };
        let child = Self::with_mode(mode);
        child.inner.borrow_mut().scheduler = scheduler;
        if parent_disposed {
            child.dispose_scope();
            return child;
        }
        let key = self
            .inner
            .borrow_mut()
            .teardowns
            .push(Teardown::Child(child.downgrade()));
        child.inner.borrow_mut().parent = Some((self.downgrade(), key));
        child
    }

    /// Registers a LIFO teardown callback invoked when [`Self::dispose_scope`] runs.
    ///
    /// If the scope is already disposed, `f` runs immediately outside any internal borrow.
    pub fn on_dispose(&self, f: impl FnOnce() + 'static) {
        let already = {
            let mut inner = self.inner.borrow_mut();
            if inner.disposed {
                true
            } else {
                inner.teardowns.push(Teardown::Call(Box::new(f)));
                return;
            }
        };
        if already {
            self.untracked(f);
        }
    }

    /// Synchronously drains any pending scheduled effects and flush hooks on this scope.
    pub fn flush(&self) {
        let has_work = {
            let mut inner = self.inner.borrow_mut();
            inner.sched_pending = false;
            !inner.disposed
                && inner.batch_depth == 0
                && (inner.qh.is_some() || !inner.flush_hooks.is_empty())
        };
        if has_work {
            self.flush_scope_now();
        }
    }

    /// Returns this scope's execution mode.
    #[inline]
    pub fn mode(&self) -> ScopeMode {
        self.inner.borrow().mode
    }

    /// Creates a non-owning [`WeakScope`] handle to break `Rc` cycles inside stored callbacks.
    #[inline]
    pub fn downgrade(&self) -> WeakScope {
        WeakScope {
            inner: Rc::downgrade(&self.inner),
        }
    }

    /// Creates a writable [`Atom<T>`] using `T::eq` for change suppression.
    pub fn atom<T: PartialEq + 'static>(&self, initial: T) -> Atom<T> {
        self.create_atom_inner(initial, default_eq::<T>(), None, None, None, None)
    }

    /// Creates a writable [`Atom<T>`] with custom [`AtomOptions<T>`].
    ///
    /// Does not require `T: PartialEq` when a custom `.equals(...)` is supplied (or pointer
    /// identity is desired).
    pub fn atom_with<T: 'static>(&self, initial: T, options: AtomOptions<T>) -> Atom<T> {
        let eq = match options.equals {
            Some(f) => wrap_typed_eq(f),
            None => ptr_only_eq(),
        };
        self.create_atom_inner(
            initial,
            eq,
            options.key,
            options.label,
            options.on_watched,
            options.on_unwatched,
        )
    }

    /// Creates a writable [`Atom<T>`] with `T: PartialEq` and custom [`AtomOptions<T>`].
    pub fn atom_with_eq<T: PartialEq + 'static>(
        &self,
        initial: T,
        options: AtomOptions<T>,
    ) -> Atom<T> {
        let eq = match options.equals {
            Some(f) => wrap_typed_eq(f),
            None => default_eq::<T>(),
        };
        self.create_atom_inner(
            initial,
            eq,
            options.key,
            options.label,
            options.on_watched,
            options.on_unwatched,
        )
    }

    fn create_atom_inner<T: 'static>(
        &self,
        initial: T,
        eq: EqFn,
        key: Option<String>,
        label: Option<String>,
        on_watched: Option<WatchedCallback>,
        on_unwatched: Option<UnwatchedCallback>,
    ) -> Atom<T> {
        let mut inner = self.inner.borrow_mut();
        let val: ValSlot = match &key {
            Some(k) => match inner.hydrated.remove(k) {
                Some(hv) if hv.is::<T>() => ValSlot::from_any(hv),
                Some(other) => {
                    // Put back if type doesn't match (e.g. protocol WireValue handled externally)
                    inner.hydrated.insert(k.clone(), other);
                    ValSlot::from_value(initial)
                }
                None => ValSlot::from_value(initial),
            },
            None => ValSlot::from_value(initial),
        };

        let id = inner.alloc_node(Node {
            flags: F_ATOM_INIT,
            version: 0,
            mark: 0,
            subs_head: NONE,
            subs_tail: NONE,
            kind: NodeKind::Atom(AtomData {
                val,
                eq,
                base_ver: 0,
                ext: None,
                external_poll: None,
            }),
        });

        if on_watched.is_some() || on_unwatched.is_some() {
            let tok = inner.alloc_token();
            drop(inner.add_hook_entry(id, tok, on_watched, on_unwatched));
        }
        if let Some(k) = key {
            if let Some(prev_id) = inner.keyed.insert(k.clone(), id) {
                inner.keyed_rev.remove(&prev_id);
            }
            inner.keyed_rev.insert(id, k);
        }
        if let Some(l) = label {
            inner.labels.insert(id, l);
        }

        Atom::from_id(id)
    }

    /// Creates a lazy derived [`Computed<T>`] using `T::eq` for early-cutoff propagation.
    pub fn computed<T: PartialEq + 'static>(
        &self,
        f: impl Fn(&EvalContext<'_>) -> T + 'static,
    ) -> Computed<T> {
        self.create_computed_inner(
            Rc::new(move |cx, _prev| ValSlot::from_value(f(cx))),
            default_eq::<T>(),
            None,
            None,
            None,
        )
    }

    /// Creates a lazy derived [`Computed<T>`] that receives its previous value (`Option<&T>`).
    pub fn computed_with_prev<T: PartialEq + 'static>(
        &self,
        f: impl Fn(&EvalContext<'_>, Option<&T>) -> T + 'static,
    ) -> Computed<T> {
        self.create_computed_inner(
            Rc::new(move |cx, prev| {
                let typed_prev = prev.and_then(|p| p.downcast_ref::<T>());
                ValSlot::from_value(f(cx, typed_prev))
            }),
            default_eq::<T>(),
            None,
            None,
            None,
        )
    }

    /// Creates a lazy derived [`Computed<T>`] with custom [`ComputedOptions<T>`].
    pub fn computed_with<T: 'static>(
        &self,
        f: impl Fn(&EvalContext<'_>, Option<&T>) -> T + 'static,
        options: ComputedOptions<T>,
    ) -> Computed<T> {
        let eq = match options.equals {
            Some(eq_fn) => wrap_typed_eq(eq_fn),
            None => ptr_only_eq(),
        };
        self.create_computed_inner(
            Rc::new(move |cx, prev| {
                let typed_prev = prev.and_then(|p| p.downcast_ref::<T>());
                ValSlot::from_value(f(cx, typed_prev))
            }),
            eq,
            options.label,
            options.on_watched,
            options.on_unwatched,
        )
    }

    fn create_computed_inner<T: 'static>(
        &self,
        compute_fn: ErasedComputeFn,
        eq: EqFn,
        label: Option<String>,
        on_watched: Option<WatchedCallback>,
        on_unwatched: Option<UnwatchedCallback>,
    ) -> Computed<T> {
        let mut inner = self.inner.borrow_mut();
        let id = inner.alloc_node(Node {
            flags: F_COMP_INIT,
            version: 0,
            mark: 0,
            subs_head: NONE,
            subs_tail: NONE,
            kind: NodeKind::Computed(ComputedData {
                val: None,
                eq,
                compute_fn,
                deps: NONE,
                cursor: NONE,
                cycle: 0,
                root_dep: None,
                root_ver: 0,
                root_epoch: 0,
            }),
        });

        if on_watched.is_some() || on_unwatched.is_some() {
            let tok = inner.alloc_token();
            drop(inner.add_hook_entry(id, tok, on_watched, on_unwatched));
        }
        if let Some(l) = label {
            inner.labels.insert(id, l);
        }

        Computed::from_id(id)
    }

    /// Creates an incremental derived [`Computed<T>`] backed by a mutable draft `&mut T`.
    ///
    /// `f` mutates the draft in place and returns `true` if downstream subscribers should be
    /// notified, or `false` to short-circuit propagation (early cutoff) without requiring
    /// `T: PartialEq`.
    pub fn projection<T: Clone + 'static>(
        &self,
        initial: T,
        f: impl Fn(&EvalContext<'_>, &mut T) -> bool + 'static,
    ) -> Computed<T> {
        let draft = RefCell::new(initial);
        let last_changed = Rc::new(core::cell::Cell::new(false));
        let eq_changed = Rc::clone(&last_changed);
        // Set while `f` runs: a panic can leave mutations in the draft that no value reflects.
        let unpublished = core::cell::Cell::new(false);
        let weak_sc = self.downgrade();
        self.computed_with(
            move |cx, _| {
                let in_draft = weak_sc
                    .upgrade()
                    .is_some_and(|sc| sc.inner.borrow().draft.is_some());
                if in_draft {
                    let mut tmp = draft.borrow().clone();
                    let _ = f(cx, &mut tmp);
                    return tmp;
                }
                let mut state = draft.borrow_mut();
                let recovering = unpublished.replace(true);
                let changed = f(cx, &mut state) || recovering;
                unpublished.set(false);
                last_changed.set(changed);
                state.clone()
            },
            ComputedOptions::new().equals(move |_prev, _next| !eq_changed.get()),
        )
    }

    /// Reads and clones the current value of an [`Atom<T>`], [`Computed<T>`], or [`Signal<T>`].
    #[inline]
    pub fn get<T: Clone + 'static>(&self, sig: impl Into<Signal<T>>) -> T {
        self.try_get(sig).expect("zwire: signal read failed")
    }

    /// Fallible version of [`Self::get`], returning [`CoreError`] on cycles or disposed handles.
    #[inline]
    pub fn try_get<T: Clone + 'static>(&self, sig: impl Into<Signal<T>>) -> Result<T, CoreError> {
        let slot = self.read_raw(sig.into().id)?;
        slot.downcast_ref::<T>()
            .cloned()
            .ok_or(CoreError::TypeMismatch)
    }

    /// Reads and clones the current value of `sig` without recording a dependency even when
    /// called inside a [`Self::computed`] or [`Self::effect`].
    #[inline]
    pub fn peek<T: Clone + 'static>(&self, sig: impl Into<Signal<T>>) -> T {
        self.try_peek(sig).expect("zwire: signal peek failed")
    }

    /// Fallible untracked read returning [`CoreError`] on cycles or disposed handles.
    #[inline]
    pub fn try_peek<T: Clone + 'static>(&self, sig: impl Into<Signal<T>>) -> Result<T, CoreError> {
        let slot = self.read_raw_inner(sig.into().id, false)?;
        slot.downcast_ref::<T>()
            .cloned()
            .ok_or(CoreError::TypeMismatch)
    }

    /// Zero-copy read returning a shared `Rc<T>` without requiring `T: Clone`.
    #[inline]
    pub fn get_rc<T: 'static>(&self, sig: impl Into<Signal<T>>) -> Rc<T> {
        self.try_get_rc(sig).expect("zwire: signal read failed")
    }

    /// Fallible zero-copy `Rc<T>` read.
    pub fn try_get_rc<T: 'static>(&self, sig: impl Into<Signal<T>>) -> Result<Rc<T>, CoreError> {
        let slot = self.read_raw(sig.into().id)?;
        slot.into_rc::<T>()
    }

    /// Zero-copy borrow read without requiring `T: Clone`.
    ///
    /// Executes `f` strictly outside any internal borrow so re-entrant calls to `self` are safe.
    #[inline]
    pub fn with<T: 'static, R>(&self, sig: impl Into<Signal<T>>, f: impl FnOnce(&T) -> R) -> R {
        self.try_with(sig, f).expect("zwire: signal read failed")
    }

    /// Fallible zero-copy borrow read.
    #[inline]
    pub fn try_with<T: 'static, R>(
        &self,
        sig: impl Into<Signal<T>>,
        f: impl FnOnce(&T) -> R,
    ) -> Result<R, CoreError> {
        let slot = self.read_raw(sig.into().id)?;
        let typed = slot.downcast_ref::<T>().ok_or(CoreError::TypeMismatch)?;
        Ok(f(typed))
    }

    fn read_raw(&self, id: NodeId) -> Result<ValSlot, CoreError> {
        self.read_raw_inner(id, true)
    }

    fn read_raw_inner(&self, id: NodeId, track: bool) -> Result<ValSlot, CoreError> {
        // Single-borrow fast path for plain atoms, clean watched computeds, and valid
        // single-root unwatched computeds.
        let mut pending_hooks = Vec::new();
        let slow: Result<
            ValSlot,
            (
                Option<Rc<dyn DraftInterceptor>>,
                bool,
                u16,
                Option<ExternalPollFn>,
            ),
        > = {
            let mut inner = self.inner.borrow_mut();
            let node = inner.node(id).ok_or(CoreError::Disposed)?;
            let flags = node.flags;
            if let Some(d) = inner.draft.clone() {
                let is_atom = match &node.kind {
                    NodeKind::Atom(_) => true,
                    NodeKind::Computed(_) => false,
                    NodeKind::Effect(_) => return Err(CoreError::Disposed),
                };
                Err((Some(d), is_atom, flags, None))
            } else {
                match &node.kind {
                    NodeKind::Atom(a) => {
                        if ((flags & F_WATCHING) == 0 || inner.batch_depth > 0)
                            && let Some(poll) = a.external_poll.clone()
                        {
                            Err((None, true, flags, Some(poll)))
                        } else {
                            let val = a.val.clone();
                            if track && let Some(sub) = inner.active_sub {
                                inner.link_dep_collect(id, sub, &mut pending_hooks);
                            }
                            Ok(val)
                        }
                    }
                    NodeKind::Computed(c) => {
                        let clean = if (flags & F_CHECK_MASK) == 0 {
                            true
                        } else if (flags & (F_DIRTY | F_PENDING)) == 0 {
                            match c.root_dep {
                                Some(rd) => {
                                    c.root_epoch == inner.computed_disposals
                                        && inner.node(rd).is_some_and(|rn| rn.version == c.root_ver)
                                }
                                None => false,
                            }
                        } else {
                            false
                        };
                        if clean {
                            let val = c.val.clone().ok_or(CoreError::Disposed)?;
                            if track && let Some(sub) = inner.active_sub {
                                inner.link_dep_collect(id, sub, &mut pending_hooks);
                            }
                            Ok(val)
                        } else {
                            Err((None, false, flags, None))
                        }
                    }
                    NodeKind::Effect(_) => return Err(CoreError::Disposed),
                }
            }
        };

        let (draft, is_atom, flags, ext_poll) = match slow {
            Ok(val) => {
                if !pending_hooks.is_empty() {
                    self.fire_pending_hooks(pending_hooks);
                }
                return Ok(val);
            }
            Err(parts) => parts,
        };

        if let Some(d) = draft {
            let any = if is_atom {
                d.read_atom(self, id)?
            } else {
                d.read_computed(self, id)?
            };
            return Ok(ValSlot::from_any(any));
        }

        if is_atom {
            if let Some(poll) = ext_poll {
                self.untracked(|| poll(self));
            }
            let val = {
                let mut inner = self.inner.borrow_mut();
                if track && let Some(sub) = inner.active_sub {
                    inner.link_dep_collect(id, sub, &mut pending_hooks);
                }
                match inner.node(id).map(|n| &n.kind) {
                    Some(NodeKind::Atom(a)) => a.val.clone(),
                    _ => return Err(CoreError::Disposed),
                }
            };
            if !pending_hooks.is_empty() {
                self.fire_pending_hooks(pending_hooks);
            }
            return Ok(val);
        }

        if track {
            self.pull(id, flags)?;
        } else {
            self.untracked(|| self.pull(id, flags))?;
        }

        let val = {
            let mut inner = self.inner.borrow_mut();
            if track && let Some(sub) = inner.active_sub {
                inner.link_dep_collect(id, sub, &mut pending_hooks);
            }
            match inner.node(id).map(|n| &n.kind) {
                Some(NodeKind::Computed(c)) => c.val.clone().ok_or(CoreError::Disposed)?,
                _ => return Err(CoreError::Disposed),
            }
        };
        if !pending_hooks.is_empty() {
            self.fire_pending_hooks(pending_hooks);
        }
        Ok(val)
    }

    /// Writes a new value to an [`Atom<T>`].
    pub fn set<T: 'static>(&self, atom: Atom<T>, value: T) {
        self.set_raw(atom.id, ValSlot::from_value(value));
    }

    /// Functionally updates an [`Atom<T>`] based on its current value (executed strictly outside
    /// internal borrows).
    pub fn update<T: 'static>(&self, atom: Atom<T>, updater: impl FnOnce(&T) -> T) {
        let id = atom.id;
        let (draft, has_ext, prev_val) = {
            let inner = self.inner.borrow();
            let Some(node) = inner.node(id) else {
                return;
            };
            match &node.kind {
                NodeKind::Atom(a) => {
                    let prev = match &a.ext {
                        Some(ext) => ValSlot::from_any(Rc::clone(&ext.base_val)),
                        None => a.val.clone(),
                    };
                    (inner.draft.clone(), a.ext.is_some(), prev)
                }
                _ => return,
            }
        };

        if let Some(d) = draft {
            let cell = RefCell::new(Some(updater));
            let _ = d.update_atom(self, id, &|prev_any: &dyn Any| {
                let typed = prev_any
                    .downcast_ref::<T>()
                    .expect("zwire: atom type mismatch");
                let f = cell.borrow_mut().take().expect("updater invoked once");
                Rc::new(f(typed))
            });
            return;
        }

        let typed_prev = prev_val
            .downcast_ref::<T>()
            .expect("zwire: atom type mismatch");
        let next_val = ValSlot::from_value(updater(typed_prev));

        if has_ext {
            self.write_atom_ext(id, &next_val.to_any_val());
        } else {
            self.set_raw(id, next_val);
        }
    }

    /// Mutates a cloned copy of an [`Atom<T>`] in place and writes it back.
    pub fn mutate<T: Clone + 'static>(&self, atom: Atom<T>, f: impl FnOnce(&mut T)) {
        self.update(atom, |prev| {
            let mut next = prev.clone();
            f(&mut next);
            next
        });
    }

    fn set_raw(&self, id: NodeId, next_val: ValSlot) {
        // Single-borrow fast path for PureScalar atoms without draft or AtomExt.
        {
            let mut inner = self.inner.borrow_mut();
            let has_draft = inner.draft.is_some();
            if !has_draft {
                let has_inst = !inner.inst_entries.is_empty() || !inner.write_captures.is_empty();
                let Some(n) = inner.node_mut(id) else {
                    return;
                };
                if let NodeKind::Atom(a) = &mut n.kind {
                    if a.ext.is_none() && matches!(a.eq, EqFn::PureScalar) {
                        if a.val.scalar_eq(&next_val) {
                            return;
                        }
                        let pv = a.base_ver;
                        let prev_any = if has_inst {
                            Some(a.val.to_any_val())
                        } else {
                            None
                        };
                        let next_any = if has_inst {
                            Some(next_val.to_any_val())
                        } else {
                            None
                        };
                        a.val = next_val;
                        a.base_ver = pv + 1;
                        n.version += 1;
                        let subs_head = n.subs_head;
                        if subs_head != NONE {
                            inner.propagate(id, subs_head);
                        }
                        let should_flush = inner.batch_depth == 0 && inner.qh.is_some();
                        drop(inner);
                        if let (Some(p), Some(nx)) = (prev_any, next_any) {
                            self.notify_write_instrumentation(id, &p, &nx, pv);
                        }
                        if should_flush {
                            self.flush_scope();
                        }
                        return;
                    }
                } else {
                    return;
                }
            }
        }

        loop {
            let (draft, has_ext, prev_val, start_ver, eq) = {
                let inner = self.inner.borrow();
                let Some(node) = inner.node(id) else {
                    return;
                };
                match &node.kind {
                    NodeKind::Atom(a) => (
                        inner.draft.clone(),
                        a.ext.is_some(),
                        a.val.clone(),
                        node.version,
                        a.eq.clone(),
                    ),
                    _ => return,
                }
            };

            if let Some(d) = draft {
                let _ = d.write_atom(self, id, next_val.to_any_val());
                return;
            }

            if has_ext {
                self.write_atom_ext(id, &next_val.to_any_val());
                return;
            }

            if values_equal(&eq, &prev_val, &next_val) {
                return;
            }

            let commit = {
                let mut inner = self.inner.borrow_mut();
                let Some(n) = inner.node_mut(id) else {
                    return;
                };
                match &mut n.kind {
                    NodeKind::Atom(a) => {
                        if a.ext.is_some() || n.version != start_ver {
                            None
                        } else {
                            let pv = a.base_ver;
                            a.val = next_val.clone();
                            a.base_ver = pv + 1;
                            n.version += 1;
                            let subs_head = n.subs_head;
                            if subs_head != NONE {
                                inner.propagate(id, subs_head);
                            }
                            let has_inst =
                                !inner.inst_entries.is_empty() || !inner.write_captures.is_empty();
                            Some((pv, inner.batch_depth == 0 && inner.qh.is_some(), has_inst))
                        }
                    }
                    _ => return,
                }
            };

            let Some((prev_ver, should_flush, has_inst)) = commit else {
                continue;
            };

            if has_inst {
                self.notify_write_instrumentation(
                    id,
                    &prev_val.to_any_val(),
                    &next_val.to_any_val(),
                    prev_ver,
                );
            }
            if should_flush {
                self.flush_scope();
            }
            return;
        }
    }

    fn write_atom_ext(&self, id: NodeId, next_base: &AnyVal) {
        let next_base_slot = ValSlot::from_any(Rc::clone(next_base));
        loop {
            let (prev_base, start_base_ver, prev_eff, start_ver, eq, intents) = {
                let inner = self.inner.borrow();
                let Some(node) = inner.node(id) else { return };
                let NodeKind::Atom(a) = &node.kind else {
                    return;
                };
                let Some(ext) = &a.ext else {
                    drop(inner);
                    self.set_raw(id, next_base_slot);
                    return;
                };
                (
                    Rc::clone(&ext.base_val),
                    ext.base_ver,
                    a.val.clone(),
                    node.version,
                    a.eq.clone(),
                    IntentSnapshot::from_slice(&ext.intents),
                )
            };

            let prev_base_slot = ValSlot::from_any(Rc::clone(&prev_base));
            if values_equal(&eq, &prev_base_slot, &next_base_slot) {
                return;
            }
            let next_eff_any = intents.fold(Rc::clone(next_base));
            let next_eff_slot = ValSlot::from_any(next_eff_any);
            let changed = !values_equal(&eq, &prev_eff, &next_eff_slot);
            // Settlement captures the old effective snapshot before either value changes.
            let capture = self
                .inner
                .borrow()
                .write_captures
                .last()
                .map(|(_, f)| Rc::clone(f));
            if let Some(record) = &capture {
                record(id, &prev_base, next_base, start_base_ver);
            }
            let mut inner = self.inner.borrow_mut();
            let has_inst = !inner.inst_entries.is_empty() || !inner.write_captures.is_empty();
            let Some(n) = inner.node_mut(id) else { return };
            let NodeKind::Atom(a) = &mut n.kind else {
                return;
            };
            let Some(ext) = &mut a.ext else { return };
            if n.version != start_ver
                || ext.base_ver != start_base_ver
                || !intents.matches_updaters(&ext.intents)
            {
                continue;
            }
            ext.base_val = Rc::clone(next_base);
            ext.base_ver += 1;
            a.base_ver = ext.base_ver;
            let prune_after = ext.intents.is_empty() && ext.key.is_none();
            let (flush, displaced) = if changed {
                inner.emit_atom_inner(id, next_eff_slot)
            } else {
                (false, next_eff_slot)
            };
            let pruned = if prune_after
                && let Some(n) = inner.node_mut(id)
                && let NodeKind::Atom(a) = &mut n.kind
            {
                a.maybe_prune_ext()
            } else {
                None
            };
            drop(inner);
            drop((displaced, pruned));
            if capture.is_none() && has_inst {
                self.notify_write_instrumentation(id, &prev_base, next_base, start_base_ver);
            }
            if flush {
                self.flush_scope();
            }
            return;
        }
    }

    fn apply_atom_effective_value(&self, id: NodeId, next_eff: ValSlot) {
        {
            let mut inner = self.inner.borrow_mut();
            if let Some(n) = inner.node_mut(id)
                && let NodeKind::Atom(a) = &mut n.kind
                && matches!(a.eq, EqFn::PureScalar)
            {
                if a.val.scalar_eq(&next_eff) {
                    return;
                }
                let (should_flush, _) = inner.emit_atom_inner(id, next_eff);
                drop(inner);
                if should_flush {
                    self.flush_scope();
                }
                return;
            }
        }
        let (prev_eff, eq) = {
            let inner = self.inner.borrow();
            let Some(node) = inner.node(id) else {
                return;
            };
            match &node.kind {
                NodeKind::Atom(a) => (a.val.clone(), a.eq.clone()),
                _ => return,
            }
        };

        if values_equal(&eq, &prev_eff, &next_eff) {
            return;
        }

        let (should_flush, displaced) = self.inner.borrow_mut().emit_atom_inner(id, next_eff);
        drop(displaced);
        if should_flush {
            self.flush_scope();
        }
    }

    /// Subscribes to changes of `sig`, returning an RAII [`Subscription`] guard that auto-cancels
    /// on `Drop`.
    ///
    /// Does not invoke `listener` eagerly. In [`ScopeMode::Ssr`], returns a no-op subscription.
    pub fn subscribe<T: 'static>(
        &self,
        sig: impl Into<Signal<T>>,
        listener: impl Fn(&T) + 'static,
    ) -> Subscription {
        let target = sig.into().id;
        if self.inner.borrow().batch_depth < 0 {
            return Subscription::noop();
        }

        // Initial pull if needed before linking so we record the fresh baseline version
        let initial_flags = match self.inner.borrow().node(target) {
            Some(n) => n.flags,
            None => return Subscription::noop(),
        };
        if (initial_flags & F_CHECK_MASK) != 0
            && self.untracked(|| self.pull(target, initial_flags)).is_err()
        {
            return Subscription::noop();
        }

        let erased_listener: ErasedEffectFn = Rc::new(move |val: &dyn Any| {
            if let Some(typed) = val.downcast_ref::<T>() {
                listener(typed);
            }
        });

        let mut pending_hooks = Vec::new();
        let (eff_id, link_idx) = {
            let mut inner = self.inner.borrow_mut();
            let Some(t_ver) = inner.node(target).map(|n| n.version) else {
                return Subscription::noop();
            };
            let eff_id = inner.alloc_node(Node {
                flags: F_IS_EFFECT,
                version: 0,
                mark: 0,
                subs_head: NONE,
                subs_tail: NONE,
                kind: NodeKind::Effect(EffectData {
                    listener: None,
                    dep_link: NONE,
                    next_queued: NONE,
                }),
            });
            let link_idx = inner.alloc_link(Link {
                dep_idx: target.index,
                dep_gen: target.generation,
                sub_idx: eff_id.index,
                sub_gen: eff_id.generation,
                ver: t_ver,
                prev_dep: NONE,
                next_dep: NONE,
                prev_sub: NONE,
                next_sub: NONE,
            });
            if let Some(en) = inner.node_mut(eff_id)
                && let NodeKind::Effect(ef) = &mut en.kind
            {
                ef.dep_link = link_idx;
            }
            inner.link_sub_collect(link_idx, &mut pending_hooks);
            (eff_id, link_idx)
        };

        // Install the cancellation guard before the first user callback can unwind.
        let subscription = self.subscription_guard(eff_id);
        if !pending_hooks.is_empty() {
            self.fire_pending_hooks(pending_hooks);
        }

        // Re-check if promoting unwatched computed marked it dirty/pending
        let post_flags = self.inner.borrow().node(target).map_or(0, |n| n.flags);
        if (post_flags & (F_DIRTY | F_PENDING)) != 0
            && self.untracked(|| self.pull(target, post_flags)).is_err()
        {
            return Subscription::noop();
        }
        {
            let mut inner = self.inner.borrow_mut();
            let Some(version) = inner.node(target).map(|n| n.version) else {
                return Subscription::noop();
            };
            let Some(NodeKind::Effect(effect)) = inner.node_mut(eff_id).map(|n| &mut n.kind) else {
                return Subscription::noop();
            };
            effect.listener = Some(erased_listener);
            inner.link_mut(link_idx).ver = version;
        }
        subscription
    }

    fn subscription_guard(&self, eff_id: NodeId) -> Subscription {
        let weak_scope = self.downgrade();
        Subscription::for_node(
            eff_id,
            Box::new(move || {
                let Some(scope_clone) = weak_scope.upgrade() else {
                    return;
                };
                let mut hooks = Vec::new();
                let retired = scope_clone
                    .inner
                    .borrow_mut()
                    .retire_effect(eff_id, &mut hooks);
                drop(retired);
                if !hooks.is_empty() {
                    scope_clone.fire_pending_hooks(hooks);
                }
            }),
        )
    }

    /// Registers an auto-tracking side effect that runs eagerly once and re-runs whenever any
    /// signal read through [`EvalContext`] changes.
    ///
    /// Any returned [`CleanupFn`] runs before the next re-execution and upon disposal. In
    /// [`ScopeMode::Ssr`], returns a no-op subscription without invoking `f`.
    pub fn effect(
        &self,
        f: impl Fn(&EvalContext<'_>) -> Option<CleanupFn> + 'static,
    ) -> Subscription {
        if self.inner.borrow().batch_depth < 0 {
            return Subscription::noop();
        }
        let cleanup_slot: Rc<RefCell<Option<CleanupFn>>> = Rc::new(RefCell::new(None));
        let active = Rc::new(core::cell::Cell::new(true));
        let run_ver = Rc::new(core::cell::Cell::new(0u64));

        let cl_runner = Rc::clone(&cleanup_slot);
        let act_runner = Rc::clone(&active);
        let ver_runner = Rc::clone(&run_ver);
        let runner = self.computed_with(
            move |cx, _| {
                let prev_cleanup = cl_runner.take();
                if let Some(prev_cleanup) = prev_cleanup {
                    cx.untracked(|_| prev_cleanup());
                }
                if !act_runner.get() {
                    return ver_runner.get();
                }
                if let Some(next_cleanup) = f(cx) {
                    if act_runner.get() {
                        drop(cl_runner.replace(Some(next_cleanup)));
                    } else {
                        cx.untracked(|_| next_cleanup());
                    }
                }
                ver_runner.update(|v| v + 1);
                ver_runner.get()
            },
            ComputedOptions::new().equals(|a, b| a == b),
        );
        if let Some(n) = self.inner.borrow_mut().node_mut(runner.id) {
            n.flags |= F_USER_EFFECT;
        }

        let sub = {
            let weak_fail = self.downgrade();
            let fail_guard = DropGuard::new(
                (Rc::clone(&active), Rc::clone(&cleanup_slot)),
                |(act, cl)| {
                    act.set(false);
                    if let Some(sc) = weak_fail.upgrade() {
                        let _ = sc.dispose(runner);
                    }
                    if let Some(c) = cl.take() {
                        run_contained(c);
                    }
                },
            );
            let sub = self.subscribe(runner, |_| {});
            drop(DropGuard::dismiss(fail_guard));
            sub
        };

        let weak_sc = self.downgrade();
        let sub_cell = RefCell::new(Some(sub));
        Subscription::new(Box::new(move || {
            active.set(false);
            if let Some(mut s) = sub_cell.take() {
                s.unsubscribe();
            }
            if let Some(sc) = weak_sc.upgrade() {
                let _ = sc.dispose(runner);
            }
            if let Some(c) = cleanup_slot.take() {
                run_contained(c);
            }
        }))
    }

    /// Subscribes to a derived slice of `sig` produced by `selector`, invoking `listener` only
    /// when the selected `R` value changes (by `PartialEq`).
    ///
    /// Automatically disposes the internal derived [`Computed<R>`] when the returned
    /// [`Subscription`] is dropped.
    pub fn subscribe_selected<T: 'static, R: PartialEq + 'static>(
        &self,
        sig: impl Into<Signal<T>>,
        selector: impl Fn(&T) -> R + 'static,
        listener: impl Fn(&R) + 'static,
    ) -> Subscription {
        let sig = sig.into();
        {
            let inner = self.inner.borrow();
            if inner.batch_depth < 0 || inner.disposed || inner.node(sig.id).is_none() {
                return Subscription::noop();
            }
        }
        let derived = self.computed(move |cx| cx.with(sig, &selector));
        let sub = {
            let weak_fail = self.downgrade();
            let fail_guard = DropGuard::new(derived, |comp| {
                if let Some(sc) = weak_fail.upgrade() {
                    let _ = sc.dispose(comp);
                }
            });
            let sub = self.subscribe(derived, listener);
            let _ = DropGuard::dismiss(fail_guard);
            sub
        };
        if !sub.is_active() {
            let _ = self.dispose(derived);
            return Subscription::noop();
        }
        let weak_sc = self.downgrade();
        let sub_cell = RefCell::new(Some(sub));
        Subscription::new(Box::new(move || {
            if let Some(mut s) = sub_cell.take() {
                s.unsubscribe();
            }
            if let Some(sc) = weak_sc.upgrade() {
                let _ = sc.dispose(derived);
            }
        }))
    }

    /// Separates a pure tracked computation (`track`) with `PartialEq` early-cutoff from an
    /// untracked side effect (`run`).
    ///
    /// `run` executes eagerly once with `(&initial, None)`, and on every subsequent change of
    /// `track` with `(&next, Some(&prev))`. Any returned [`CleanupFn`] runs before the next
    /// invocation and upon disposal. Dropping the returned [`Subscription`] automatically
    /// disposes the internal [`Computed<V>`].
    pub fn split_effect<V: PartialEq + 'static>(
        &self,
        track: impl Fn(&EvalContext<'_>) -> V + 'static,
        run: impl Fn(&V, Option<&V>) -> Option<CleanupFn> + 'static,
    ) -> Subscription {
        {
            let inner = self.inner.borrow();
            if inner.batch_depth < 0 || inner.disposed {
                return Subscription::noop();
            }
        }
        let tracked = self.computed(track);
        let init_rc = {
            let weak_fail = self.downgrade();
            let fail_guard = DropGuard::new(tracked, |comp| {
                if let Some(sc) = weak_fail.upgrade() {
                    let _ = sc.dispose(comp);
                }
            });
            let res = self.untracked(|| self.try_get_rc(tracked));
            let _ = DropGuard::dismiss(fail_guard);
            let Ok(rc) = res else {
                let _ = self.dispose(tracked);
                return Subscription::noop();
            };
            rc
        };

        let run = Rc::new(run);
        let prev_val: Rc<RefCell<Option<Rc<V>>>> = Rc::new(RefCell::new(Some(Rc::clone(&init_rc))));
        let cleanup_slot: Rc<RefCell<Option<CleanupFn>>> = Rc::new(RefCell::new(None));
        let active = Rc::new(core::cell::Cell::new(true));

        let weak_cb = self.downgrade();
        let run_cb = Rc::clone(&run);
        let prev_cb = Rc::clone(&prev_val);
        let cl_cb = Rc::clone(&cleanup_slot);
        let act_cb = Rc::clone(&active);

        let sub = self.subscribe(tracked, move |_| {
            if !act_cb.get() {
                return;
            }
            let Some(sc) = weak_cb.upgrade() else {
                return;
            };
            if let Some(prev_cleanup) = cl_cb.take() {
                sc.untracked(prev_cleanup);
            }
            if !act_cb.get() {
                return;
            }
            let Ok(next_rc) = sc.untracked(|| sc.try_get_rc(tracked)) else {
                return;
            };
            let prev = prev_cb.replace(Some(Rc::clone(&next_rc)));
            if let Some(next_cleanup) = sc.untracked(|| run_cb(&next_rc, prev.as_deref())) {
                if act_cb.get() {
                    drop(cl_cb.replace(Some(next_cleanup)));
                } else {
                    sc.untracked(next_cleanup);
                }
            }
        });

        let weak_sc = self.downgrade();
        let sub_cell = RefCell::new(Some(sub));
        let guard_sub = {
            let active = Rc::clone(&active);
            let cleanup_slot = Rc::clone(&cleanup_slot);
            Subscription::new(Box::new(move || {
                active.set(false);
                if let Some(mut s) = sub_cell.take() {
                    s.unsubscribe();
                }
                if let Some(sc) = weak_sc.upgrade() {
                    let _ = sc.dispose(tracked);
                }
                if let Some(c) = cleanup_slot.take() {
                    run_contained(c);
                }
            }))
        };

        // Run initial side effect inside a batch so `cleanup_slot` is installed before any
        // synchronous write triggered by `run` flushes downstream updates.
        self.batch(|| {
            if let Some(init_cleanup) = self.untracked(|| run(&init_rc, None)) {
                if active.get() {
                    drop(cleanup_slot.replace(Some(init_cleanup)));
                } else {
                    self.untracked(init_cleanup);
                }
            }
        });

        guard_sub
    }

    /// Watches `sig` for changes, invoking `cb(prev, next)` with optional cleanup support.
    ///
    /// When `options.immediate` is `true`, `cb(None, &current)` runs eagerly upon registration.
    /// Subsequent changes invoke `cb(Some(&prev), &next)` outside any dependency tracking.
    pub fn watch<T: 'static>(
        &self,
        sig: impl Into<Signal<T>>,
        cb: impl Fn(Option<&T>, &T) -> Option<CleanupFn> + 'static,
        options: WatchOptions,
    ) -> Subscription {
        let sig = sig.into();
        {
            let inner = self.inner.borrow();
            if inner.batch_depth < 0 || inner.disposed {
                return Subscription::noop();
            }
        }
        let Ok(init_rc) = self.untracked(|| self.try_get_rc(sig)) else {
            return Subscription::noop();
        };

        let cb = Rc::new(cb);
        let prev_val: Rc<RefCell<Option<Rc<T>>>> = Rc::new(RefCell::new(Some(Rc::clone(&init_rc))));
        let cleanup_slot: Rc<RefCell<Option<CleanupFn>>> = Rc::new(RefCell::new(None));
        let active = Rc::new(core::cell::Cell::new(true));

        let weak_cb = self.downgrade();
        let cb_sub = Rc::clone(&cb);
        let prev_cb = Rc::clone(&prev_val);
        let cl_cb = Rc::clone(&cleanup_slot);
        let act_cb = Rc::clone(&active);

        let sub = self.subscribe(sig, move |_| {
            if !act_cb.get() {
                return;
            }
            let Some(sc) = weak_cb.upgrade() else {
                return;
            };
            if let Some(prev_cleanup) = cl_cb.take() {
                sc.untracked(prev_cleanup);
            }
            if !act_cb.get() {
                return;
            }
            let Ok(next_rc) = sc.untracked(|| sc.try_get_rc(sig)) else {
                return;
            };
            let prev = prev_cb.replace(Some(Rc::clone(&next_rc)));
            if let Some(next_cleanup) = sc.untracked(|| cb_sub(prev.as_deref(), &next_rc)) {
                if act_cb.get() {
                    drop(cl_cb.replace(Some(next_cleanup)));
                } else {
                    sc.untracked(next_cleanup);
                }
            }
        });

        let sub_cell = RefCell::new(Some(sub));
        let guard_sub = {
            let active = Rc::clone(&active);
            let cleanup_slot = Rc::clone(&cleanup_slot);
            Subscription::new(Box::new(move || {
                active.set(false);
                if let Some(mut s) = sub_cell.take() {
                    s.unsubscribe();
                }
                if let Some(c) = cleanup_slot.take() {
                    run_contained(c);
                }
            }))
        };

        if options.immediate {
            self.batch(|| {
                if let Some(init_cleanup) = self.untracked(|| cb(None, &init_rc)) {
                    if active.get() {
                        drop(cleanup_slot.replace(Some(init_cleanup)));
                    } else {
                        self.untracked(init_cleanup);
                    }
                }
            });
        }

        guard_sub
    }

    /// Registers an `on_watched` hook on `sig` invoked when it transitions `0 -> 1` active
    /// subscribers, returning an RAII [`HookGuard`].
    pub fn on_watched<T: 'static>(
        &self,
        sig: impl Into<Signal<T>>,
        hook: impl Fn() -> Option<CleanupFn> + 'static,
    ) -> HookGuard {
        let dep = sig.into().id;
        let (token, rejected) = {
            let mut inner = self.inner.borrow_mut();
            let tok = inner.alloc_token();
            let rejected = inner.add_hook_entry(dep, tok, Some(Rc::new(hook)), None);
            (tok, rejected)
        };
        drop(rejected);
        let weak_sc = self.downgrade();
        HookGuard::from_cancel(Box::new(move || {
            let Some(sc) = weak_sc.upgrade() else {
                return;
            };
            let removed = {
                let mut inner = sc.inner.borrow_mut();
                let mut dropped = Vec::new();
                let remove_entry = if let Some(e) = inner.hooks.get_mut(&dep) {
                    let mut i = 0;
                    while i < e.watched.len() {
                        if e.watched[i].0 == token {
                            dropped.push(e.watched.swap_remove(i));
                        } else {
                            i += 1;
                        }
                    }
                    e.watched.is_empty() && e.unwatched.is_empty() && e.cleanups.is_empty()
                } else {
                    false
                };
                if remove_entry {
                    let entry = inner.hooks.remove(&dep);
                    if let Some(n) = inner.node_mut(dep) {
                        n.flags &= !F_HAS_HOOKS;
                    }
                    (dropped, entry)
                } else {
                    (dropped, None)
                }
            };
            drop(removed);
        }))
    }

    /// Registers an `on_unwatched` hook on `sig` invoked when it transitions `1 -> 0` active
    /// subscribers, returning an RAII [`HookGuard`].
    pub fn on_unwatched<T: 'static>(
        &self,
        sig: impl Into<Signal<T>>,
        hook: impl Fn() + 'static,
    ) -> HookGuard {
        let dep = sig.into().id;
        let (token, rejected) = {
            let mut inner = self.inner.borrow_mut();
            let tok = inner.alloc_token();
            let rejected = inner.add_hook_entry(dep, tok, None, Some(Rc::new(hook)));
            (tok, rejected)
        };
        drop(rejected);
        let weak_sc = self.downgrade();
        HookGuard::from_cancel(Box::new(move || {
            let Some(sc) = weak_sc.upgrade() else {
                return;
            };
            let removed = {
                let mut inner = sc.inner.borrow_mut();
                let mut dropped = Vec::new();
                let remove_entry = if let Some(e) = inner.hooks.get_mut(&dep) {
                    let mut i = 0;
                    while i < e.unwatched.len() {
                        if e.unwatched[i].0 == token {
                            dropped.push(e.unwatched.swap_remove(i));
                        } else {
                            i += 1;
                        }
                    }
                    e.watched.is_empty() && e.unwatched.is_empty() && e.cleanups.is_empty()
                } else {
                    false
                };
                if remove_entry {
                    let entry = inner.hooks.remove(&dep);
                    if let Some(n) = inner.node_mut(dep) {
                        n.flags &= !F_HAS_HOOKS;
                    }
                    (dropped, entry)
                } else {
                    (dropped, None)
                }
            };
            drop(removed);
        }))
    }

    /// Begins an RAII batch that coalesces all writes until the returned [`BatchGuard`] is
    /// dropped.
    pub fn batch_guard(&self) -> BatchGuard<'_> {
        self.inner.borrow_mut().batch_depth += 1;
        BatchGuard { scope: self }
    }

    /// Coalesces multiple writes into a single glitch-free flush upon return (even on panic).
    pub fn batch<R>(&self, f: impl FnOnce() -> R) -> R {
        let _guard = self.batch_guard();
        f()
    }

    /// Runs `f` with dependency tracking temporarily suspended.
    pub fn untracked<R>(&self, f: impl FnOnce() -> R) -> R {
        let prev = self.inner.borrow_mut().active_sub.take();
        let _guard = DropGuard::new(prev, |p| {
            self.inner.borrow_mut().active_sub = p;
        });
        f()
    }

    /// Explicitly disposes a dynamic atom or computed node, releasing its arena slot and
    /// unlinking any dependencies.
    pub fn dispose<T: 'static>(&self, sig: impl Into<Signal<T>>) -> bool {
        self.dispose_id(sig.into().id)
    }

    /// Explicitly disposes a dynamic node by its type-erased [`NodeId`].
    pub fn dispose_id(&self, id: NodeId) -> bool {
        let mut pending_hooks = Vec::new();
        let disposed = {
            let mut inner = self.inner.borrow_mut();
            let flags = match inner.node(id) {
                Some(n) => n.flags,
                None => return false,
            };
            // A disposed scope abandons its flush queue and unwatches signals as it disposes them.
            if (flags & F_IS_EFFECT) != 0 && !inner.disposed {
                let retired = inner.retire_effect(id, &mut pending_hooks);
                drop(inner);
                drop(retired);
                self.fire_pending_hooks(pending_hooks);
                return (flags & F_DISPOSED) == 0;
            }
            if (flags & F_IS_COMPUTED) != 0 {
                // An unwatched descendant may cache a transitive root beyond this node.
                inner.computed_disposals += 1;
                let watched = (flags & F_UNWATCHED) == 0;
                let mut cur = match &mut inner.node_mut(id).expect("alive").kind {
                    NodeKind::Computed(c) => core::mem::replace(&mut c.deps, NONE),
                    _ => NONE,
                };
                while cur != NONE {
                    let nx = inner.link(cur).next_dep;
                    if watched {
                        inner.unlink_sub_collect(cur, &mut pending_hooks);
                    }
                    inner.free_link(cur);
                    cur = nx;
                }
            }
            // Detach any remaining subscriber links pointing to this node
            let mut sub_cur = inner.node(id).map_or(NONE, |n| n.subs_head);
            if sub_cur != NONE {
                inner.propagate(id, sub_cur);
            }
            while sub_cur != NONE {
                let nx = inner.link(sub_cur).next_sub;
                inner.unlink_sub_collect(sub_cur, &mut pending_hooks);
                sub_cur = nx;
            }
            if let Some(old_key) = inner.keyed_rev.remove(&id)
                && inner.keyed.get(&old_key) == Some(&id)
            {
                inner.keyed.remove(&old_key);
            }
            inner.labels.remove(&id);
            inner.retire_node(id)
        };
        {
            // Keep the old generation's hooks until its last unwatch event is delivered, but not
            // until effects run: a companion's hook also tracks whether its node still exists.
            let _remove = DropGuard::new(id, |id| {
                let entry = self.inner.borrow_mut().hooks.remove(&id);
                drop(entry);
            });
            if !pending_hooks.is_empty() {
                self.fire_pending_hooks(pending_hooks);
            }
        }
        drop(disposed);
        let should_flush = {
            let inner = self.inner.borrow();
            inner.batch_depth == 0 && inner.qh.is_some()
        };
        if should_flush {
            run_contained(|| self.flush_scope());
        }
        true
    }

    /// Returns `true` if [`Self::dispose_scope`] has been called on this scope.
    pub fn is_disposed(&self) -> bool {
        self.inner.borrow().disposed
    }

    /// Returns a point-in-time snapshot of all live nodes in this scope's reactive graph.
    ///
    /// Internal backing subscriptions created by [`Self::effect`] are excluded so each user effect
    /// is reported once with [`GraphNodeKind::Effect`].
    pub fn inspect_graph(&self) -> Vec<GraphNodeInfo> {
        let inner = self.inner.borrow();
        if inner.disposed {
            return Vec::new();
        }
        let sid = inner.scope_id;
        let mut result = Vec::new();
        for (idx, slot) in inner.nodes.iter().enumerate() {
            let Some(node) = slot.node.as_ref() else {
                continue;
            };
            let id = NodeId {
                scope_id: sid,
                index: idx as u32,
                generation: slot.generation,
            };
            if let NodeKind::Effect(eff) = &node.kind
                && eff.dep_link != NONE
                && let Some(link) = inner
                    .links
                    .get(eff.dep_link as usize)
                    .and_then(Option::as_ref)
                && inner
                    .node(link.dep_id(sid))
                    .is_some_and(|dep| (dep.flags & F_USER_EFFECT) != 0)
            {
                continue;
            }
            let kind = match &node.kind {
                NodeKind::Atom(_) => GraphNodeKind::Atom,
                NodeKind::Computed(_) => {
                    if (node.flags & F_USER_EFFECT) != 0 {
                        GraphNodeKind::Effect
                    } else {
                        GraphNodeKind::Computed
                    }
                }
                NodeKind::Effect(_) => GraphNodeKind::Subscription,
            };
            let state = if (node.flags & F_DISPOSED) != 0 {
                GraphNodeState::Disposed
            } else if (node.flags & F_ERROR) != 0 {
                GraphNodeState::Error
            } else if (node.flags & F_DIRTY) != 0 {
                GraphNodeState::Dirty
            } else if (node.flags & F_PENDING) != 0 {
                GraphNodeState::Pending
            } else {
                GraphNodeState::Clean
            };
            let mut dependencies = Vec::new();
            match &node.kind {
                NodeKind::Atom(_) => {}
                NodeKind::Computed(comp) => {
                    let mut cur = comp.deps;
                    while cur != NONE {
                        if let Some(link) = inner.links.get(cur as usize).and_then(Option::as_ref) {
                            dependencies.push(link.dep_id(sid));
                            cur = link.next_dep;
                        } else {
                            break;
                        }
                    }
                }
                NodeKind::Effect(eff) => {
                    if eff.dep_link != NONE
                        && let Some(link) = inner
                            .links
                            .get(eff.dep_link as usize)
                            .and_then(Option::as_ref)
                    {
                        dependencies.push(link.dep_id(sid));
                    }
                }
            }
            let mut subscribers = Vec::new();
            let is_user_effect = (node.flags & F_USER_EFFECT) != 0;
            let mut sub_cur = node.subs_head;
            while sub_cur != NONE {
                if let Some(link) = inner.links.get(sub_cur as usize).and_then(Option::as_ref) {
                    let sub_id = link.sub_id(sid);
                    let skip = is_user_effect
                        && inner
                            .node(sub_id)
                            .is_some_and(|s| matches!(s.kind, NodeKind::Effect(_)));
                    if !skip {
                        subscribers.push(sub_id);
                    }
                    sub_cur = link.next_sub;
                } else {
                    break;
                }
            }
            let optimistic_layers = match &node.kind {
                NodeKind::Atom(atom) => atom
                    .ext
                    .as_ref()
                    .map_or_default(|ext| ext.intents.iter().map(|i| i.layer_seq).collect()),
                NodeKind::Computed(_) | NodeKind::Effect(_) => Vec::new(),
            };
            result.push(GraphNodeInfo {
                id,
                kind,
                label: inner.labels.get(&id).cloned(),
                state,
                version: node.version,
                dependencies,
                subscribers,
                optimistic_layers,
            });
        }
        result
    }

    /// Exports the live reactive dependency graph as a Mermaid `graph LR` diagram.
    #[must_use]
    pub fn to_mermaid(&self) -> String {
        crate::export::format_graph_mermaid(&self.inspect_graph())
    }

    /// Exports the live reactive dependency graph as a Graphviz DOT `digraph zwire` diagram.
    #[must_use]
    pub fn to_dot(&self) -> String {
        crate::export::format_graph_dot(&self.inspect_graph())
    }

    /// Disposes the entire scope, cascading bottom-up LIFO through all live owners, running all
    /// cleanups and unwatch hooks, and releasing all live arena nodes. Safe to call repeatedly.
    pub fn dispose_scope(&self) {
        let (parent, root_owners): (_, Vec<OwnerId>) = {
            let mut inner = self.inner.borrow_mut();
            if inner.disposed {
                return;
            }
            inner.disposed = true;
            let sid = inner.scope_id;
            let owners = inner
                .owners
                .iter()
                .enumerate()
                .filter_map(|(idx, slot)| {
                    slot.owner.as_ref().and_then(|o| {
                        (o.parent.is_none() && !o.disposed).then_some(OwnerId {
                            scope_id: sid,
                            index: idx as u32,
                            generation: slot.generation,
                        })
                    })
                })
                .collect();
            (inner.parent.take(), owners)
        };
        detach_from_parent(parent);

        // Finish the teardown even if user code panics: a second call returns immediately.
        let mut panics = CallbackPanics::default();
        let mut nodes = CallbackPanics::default();
        panics.run(|| {
            self.batch(|| {
                for oid in root_owners.into_iter().rev() {
                    nodes.run(|| self.dispose_owner(oid));
                }

                let live_ids: Vec<NodeId> = {
                    let inner = self.inner.borrow();
                    let sid = inner.scope_id;
                    inner
                        .nodes
                        .iter()
                        .enumerate()
                        .filter_map(|(idx, slot)| {
                            slot.node.as_ref().map(|_| NodeId {
                                scope_id: sid,
                                index: idx as u32,
                                generation: slot.generation,
                            })
                        })
                        .collect()
                };
                for id in live_ids.into_iter().rev() {
                    nodes.run(|| {
                        let _ = self.dispose_id(id);
                    });
                }
                nodes.finish();
            });
        });

        let (
            remaining_hooks,
            flush_hooks,
            write_captures,
            inst_entries,
            hydrated,
            extensions,
            mut teardowns,
            scheduler,
        ) = {
            let mut inner = self.inner.borrow_mut();
            inner.qh = None;
            inner.qt = None;
            inner.sched_pending = false;
            let flush_hooks = core::mem::take(&mut inner.flush_hooks);
            let write_captures = core::mem::take(&mut inner.write_captures);
            let inst_entries = core::mem::take(&mut inner.inst_entries);
            inner.keyed.clear();
            inner.keyed_rev.clear();
            inner.labels.clear();
            let hydrated = core::mem::take(&mut inner.hydrated);
            let remaining_hooks = core::mem::take(&mut inner.hooks);
            let extensions = inner.extensions.take();
            let teardowns = core::mem::take(&mut inner.teardowns);
            let scheduler = inner.scheduler.take();
            (
                remaining_hooks,
                flush_hooks,
                write_captures,
                inst_entries,
                hydrated,
                extensions,
                teardowns,
                scheduler,
            )
        };
        panics.run(|| {
            drop((
                flush_hooks,
                write_captures,
                inst_entries,
                hydrated,
                extensions,
                scheduler,
            ));
        });
        while let Some(teardown) = teardowns.pop() {
            panics.run(|| self.untracked(|| teardown.run()));
        }
        for (_, entry) in remaining_hooks {
            for cleanup in entry.cleanups {
                panics.run(|| self.untracked(cleanup));
            }
        }
        panics.finish();
    }

    pub(crate) fn alloc_owner(&self, parent: Option<OwnerId>) -> OwnerId {
        let mut inner = self.inner.borrow_mut();
        let parent_disposed =
            inner.disposed || parent.is_some_and(|pid| inner.owner(pid).is_none_or(|p| p.disposed));
        if parent_disposed {
            return OwnerId {
                scope_id: inner.scope_id,
                index: u32::MAX,
                generation: 0,
            };
        }
        let oid = inner.alloc_owner_node(OwnerNode {
            parent: None,
            children: Teardowns::default(),
            nodes: Vec::new(),
            subs: Vec::new(),
            cleanups: Vec::new(),
            disposed: false,
        });
        if let Some(pid) = parent
            && let Some(key) = inner.owner_mut(pid).map(|p| p.children.push(oid))
            && let Some(o) = inner.owner_mut(oid)
        {
            o.parent = Some((pid, key));
        }
        oid
    }

    pub(crate) fn owner_is_disposed(&self, id: OwnerId) -> bool {
        self.inner.borrow().owner(id).is_none_or(|o| o.disposed)
    }

    pub(crate) fn owner_track_node(&self, owner: OwnerId, node: NodeId) {
        let dispose_now = {
            let mut inner = self.inner.borrow_mut();
            match inner.owner_mut(owner) {
                Some(o) if !o.disposed => {
                    if !is_sweep_due(&o.nodes) {
                        o.nodes.push(node);
                        return;
                    }
                    let mut nodes = core::mem::take(&mut o.nodes);
                    drop(sweep(&mut nodes, |&id| inner.node(id).is_some()));
                    nodes.push(node);
                    if let Some(o) = inner.owner_mut(owner) {
                        o.nodes = nodes;
                    }
                    false
                }
                _ => true,
            }
        };
        if dispose_now {
            let _ = self.dispose_id(node);
        }
    }

    pub(crate) fn owner_track_sub(&self, owner: OwnerId, mut sub: Subscription) {
        if !sub.is_active() {
            return;
        }
        let ended = {
            let mut inner = self.inner.borrow_mut();
            match inner.owner_mut(owner) {
                Some(o) if !o.disposed => {
                    if !is_sweep_due(&o.subs) {
                        o.subs.push(sub);
                        return;
                    }
                    let mut subs = core::mem::take(&mut o.subs);
                    let ended = sweep(&mut subs, |sub| {
                        sub.node().is_none_or(|id| inner.node(id).is_some())
                    });
                    subs.push(sub);
                    if let Some(o) = inner.owner_mut(owner) {
                        o.subs = subs;
                    }
                    ended
                }
                _ => {
                    drop(inner);
                    sub.unsubscribe();
                    return;
                }
            }
        };
        drop(ended);
    }

    pub(crate) fn owner_on_cleanup(&self, owner: OwnerId, cleanup: CleanupFn) {
        let run_now = {
            let mut inner = self.inner.borrow_mut();
            match inner.owner_mut(owner) {
                Some(o) if !o.disposed => {
                    o.cleanups.push(cleanup);
                    return;
                }
                _ => true,
            }
        };
        if run_now {
            self.untracked(|| run_contained(cleanup));
        }
    }

    pub(crate) fn dispose_owner(&self, owner: OwnerId) {
        let children = {
            let mut inner = self.inner.borrow_mut();
            let parent = {
                let Some(o) = inner.owner_mut(owner) else {
                    return;
                };
                if o.disposed {
                    return;
                }
                o.disposed = true;
                o.parent.take()
            };
            if let Some((pid, key)) = parent
                && let Some(p) = inner.owner_mut(pid)
            {
                let _ = p.children.remove(key);
            }
            match inner.owner_mut(owner) {
                Some(o) => core::mem::take(&mut o.children),
                None => return,
            }
        };

        self.batch(|| {
            let mut panics = CallbackPanics::default();
            let mut children = children;
            while let Some(child) = children.pop() {
                panics.run(|| self.dispose_owner(child));
            }
            if let Some(retired) = self.retire_owner(owner) {
                let drain_all = |o: &mut OwnerNode, panics: &mut CallbackPanics| {
                    while let Some(mut sub) = o.subs.pop() {
                        panics.run(|| sub.unsubscribe());
                    }
                    while let Some(cleanup) = o.cleanups.pop() {
                        panics.run(|| self.untracked(cleanup));
                    }
                    while let Some(id) = o.nodes.pop() {
                        panics.run(|| {
                            let _ = self.dispose_id(id);
                        });
                    }
                };
                // Without `std` a panic unwinds through `run`; release the rest regardless.
                let mut guard = DropGuard::new(retired, |mut retired| {
                    drain_all(&mut retired, &mut CallbackPanics::default());
                });
                drain_all(&mut guard, &mut panics);
                drop(DropGuard::dismiss(guard));
            }
            panics.finish();
        });
    }

    fn retire_owner(&self, owner: OwnerId) -> Option<OwnerNode> {
        let mut inner = self.inner.borrow_mut();
        let sid = inner.scope_id;
        let slot = inner.owners.get_mut(owner.index as usize)?;
        if owner.scope_id != sid || slot.generation != owner.generation {
            return None;
        }
        let retired = slot.owner.take();
        slot.generation = slot.generation.wrapping_add(1).max(1);
        inner.free_owners.push(owner.index);
        retired
    }

    /// Returns the number of currently live nodes (atoms + computeds + active effects) in the
    /// arena.
    pub fn live_node_count(&self) -> usize {
        self.inner
            .borrow()
            .nodes
            .iter()
            .filter(|s| s.node.is_some())
            .count()
    }

    /// Slots allocated for children and `on_dispose` callbacks.
    #[cfg(test)]
    pub(crate) fn teardown_slot_count(&self) -> usize {
        self.inner.borrow().teardowns.slot_count()
    }

    /// Nodes and subscriptions an owner still lists.
    #[cfg(test)]
    pub(crate) fn owned_entry_count(&self, id: OwnerId) -> usize {
        let inner = self.inner.borrow();
        inner.owner(id).map_or(0, |o| o.nodes.len() + o.subs.len())
    }

    // -----------------------------------------------------------------------
    // Pull / Update / Drain Engine
    // -----------------------------------------------------------------------

    fn fire_pending_hooks(&self, pending: Vec<(NodeId, bool)>) {
        self.untracked(|| {
            let mut panics = CallbackPanics::default();
            for (dep, is_watched) in pending {
                if is_watched {
                    let cbs: Vec<WatchedCallback> = {
                        let inner = self.inner.borrow();
                        match inner.hooks.get(&dep) {
                            Some(e) => e.watched.iter().map(|(_, f)| Rc::clone(f)).collect(),
                            None => continue,
                        }
                    };
                    for cb in cbs {
                        if let Some(cleanup) = cb() {
                            let mut inner = self.inner.borrow_mut();
                            if inner.node(dep).is_some_and(|n| n.subs_head != NONE)
                                && let Some(entry) = inner.hooks.get_mut(&dep)
                            {
                                entry.cleanups.push(cleanup);
                            } else {
                                drop(inner);
                                cleanup();
                            }
                        }
                    }
                } else {
                    let (cleanups, unwatched): (Vec<CleanupFn>, Vec<UnwatchedCallback>) = {
                        let mut inner = self.inner.borrow_mut();
                        match inner.hooks.get_mut(&dep) {
                            Some(e) => {
                                let cls = core::mem::take(&mut e.cleanups);
                                let uws = e.unwatched.iter().map(|(_, f)| Rc::clone(f)).collect();
                                (cls, uws)
                            }
                            None => continue,
                        }
                    };
                    for c in cleanups {
                        panics.run(c);
                    }
                    for u in unwatched {
                        panics.run(|| u());
                    }
                }
            }
            panics.finish();
        });
    }

    fn update_computed(&self, id: NodeId) -> Result<(), CoreError> {
        const MAX_EQ_RETRIES: usize = 64;

        for attempt in 0..MAX_EQ_RETRIES {
            let (pf, eval_cyc, prev_sub, compute_fn, prev_val, eq) = {
                let mut inner = self.inner.borrow_mut();
                let pf = match inner.node(id) {
                    Some(n) if matches!(n.kind, NodeKind::Computed(_)) => n.flags,
                    _ => return Err(CoreError::Disposed),
                };
                if (pf & F_RECURSED_CHECK) != 0 {
                    return Err(CoreError::Cycle);
                }
                let prev_sub = inner.active_sub;
                inner.active_sub = Some(id);
                inner.cycle += 1;
                let cyc = inner.cycle;

                let n = inner.node_mut(id).expect("checked alive");
                n.flags = (pf & !(F_PENDING | F_EXTERNAL)) | F_DIRTY | F_ERROR | F_RECURSED_CHECK;
                match &mut n.kind {
                    NodeKind::Computed(c) => {
                        c.cycle = cyc;
                        c.cursor = NONE;
                        c.root_dep = None;
                        c.root_ver = 0;
                        (
                            pf,
                            cyc,
                            prev_sub,
                            Rc::clone(&c.compute_fn),
                            c.val.clone(),
                            c.eq.clone(),
                        )
                    }
                    _ => return Err(CoreError::Disposed),
                }
            };

            let guard = DropGuard::new(prev_sub, |ps| {
                let mut inner = self.inner.borrow_mut();
                inner.active_sub = ps;
                if let Some(n) = inner.node_mut(id) {
                    n.flags &= !F_RECURSED_CHECK;
                    if let NodeKind::Computed(c) = &mut n.kind {
                        c.root_dep = None;
                    }
                }
            });

            let cx = EvalContext {
                scope: self,
                tracking: true,
            };
            let prev_any = prev_val.as_ref().map(ValSlot::as_any);
            let next_val = compute_fn(&cx, prev_any);
            let restored_sub = DropGuard::dismiss(guard);

            let is_pure_scalar = matches!(eq, EqFn::PureScalar);
            let mut ran_eq = false;
            let changed = if is_pure_scalar {
                (pf & F_HAS_VALUE) == 0
                    || match &prev_val {
                        Some(pv) => !pv.scalar_eq(&next_val),
                        None => true,
                    }
            } else {
                {
                    let mut inner = self.inner.borrow_mut();
                    inner.active_sub = restored_sub;
                    if let Some(n) = inner.node_mut(id) {
                        n.flags &= !F_RECURSED_CHECK;
                    }
                }
                (pf & F_HAS_VALUE) == 0
                    || match &prev_val {
                        Some(pv) => {
                            ran_eq = true;
                            // Equality runs unlocked while node remains F_DIRTY | F_ERROR.
                            let retry = DropGuard::new(id, |id| {
                                if let Some(n) = self.inner.borrow_mut().node_mut(id) {
                                    n.flags |= F_DIRTY | F_ERROR;
                                    if let NodeKind::Computed(c) = &mut n.kind {
                                        c.root_dep = None;
                                    }
                                }
                            });
                            let equal = values_equal(&eq, pv, &next_val);
                            let _ = DropGuard::dismiss(retry);
                            !equal
                        }
                        None => true,
                    }
            };

            // Commit new value/version and detach stale dependency links before running hooks so
            // panicking or re-entrant `on_unwatched` hooks never observe stale state or clobber
            // writes.
            let mut pending_hooks = Vec::new();
            let (committed, dep_mutated_during_eq, has_inst) = {
                let mut inner = self.inner.borrow_mut();
                if is_pure_scalar {
                    inner.active_sub = restored_sub;
                    if let Some(n) = inner.node_mut(id) {
                        n.flags &= !F_RECURSED_CHECK;
                    }
                }
                let sid = inner.scope_id;
                let has_inst = !inner.inst_entries.is_empty();
                let (stale_start, watched, ver, subs_head) = match inner.node_mut(id) {
                    Some(n) => {
                        let watched = (n.flags & F_UNWATCHED) == 0;
                        match &mut n.kind {
                            NodeKind::Computed(c) => {
                                if c.cycle != eval_cyc {
                                    // A re-entrant evaluation inside custom `equals` superseded us.
                                    return Ok(());
                                }
                                n.flags &= !(F_DIRTY | F_ERROR);
                                if c.root_dep == Some(id) {
                                    c.root_dep = None;
                                }
                                let tail = c.cursor;
                                let stale = if tail == NONE {
                                    core::mem::replace(&mut c.deps, NONE)
                                } else {
                                    NONE
                                };
                                let (ver, subs) = if changed {
                                    n.flags |= F_HAS_VALUE;
                                    n.version += 1;
                                    c.val = Some(next_val.clone());
                                    (n.version, n.subs_head)
                                } else {
                                    (n.version, NONE)
                                };
                                ((tail, stale), watched, ver, subs)
                            }
                            _ => return Err(CoreError::Disposed),
                        }
                    }
                    None => return Err(CoreError::Disposed),
                };

                let mut stale = if stale_start.0 == NONE {
                    stale_start.1
                } else {
                    core::mem::replace(&mut inner.link_mut(stale_start.0).next_dep, NONE)
                };
                while stale != NONE {
                    let nx = inner.link(stale).next_dep;
                    if watched {
                        inner.unlink_sub_collect(stale, &mut pending_hooks);
                    }
                    inner.free_link(stale);
                    stale = nx;
                }

                if changed {
                    let mut cur = subs_head;
                    while cur != NONE {
                        let (sub_id, nx) = {
                            let l = inner.link(cur);
                            (l.sub_id(sid), l.next_sub)
                        };
                        if let Some(sn) = inner.node_mut(sub_id)
                            && (sn.flags & (F_PENDING | F_DIRTY)) == F_PENDING
                        {
                            sn.flags = (sn.flags & !F_PENDING) | F_DIRTY;
                        }
                        cur = nx;
                    }
                }

                // If user compute_fn, hooks, or custom `equals` re-entrantly mutated any
                // dependency of this computed, keep `F_DIRTY` set and re-evaluate so neither
                // watched nor unwatched readers observe a stale value. For user effects, only
                // re-check synchronously when `ran_eq` ran so self-mutating effects still
                // schedule through `drain_once` and `MAX_FLUSH_ITERATIONS`.
                let mut mutated = false;
                if (pf & F_USER_EFFECT) == 0 || ran_eq {
                    let mut cur_dep = match inner.node(id).map(|n| &n.kind) {
                        Some(NodeKind::Computed(c)) => c.deps,
                        _ => NONE,
                    };
                    while cur_dep != NONE {
                        let (dep_id, lv, nx) = {
                            let l = inner.link(cur_dep);
                            (l.dep_id(sid), l.ver, l.next_dep)
                        };
                        let stale_dep = inner.node(dep_id).is_none_or(|dn| {
                            dn.version != lv || (dn.flags & (F_DIRTY | F_PENDING)) != 0
                        });
                        if stale_dep {
                            mutated = true;
                            break;
                        }
                        cur_dep = nx;
                    }
                    if mutated && let Some(n) = inner.node_mut(id) {
                        n.flags |= F_DIRTY;
                        if let NodeKind::Computed(c) = &mut n.kind {
                            c.root_dep = None;
                        }
                    }
                }

                (ver, mutated, has_inst)
            };

            if !pending_hooks.is_empty() {
                self.fire_pending_hooks(pending_hooks);
            }

            if (pf & F_USER_EFFECT) == 0 && has_inst {
                let any_val = next_val.to_any_val();
                self.notify_compute_instrumentation(id, &any_val, changed, committed);
            }

            if !dep_mutated_during_eq || attempt + 1 >= MAX_EQ_RETRIES {
                return Ok(());
            }
        }
        Ok(())
    }

    fn pull(&self, root: NodeId, flags: u16) -> Result<(), CoreError> {
        if (flags & F_DIRTY) != 0 {
            return self.update_computed(root);
        }
        if (flags & (F_UNWATCHED | F_EXTERNAL)) == 0 {
            self.check_watched(root)
        } else {
            self.pull_slow(root)
        }
    }

    fn check_watched(&self, root: NodeId) -> Result<(), CoreError> {
        enum Action {
            Done,
            UpdateDep {
                dep: NodeId,
                lv: u64,
                cur: NodeId,
                nx: u32,
            },
            UpdateStacked {
                pc: NodeId,
                plv: u64,
                parent: NodeId,
                nx: u32,
            },
            UpdateRoot,
        }

        let (base, mut l_idx) = {
            let inner = self.inner.borrow();
            let deps = match inner.node(root) {
                Some(n) => match &n.kind {
                    NodeKind::Computed(c) => c.deps,
                    _ => return Ok(()),
                },
                None => return Err(CoreError::Disposed),
            };
            (inner.check_stk.len(), deps)
        };
        let _stk_guard = DropGuard::new(base, |b| {
            self.inner.borrow_mut().check_stk.truncate(b);
        });

        let mut cur = root;

        loop {
            let action = {
                let mut inner = self.inner.borrow_mut();
                let sid = inner.scope_id;
                loop {
                    let mut dirty_found = false;
                    let mut update_dep = None;

                    while l_idx != NONE {
                        let Some((dep, lv, nx)) = inner
                            .try_link(l_idx)
                            .map(|l| (l.dep_id(sid), l.ver, l.next_dep))
                        else {
                            dirty_found = true;
                            break;
                        };
                        if let Some(dn) = inner.node(dep) {
                            if dn.version != lv {
                                dirty_found = true;
                                break;
                            } else if (dn.flags & F_DIRTY) != 0 {
                                update_dep = Some(Action::UpdateDep { dep, lv, cur, nx });
                                break;
                            } else if (dn.flags & F_PENDING) != 0 {
                                let child_deps = match &dn.kind {
                                    NodeKind::Computed(c) => c.deps,
                                    _ => NONE,
                                };
                                inner.check_stk.push(l_idx);
                                cur = dep;
                                l_idx = child_deps;
                            } else {
                                l_idx = nx;
                            }
                        } else {
                            dirty_found = true;
                            break;
                        }
                    }

                    if let Some(act) = update_dep {
                        break act;
                    }

                    if !dirty_found {
                        if let Some(cn) = inner.node_mut(cur) {
                            cn.flags &= !F_PENDING;
                        }
                        if inner.check_stk.len() > base {
                            let pl_idx = inner.check_stk.pop().expect("len > base");
                            let Some(pl) = inner.try_link(pl_idx) else {
                                break Action::UpdateRoot;
                            };
                            cur = pl.sub_id(sid);
                            l_idx = pl.next_dep;
                            continue;
                        }
                        break Action::Done;
                    }

                    if inner.check_stk.len() > base {
                        let pl_idx = inner.check_stk.pop().expect("len > base");
                        let Some(pl) = inner.try_link(pl_idx) else {
                            break Action::UpdateRoot;
                        };
                        break Action::UpdateStacked {
                            pc: pl.dep_id(sid),
                            plv: pl.ver,
                            parent: pl.sub_id(sid),
                            nx: pl.next_dep,
                        };
                    }
                    break Action::UpdateRoot;
                }
            };

            match action {
                Action::Done => return Ok(()),
                Action::UpdateRoot => return self.update_computed(root),
                Action::UpdateDep {
                    dep,
                    lv,
                    cur: c,
                    nx,
                } => {
                    self.update_computed(dep)?;
                    let changed = self
                        .inner
                        .borrow()
                        .node(dep)
                        .is_none_or(|n| n.version != lv);
                    if !changed {
                        cur = c;
                        l_idx = nx;
                        continue;
                    }
                    let next_parent = loop {
                        let popped = {
                            let mut inner = self.inner.borrow_mut();
                            if inner.check_stk.len() > base {
                                let pl_idx = inner.check_stk.pop().expect("len > base");
                                let sid = inner.scope_id;
                                inner
                                    .try_link(pl_idx)
                                    .map(|pl| (pl.dep_id(sid), pl.ver, pl.sub_id(sid), pl.next_dep))
                            } else {
                                None
                            }
                        };
                        let Some((pc, plv, parent, pnx)) = popped else {
                            return self.update_computed(root);
                        };
                        self.update_computed(pc)?;
                        let unchanged = self
                            .inner
                            .borrow()
                            .node(pc)
                            .is_some_and(|n| n.version == plv);
                        if unchanged {
                            break (parent, pnx);
                        }
                    };
                    cur = next_parent.0;
                    l_idx = next_parent.1;
                }
                Action::UpdateStacked {
                    pc,
                    plv,
                    parent,
                    nx,
                } => {
                    self.update_computed(pc)?;
                    let unchanged = self
                        .inner
                        .borrow()
                        .node(pc)
                        .is_some_and(|n| n.version == plv);
                    if unchanged {
                        cur = parent;
                        l_idx = nx;
                        continue;
                    }
                    let next_parent = loop {
                        let popped = {
                            let mut inner = self.inner.borrow_mut();
                            if inner.check_stk.len() > base {
                                let pl_idx = inner.check_stk.pop().expect("len > base");
                                let sid = inner.scope_id;
                                inner
                                    .try_link(pl_idx)
                                    .map(|pl| (pl.dep_id(sid), pl.ver, pl.sub_id(sid), pl.next_dep))
                            } else {
                                None
                            }
                        };
                        let Some((pc2, plv2, parent2, pnx2)) = popped else {
                            return self.update_computed(root);
                        };
                        self.update_computed(pc2)?;
                        let unchanged2 = self
                            .inner
                            .borrow()
                            .node(pc2)
                            .is_some_and(|n| n.version == plv2);
                        if unchanged2 {
                            break (parent2, pnx2);
                        }
                    };
                    cur = next_parent.0;
                    l_idx = next_parent.1;
                }
            }
        }
    }

    fn pull_slow(&self, root: NodeId) -> Result<(), CoreError> {
        let mut stk: Vec<u32> = Vec::new();
        let (stamp, mut l_idx) = {
            let mut inner = self.inner.borrow_mut();
            inner.cycle += 1;
            let stamp = inner.cycle;
            let deps = match inner.node(root) {
                Some(n) => match &n.kind {
                    NodeKind::Computed(c) => c.deps,
                    _ => return Ok(()),
                },
                None => return Err(CoreError::Disposed),
            };
            (stamp, deps)
        };
        let mut cur = root;
        let mut dirty = false;

        'outer: loop {
            let mut dirty_found = false;
            while l_idx != NONE {
                enum Step {
                    BreakDirty,
                    UpdateDep(NodeId, u64, u32),
                    Descend(NodeId, u32),
                    Next(u32),
                }

                // First check if dep is an external atom needing poll
                let maybe_poll = {
                    let inner = self.inner.borrow();
                    let sid = inner.scope_id;
                    inner.try_link(l_idx).and_then(|l| {
                        let dep = l.dep_id(sid);
                        inner.node(dep).and_then(|dn| {
                            if (dn.flags & F_ATOM_EXT) == F_ATOM_EXT
                                && let NodeKind::Atom(a) = &dn.kind
                            {
                                return a.external_poll.clone();
                            }
                            None
                        })
                    })
                };
                if let Some(poll) = maybe_poll {
                    self.untracked(|| poll(self));
                }

                let step = {
                    let mut inner = self.inner.borrow_mut();
                    let sid = inner.scope_id;
                    let Some((dep, lv, nx)) = inner
                        .try_link(l_idx)
                        .map(|l| (l.dep_id(sid), l.ver, l.next_dep))
                    else {
                        dirty_found = true;
                        break;
                    };
                    match inner.node(dep) {
                        Some(dn) => {
                            let df = dn.flags;
                            if dn.version != lv {
                                Step::BreakDirty
                            } else if (df & F_DIRTY) != 0 {
                                Step::UpdateDep(dep, lv, nx)
                            } else if (df & F_UNWATCHED) != 0 {
                                if dn.mark == stamp {
                                    Step::Next(nx)
                                } else {
                                    let root_match = match &dn.kind {
                                        NodeKind::Computed(cd) => match cd.root_dep {
                                            Some(rd) => {
                                                cd.root_epoch == inner.computed_disposals
                                                    && inner
                                                        .node(rd)
                                                        .is_some_and(|rn| rn.version == cd.root_ver)
                                            }
                                            None => false,
                                        },
                                        _ => false,
                                    };
                                    if root_match {
                                        if let Some(dn_mut) = inner.node_mut(dep) {
                                            dn_mut.mark = stamp;
                                        }
                                        Step::Next(nx)
                                    } else {
                                        let child_deps = match &dn.kind {
                                            NodeKind::Computed(c) => c.deps,
                                            _ => NONE,
                                        };
                                        Step::Descend(dep, child_deps)
                                    }
                                }
                            } else if (df & F_PENDING) != 0 {
                                let child_deps = match &dn.kind {
                                    NodeKind::Computed(c) => c.deps,
                                    _ => NONE,
                                };
                                Step::Descend(dep, child_deps)
                            } else {
                                Step::Next(nx)
                            }
                        }
                        None => Step::BreakDirty,
                    }
                };

                match step {
                    Step::BreakDirty => {
                        dirty_found = true;
                        break;
                    }
                    Step::UpdateDep(dep, lv, nx) => {
                        dirty = true;
                        self.update_computed(dep)?;
                        let changed = self
                            .inner
                            .borrow()
                            .node(dep)
                            .is_none_or(|n| n.version != lv);
                        if changed {
                            dirty_found = true;
                            break;
                        }
                        l_idx = nx;
                    }
                    Step::Descend(dep, child_deps) => {
                        stk.push(l_idx);
                        cur = dep;
                        l_idx = child_deps;
                    }
                    Step::Next(nx) => {
                        l_idx = nx;
                    }
                }
            }

            if !dirty_found {
                {
                    let mut inner = self.inner.borrow_mut();
                    let root_ver_opt = inner.node(cur).and_then(|cn| match &cn.kind {
                        NodeKind::Computed(c) => c.root_dep.and_then(|rd| {
                            if !dirty
                                && (cn.flags & F_EXTERNAL) == 0
                                && inner.all_deps_match_root(cur, rd)
                            {
                                inner.node(rd).map(|rn| rn.version)
                            } else {
                                None
                            }
                        }),
                        _ => None,
                    });
                    let epoch = inner.computed_disposals;
                    if let Some(cn) = inner.node_mut(cur) {
                        cn.flags &= !F_PENDING;
                        cn.mark = stamp;
                        if let NodeKind::Computed(c) = &mut cn.kind
                            && c.root_dep.is_some()
                        {
                            if let Some(rv) = root_ver_opt {
                                c.root_ver = rv;
                                c.root_epoch = epoch;
                            } else {
                                c.root_dep = None;
                            }
                        }
                    }
                }
                let Some(pl_idx) = stk.pop() else {
                    return Ok(());
                };
                let Some((parent, nx)) = ({
                    let inner = self.inner.borrow();
                    let sid = inner.scope_id;
                    inner
                        .try_link(pl_idx)
                        .map(|pl| (pl.sub_id(sid), pl.next_dep))
                }) else {
                    return self.update_computed(root);
                };
                cur = parent;
                l_idx = nx;
                continue;
            }

            dirty = true;
            while let Some(pl_idx) = stk.pop() {
                let Some((pc, plv, parent, nx)) = ({
                    let inner = self.inner.borrow();
                    let sid = inner.scope_id;
                    inner
                        .try_link(pl_idx)
                        .map(|pl| (pl.dep_id(sid), pl.ver, pl.sub_id(sid), pl.next_dep))
                }) else {
                    return self.update_computed(root);
                };
                self.update_computed(pc)?;
                let unchanged = self
                    .inner
                    .borrow()
                    .node(pc)
                    .is_some_and(|n| n.version == plv);
                if unchanged {
                    cur = parent;
                    l_idx = nx;
                    continue 'outer;
                }
            }
            return self.update_computed(root);
        }
    }

    fn drain_once(&self, count: &mut usize) {
        enum EffectWork {
            Done,
            Skip,
            FlushHook(Rc<dyn Fn()>),
            Invoke(ErasedEffectFn, ValSlot),
            PullAndRun {
                eff_id: NodeId,
                link_idx: u32,
                target: NodeId,
                target_flags: u16,
            },
        }

        loop {
            // Merge flush_hooks check + qh pop + drain_phase + clean-target fast-path into one borrow.
            let work = {
                let mut inner = self.inner.borrow_mut();
                inner.drain_phase = 2;
                if let Some((_tok, hook)) = inner.flush_hooks.pop_front() {
                    inner.drain_phase = 1;
                    EffectWork::FlushHook(hook)
                } else if let Some(eff_id) = inner.qh {
                    let next_idx = inner.node_mut(eff_id).map_or(NONE, |n| match &mut n.kind {
                        NodeKind::Effect(ef) => core::mem::replace(&mut ef.next_queued, NONE),
                        _ => NONE,
                    });
                    let next_id = if next_idx == NONE {
                        None
                    } else {
                        inner.nodes.get(next_idx as usize).map(|slot| NodeId {
                            scope_id: inner.scope_id,
                            index: next_idx,
                            generation: slot.generation,
                        })
                    };
                    inner.qh = next_id;
                    if next_id.is_none() {
                        inner.qt = None;
                    }

                    let (disposed, link_idx) = match inner.node_mut(eff_id) {
                        Some(n) => {
                            n.flags &= !F_QUEUED;
                            let disp = (n.flags & F_DISPOSED) != 0;
                            let li = match &n.kind {
                                NodeKind::Effect(ef) => ef.dep_link,
                                _ => NONE,
                            };
                            (disp, li)
                        }
                        None => (true, NONE),
                    };

                    if disposed {
                        if let Some(slot) = inner.nodes.get_mut(eff_id.index as usize)
                            && slot.generation == eff_id.generation
                            && slot.node.is_some()
                        {
                            let retired = slot.node.take();
                            slot.generation = slot.generation.wrapping_add(1).max(1);
                            inner.free_nodes.push(eff_id.index);
                            drop(inner);
                            drop(retired);
                        }
                        EffectWork::Skip
                    } else if link_idx != NONE {
                        if inner.links[link_idx as usize].is_some() {
                            let sid = inner.scope_id;
                            let (target, lv) = {
                                let l = inner.link(link_idx);
                                (l.dep_id(sid), l.ver)
                            };
                            let target_flags = inner.node(target).map(|n| n.flags);
                            let tf = target_flags.unwrap_or(0);
                            if target_flags.is_none() {
                                // The signal was disposed, so nothing can notify this again.
                                let retired = inner.retire_effect(eff_id, &mut Vec::new());
                                drop(inner);
                                drop(retired);
                                EffectWork::Skip
                            } else if (tf & (F_DIRTY | F_PENDING)) != 0 {
                                let is_user_eff = (tf & F_USER_EFFECT) != 0;
                                inner.drain_phase = if is_user_eff { 2 } else { 0 };
                                EffectWork::PullAndRun {
                                    eff_id,
                                    link_idx,
                                    target,
                                    target_flags: tf,
                                }
                            } else {
                                let target_info = inner.node(target).and_then(|tn| {
                                    if tn.version == lv {
                                        return None;
                                    }
                                    let val = match &tn.kind {
                                        NodeKind::Atom(a) => a.val.clone(),
                                        NodeKind::Computed(c) => c.val.clone()?,
                                        NodeKind::Effect(_) => return None,
                                    };
                                    Some((tn.version, val))
                                });
                                if let Some((tv, val)) = target_info {
                                    inner.link_mut(link_idx).ver = tv;
                                    let listener = match &inner.node(eff_id).expect("alive").kind {
                                        NodeKind::Effect(ef) => ef.listener.clone(),
                                        _ => return,
                                    };
                                    match listener {
                                        Some(l) => EffectWork::Invoke(l, val),
                                        None => EffectWork::Skip,
                                    }
                                } else {
                                    EffectWork::Skip
                                }
                            }
                        } else {
                            EffectWork::Skip
                        }
                    } else {
                        EffectWork::Done
                    }
                } else {
                    EffectWork::Done
                }
            };

            match work {
                EffectWork::Done => return,
                EffectWork::Skip => {}
                EffectWork::FlushHook(hook) => {
                    hook();
                }
                EffectWork::Invoke(listener, val) => {
                    *count += 1;
                    listener(val.as_any());
                }
                EffectWork::PullAndRun {
                    eff_id,
                    link_idx,
                    target,
                    target_flags,
                } => {
                    let is_user_eff = (target_flags & F_USER_EFFECT) != 0;
                    if let Err(err) = self.pull(target, target_flags) {
                        self.inner.borrow_mut().drain_phase = 2;
                        self.notify_error_instrumentation(
                            match err {
                                CoreError::Cycle => "cycle",
                                CoreError::Disposed => "disposed",
                                CoreError::TypeMismatch => "type_mismatch",
                            },
                            if is_user_eff {
                                ErrorSource::Effect
                            } else {
                                ErrorSource::Compute
                            },
                        );
                        continue;
                    }

                    let invoke = {
                        let mut inner = self.inner.borrow_mut();
                        inner.drain_phase = 2;
                        let disposed = inner
                            .node(eff_id)
                            .is_none_or(|n| (n.flags & F_DISPOSED) != 0);
                        if disposed || inner.links[link_idx as usize].is_none() {
                            None
                        } else {
                            let lv = inner.link(link_idx).ver;
                            let target_info = inner.node(target).and_then(|tn| {
                                if tn.version == lv {
                                    return None;
                                }
                                let val = match &tn.kind {
                                    NodeKind::Atom(a) => a.val.clone(),
                                    NodeKind::Computed(c) => c.val.clone()?,
                                    NodeKind::Effect(_) => return None,
                                };
                                Some((tn.version, val))
                            });
                            if let Some((tv, val)) = target_info {
                                inner.link_mut(link_idx).ver = tv;
                                let listener = match &inner.node(eff_id).expect("alive").kind {
                                    NodeKind::Effect(ef) => ef.listener.clone(),
                                    _ => return,
                                };
                                listener.map(|listener| (listener, val))
                            } else {
                                None
                            }
                        }
                    };

                    if let Some((listener, val)) = invoke {
                        *count += 1;
                        listener(val.as_any());
                    }
                }
            }
        }
    }

    pub(crate) fn flush_scope(&self) {
        let scheduled = {
            let mut inner = self.inner.borrow_mut();
            if let Some(sched) = inner.scheduler.clone() {
                if inner.sched_pending {
                    return;
                }
                inner.sched_pending = true;
                Some(sched)
            } else {
                None
            }
        };
        if let Some(sched) = scheduled {
            let weak = self.downgrade();
            sched(Box::new(move || {
                if let Some(sc) = weak.upgrade() {
                    sc.flush();
                }
            }));
            return;
        }
        self.flush_scope_now();
    }

    fn flush_scope_now(&self) {
        let (prev_sub, prev_dp) = {
            let mut inner = self.inner.borrow_mut();
            inner.batch_depth += 1;
            let ps = inner.active_sub.take();
            let pdp = inner.drain_phase;
            inner.drain_phase = 2;
            (ps, pdp)
        };

        let guard = DropGuard::new((prev_sub, prev_dp), |(ps, pdp)| {
            let mut inner = self.inner.borrow_mut();
            inner.active_sub = ps;
            inner.drain_phase = pdp;
            inner.batch_depth -= 1;
        });
        core::cfg_select! {
            feature = "std" => {
                let mut total_count = 0usize;
                let mut first_panic: Option<Box<dyn Any + Send>> = None;

                loop {
                    let res = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
                        self.drain_once(&mut total_count);
                    }));
                    match res {
                        Ok(()) => break,
                        Err(payload) => {
                            let dp = {
                                let mut inner = self.inner.borrow_mut();
                                let d = inner.drain_phase;
                                inner.drain_phase = 2;
                                d
                            };
                            let msg = payload
                                .downcast_ref::<&str>()
                                .copied()
                                .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                                .unwrap_or("panic");
                            let source = match dp {
                                0 => ErrorSource::Compute,
                                1 => ErrorSource::FlushHook,
                                _ => ErrorSource::Effect,
                            };
                            // Keep draining siblings even if an error reporter also panics.
                            drop(std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
                                self.notify_error_instrumentation(msg, source);
                            })));
                            if first_panic.is_none() {
                                first_panic = Some(payload);
                            }
                            let has_more = {
                                let inner = self.inner.borrow();
                                inner.qh.is_some() || !inner.flush_hooks.is_empty()
                            };
                            if !has_more {
                                break;
                            }
                        }
                    }
                }

                let (ps, pdp) = DropGuard::dismiss(guard);
                let has_inst = {
                    let mut inner = self.inner.borrow_mut();
                    inner.active_sub = ps;
                    inner.drain_phase = pdp;
                    inner.batch_depth -= 1;
                    !inner.inst_entries.is_empty()
                };
                if has_inst {
                    self.notify_flush_instrumentation(total_count);
                }

                // A caller that is already unwinding keeps its own panic; this one was
                // reported above.
                if let Some(panic_payload) = first_panic
                    && !std::thread::panicking()
                {
                    std::panic::resume_unwind(panic_payload);
                }
            }
            _ => {
                let mut count = 0usize;
                self.drain_once(&mut count);
                let (ps, pdp) = DropGuard::dismiss(guard);
                let has_inst = {
                    let mut inner = self.inner.borrow_mut();
                    inner.active_sub = ps;
                    inner.drain_phase = pdp;
                    inner.batch_depth -= 1;
                    !inner.inst_entries.is_empty()
                };
                if has_inst {
                    self.notify_flush_instrumentation(count);
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Instrumentation Helpers
    // -----------------------------------------------------------------------

    fn notify_write_instrumentation(
        &self,
        id: NodeId,
        prev_base: &AnyVal,
        next_base: &AnyVal,
        prev_base_ver: u64,
    ) {
        let top_capture = self
            .inner
            .borrow()
            .write_captures
            .last()
            .map(|(_, f)| Rc::clone(f));
        if let Some(cap) = top_capture {
            cap(id, prev_base, next_base, prev_base_ver);
            return;
        }
        let callbacks: Vec<WriteCaptureFn> = self
            .inner
            .borrow()
            .inst_entries
            .iter()
            .filter_map(|e| e.hooks.on_write.as_ref().map(Rc::clone))
            .collect();
        for cb in callbacks {
            cb(id, prev_base, next_base, prev_base_ver);
        }
    }

    fn notify_compute_instrumentation(&self, id: NodeId, val: &AnyVal, changed: bool, ver: u64) {
        let callbacks: Vec<Rc<dyn Fn(NodeId, &AnyVal, bool, u64)>> = self
            .inner
            .borrow()
            .inst_entries
            .iter()
            .filter_map(|e| e.hooks.on_compute.as_ref().map(Rc::clone))
            .collect();
        for cb in callbacks {
            cb(id, val, changed, ver);
        }
    }

    fn notify_flush_instrumentation(&self, effect_count: usize) {
        let callbacks: Vec<Rc<dyn Fn(usize)>> = self
            .inner
            .borrow()
            .inst_entries
            .iter()
            .filter_map(|e| e.hooks.on_flush.as_ref().map(Rc::clone))
            .collect();
        for cb in callbacks {
            cb(effect_count);
        }
    }

    fn notify_error_instrumentation(&self, msg: &str, source: ErrorSource) {
        let callbacks: Vec<Rc<dyn Fn(&str, ErrorSource)>> = self
            .inner
            .borrow()
            .inst_entries
            .iter()
            .filter_map(|e| e.hooks.on_error.as_ref().map(Rc::clone))
            .collect();
        for cb in callbacks {
            cb(msg, source);
        }
    }

    // -----------------------------------------------------------------------
    // Internal Extension Slot Implementations (for `crate::internal`)
    // -----------------------------------------------------------------------

    pub(crate) fn ensure_atom_ext_impl(&self, id: NodeId) -> Result<(), CoreError> {
        let mut inner = self.inner.borrow_mut();
        let n = inner.node_mut(id).ok_or(CoreError::Disposed)?;
        match &mut n.kind {
            NodeKind::Atom(a) => {
                if a.ext.is_none() {
                    a.ext = Some(Box::new(AtomExt {
                        base_val: a.val.to_any_val(),
                        base_ver: a.base_ver,
                        key: None,
                        intents: Vec::new(),
                    }));
                }
                Ok(())
            }
            _ => Err(CoreError::Disposed),
        }
    }

    pub(crate) fn get_committed_val_impl(&self, id: NodeId) -> Result<AnyVal, CoreError> {
        let inner = self.inner.borrow();
        let n = inner.node(id).ok_or(CoreError::Disposed)?;
        match &n.kind {
            NodeKind::Atom(a) => Ok(match &a.ext {
                Some(ext) => Rc::clone(&ext.base_val),
                None => a.val.to_any_val(),
            }),
            _ => Err(CoreError::Disposed),
        }
    }

    pub(crate) fn get_committed_ver_impl(&self, id: NodeId) -> Result<u64, CoreError> {
        let inner = self.inner.borrow();
        let n = inner.node(id).ok_or(CoreError::Disposed)?;
        match &n.kind {
            NodeKind::Atom(a) => Ok(a.base_ver),
            _ => Err(CoreError::Disposed),
        }
    }

    pub(crate) fn get_effective_val_and_ver_impl(
        &self,
        id: NodeId,
    ) -> Result<(AnyVal, u64), CoreError> {
        let inner = self.inner.borrow();
        let n = inner.node(id).ok_or(CoreError::Disposed)?;
        match &n.kind {
            NodeKind::Atom(a) => Ok((a.val.to_any_val(), n.version)),
            _ => Err(CoreError::Disposed),
        }
    }

    pub(crate) fn snapshot_and_strip_layer_impl(
        &self,
        id: NodeId,
        remove_layer: Option<u64>,
    ) -> Option<(AnyVal, u64, AnyVal, u64)> {
        let (snapshot, stripped) = {
            let mut inner = self.inner.borrow_mut();
            let n = inner.node_mut(id)?;
            let eff_ver = n.version;
            let NodeKind::Atom(a) = &mut n.kind else {
                return None;
            };
            let eff_val = a.val.to_any_val();
            match &mut a.ext {
                Some(ext) => {
                    let stripped = remove_layer.map(|seq| take_layer(&mut ext.intents, seq));
                    let base_val = Rc::clone(&ext.base_val);
                    ((base_val, ext.base_ver, eff_val, eff_ver), stripped)
                }
                None => ((Rc::clone(&eff_val), a.base_ver, eff_val, eff_ver), None),
            }
        };
        drop(stripped);
        Some(snapshot)
    }

    pub(crate) fn push_layer_intent_impl(
        &self,
        id: NodeId,
        record: LayerIntentRecord,
    ) -> Result<(), CoreError> {
        let seq = record.layer_seq;
        let target_updater = Rc::clone(&record.updater);
        let (base_val, intents) = {
            let mut inner = self.inner.borrow_mut();
            let n = inner.node_mut(id).ok_or(CoreError::Disposed)?;
            match &mut n.kind {
                NodeKind::Atom(a) => {
                    let bver = a.base_ver;
                    let ext = a.ext.get_or_insert_with(|| {
                        Box::new(AtomExt {
                            base_val: a.val.to_any_val(),
                            base_ver: bver,
                            key: None,
                            intents: Vec::new(),
                        })
                    });
                    let mut idx = ext.intents.len();
                    while idx > 0 && ext.intents[idx - 1].layer_seq > seq {
                        idx -= 1;
                    }
                    ext.intents.insert(idx, record);
                    (
                        Rc::clone(&ext.base_val),
                        IntentSnapshot::from_slice(&ext.intents),
                    )
                }
                _ => return Err(CoreError::Disposed),
            }
        };

        // Only roll back the newly inserted intent if folding intents itself panics before
        // `atom.val` is updated. Once folding succeeds, keep the intent installed so a panic in
        // a downstream subscriber still reverts cleanly via `OptimisticLayer::revert`.
        let guard = DropGuard::new(target_updater, |target| {
            let mut inner = self.inner.borrow_mut();
            if let Some(n) = inner.node_mut(id)
                && let NodeKind::Atom(a) = &mut n.kind
            {
                if let Some(ext) = a.ext.as_mut()
                    && let Some(pos) = ext
                        .intents
                        .iter()
                        .rposition(|rec| Rc::ptr_eq(&rec.updater, &target))
                {
                    ext.intents.remove(pos);
                }
                let pruned = a.maybe_prune_ext();
                drop(inner);
                drop(pruned);
            }
        });
        let next_eff = ValSlot::from_any(intents.fold(base_val));
        DropGuard::dismiss(guard);
        self.apply_atom_effective_value(id, next_eff);
        Ok(())
    }

    fn fold_atom_intents_impl(&self, id: NodeId) -> Result<(ValSlot, bool), CoreError> {
        let (val, intents) = {
            let inner = self.inner.borrow();
            let n = inner.node(id).ok_or(CoreError::Disposed)?;
            match &n.kind {
                NodeKind::Atom(a) => match &a.ext {
                    Some(ext) => {
                        if ext.intents.is_empty() {
                            return Ok((ValSlot::from_any(Rc::clone(&ext.base_val)), true));
                        }
                        (
                            Rc::clone(&ext.base_val),
                            IntentSnapshot::from_slice(&ext.intents),
                        )
                    }
                    None => return Ok((a.val.clone(), false)),
                },
                _ => return Err(CoreError::Disposed),
            }
        };

        Ok((ValSlot::from_any(intents.fold(val)), false))
    }

    pub(crate) fn strip_layer_intents_impl(&self, id: NodeId, layer_seq: u64) {
        let stripped = {
            let mut inner = self.inner.borrow_mut();
            match inner.node_mut(id).map(|n| &mut n.kind) {
                Some(NodeKind::Atom(a)) => a
                    .ext
                    .as_mut()
                    .map(|ext| take_layer(&mut ext.intents, layer_seq)),
                _ => None,
            }
        };
        drop(stripped);
    }

    pub(crate) fn recompute_atom_effective_value_impl(&self, id: NodeId) -> Result<(), CoreError> {
        let (val, maybe_prune) = {
            let inner = self.inner.borrow();
            let n = inner.node(id).ok_or(CoreError::Disposed)?;
            match &n.kind {
                NodeKind::Atom(a) => match &a.ext {
                    None => return Ok(()),
                    Some(ext) if ext.intents.is_empty() => {
                        (Some(ValSlot::from_any(Rc::clone(&ext.base_val))), true)
                    }
                    Some(_) => (None, false),
                },
                _ => return Err(CoreError::Disposed),
            }
        };
        let (next_val, prune) = match val {
            Some(v) => (v, maybe_prune),
            None => self.fold_atom_intents_impl(id)?,
        };
        self.apply_atom_effective_value(id, next_val);
        if prune {
            let mut inner = self.inner.borrow_mut();
            if let Some(n) = inner.node_mut(id)
                && let NodeKind::Atom(a) = &mut n.kind
            {
                let pruned = a.maybe_prune_ext();
                drop(inner);
                drop(pruned);
            }
        }
        Ok(())
    }

    pub(crate) fn write_atom_base_raw_impl(&self, id: NodeId, next_base: AnyVal) {
        self.with_draft_impl(None, || {
            self.set_raw(id, ValSlot::from_any(next_base));
        });
    }

    pub(crate) fn restore_atom_snapshot_impl(
        &self,
        id: NodeId,
        prev_base: AnyVal,
        prev_base_ver: u64,
        prev_eff: &AnyVal,
        prev_eff_ver: u64,
    ) {
        let prev_base_slot = ValSlot::from_any(Rc::clone(&prev_base));
        let prev_eff_slot = ValSlot::from_any(Rc::clone(prev_eff));
        let (has_ext, eq, cur_eff, cur_base, intents) = {
            let inner = self.inner.borrow();
            let Some(n) = inner.node(id) else {
                return;
            };
            match &n.kind {
                NodeKind::Atom(a) => {
                    let eq = a.eq.clone();
                    let cur_eff = a.val.clone();
                    if let Some(ext) = &a.ext {
                        (
                            true,
                            eq,
                            cur_eff,
                            ValSlot::from_any(Rc::clone(&ext.base_val)),
                            IntentSnapshot::from_slice(&ext.intents),
                        )
                    } else {
                        (
                            false,
                            eq,
                            cur_eff.clone(),
                            cur_eff,
                            IntentSnapshot::from_slice(&[]),
                        )
                    }
                }
                _ => return,
            }
        };

        if !has_ext {
            if values_equal(&eq, &cur_eff, &prev_base_slot) {
                self.inner
                    .borrow_mut()
                    .sync_rollback_effects(id, prev_base_ver);
                return;
            }
            let should_flush = {
                let mut inner = self.inner.borrow_mut();
                let subs_head = match inner.node_mut(id) {
                    Some(n) => {
                        if let NodeKind::Atom(a) = &mut n.kind {
                            a.val = prev_base_slot;
                            a.base_ver += 1;
                        }
                        n.version += 1;
                        n.subs_head
                    }
                    None => return,
                };
                inner.sync_rollback_effects(id, prev_base_ver);
                if subs_head != NONE {
                    inner.propagate(id, subs_head);
                }
                inner.batch_depth == 0 && inner.qh.is_some()
            };
            if should_flush {
                self.flush_scope();
            }
            return;
        }

        let base_same = values_equal(&eq, &cur_base, &prev_base_slot);
        if !base_same
            && let Some(n) = self.inner.borrow_mut().node_mut(id)
            && let NodeKind::Atom(a) = &mut n.kind
            && let Some(ext) = a.ext.as_mut()
        {
            ext.base_val = Rc::clone(&prev_base);
            ext.base_ver += 1;
            a.base_ver = ext.base_ver;
        }

        let next_eff_slot = ValSlot::from_any(intents.fold(prev_base));

        let same_as_pre_settle = values_equal(&eq, &prev_eff_slot, &next_eff_slot);
        if same_as_pre_settle {
            let same_as_cur = values_equal(&eq, &cur_eff, &next_eff_slot);
            // Declared before the borrow so that they are dropped after it.
            let mut displaced = next_eff_slot;
            let mut pruned = None;
            let mut inner = self.inner.borrow_mut();
            let subs_head = match inner.node_mut(id) {
                Some(n) => {
                    if let NodeKind::Atom(a) = &mut n.kind {
                        if !same_as_cur {
                            core::mem::swap(&mut a.val, &mut displaced);
                        }
                        pruned = a.maybe_prune_ext();
                    }
                    if same_as_cur {
                        NONE
                    } else {
                        n.version += 1;
                        n.subs_head
                    }
                }
                None => return,
            };
            inner.sync_rollback_effects(id, prev_eff_ver);
            if subs_head != NONE {
                inner.propagate(id, subs_head);
            }
            drop(inner);
            drop((displaced, pruned));
            return;
        }

        self.apply_atom_effective_value(id, next_eff_slot);
        let mut inner = self.inner.borrow_mut();
        if let Some(n) = inner.node_mut(id)
            && let NodeKind::Atom(a) = &mut n.kind
        {
            let pruned = a.maybe_prune_ext();
            drop(inner);
            drop(pruned);
        }
    }

    pub(crate) fn has_active_draft_impl(&self) -> bool {
        self.inner.borrow().draft.is_some()
    }

    pub(crate) fn active_draft_impl(&self) -> Option<Rc<dyn DraftInterceptor>> {
        self.inner.borrow().draft.clone()
    }

    pub(crate) fn with_draft_impl<R>(
        &self,
        draft: Option<Rc<dyn DraftInterceptor>>,
        f: impl FnOnce() -> R,
    ) -> R {
        let prev = core::mem::replace(&mut self.inner.borrow_mut().draft, draft);
        let _guard = DropGuard::new(prev, |p| {
            self.inner.borrow_mut().draft = p;
        });
        f()
    }

    pub(crate) fn eval_computed_for_draft_impl(
        &self,
        id: NodeId,
        draft: Rc<dyn DraftInterceptor>,
    ) -> Result<AnyVal, CoreError> {
        let retainer = Rc::clone(&draft);
        let (prev_sub, prev_draft, compute_fn, prev_val) = {
            let mut inner = self.inner.borrow_mut();
            let pf = match inner.node(id) {
                Some(n) if matches!(n.kind, NodeKind::Computed(_)) => n.flags,
                _ => return Err(CoreError::Disposed),
            };
            if (pf & F_RECURSED_CHECK) != 0 {
                return Err(CoreError::Cycle);
            }
            let prev_sub = inner.active_sub.take();
            let prev_draft = inner.draft.replace(draft);
            let n = inner.node_mut(id).expect("checked alive");
            n.flags |= F_RECURSED_CHECK;
            match &n.kind {
                NodeKind::Computed(c) => (
                    prev_sub,
                    prev_draft,
                    Rc::clone(&c.compute_fn),
                    c.val.clone(),
                ),
                _ => return Err(CoreError::Disposed),
            }
        };

        let _guard = DropGuard::new((prev_sub, prev_draft), |(ps, pd)| {
            let mut inner = self.inner.borrow_mut();
            inner.active_sub = ps;
            inner.draft = pd;
            if let Some(n) = inner.node_mut(id) {
                n.flags &= !F_RECURSED_CHECK;
            }
        });
        let cx = EvalContext {
            scope: self,
            tracking: false,
        };
        // The closure owns the internal atoms it reads, which would go away with the computed.
        retainer.retain(id, &|| Rc::new(Rc::clone(&compute_fn)));
        let prev_any = prev_val.as_ref().map(ValSlot::as_any);
        Ok(compute_fn(&cx, prev_any).to_any_val())
    }

    pub(crate) fn poll_external_if_needed_impl(&self, id: NodeId) {
        let poll = {
            let inner = self.inner.borrow();
            inner.node(id).and_then(|n| {
                if (n.flags & F_EXTERNAL) != 0
                    && let NodeKind::Atom(a) = &n.kind
                {
                    return a.external_poll.clone();
                }
                None
            })
        };
        if let Some(p) = poll {
            self.with_draft_impl(None, || {
                self.untracked(|| p(self));
            });
        }
    }

    pub(crate) fn is_external_node_impl(&self, id: NodeId) -> bool {
        self.inner
            .borrow()
            .node(id)
            .is_some_and(|n| (n.flags & F_EXTERNAL) != 0)
    }

    pub(crate) fn alloc_token_impl(&self) -> u64 {
        self.inner.borrow_mut().alloc_token()
    }

    pub(crate) fn schedule_flush_hook_impl(&self, token: u64, hook: Rc<dyn Fn()>) {
        let should_flush = {
            let mut inner = self.inner.borrow_mut();
            if !inner.flush_hooks.iter().any(|(t, _)| *t == token) {
                inner.flush_hooks.push_back((token, hook));
            }
            inner.batch_depth == 0
        };
        if should_flush {
            self.flush_scope();
        }
    }

    pub(crate) fn remove_flush_hook_impl(&self, token: u64) {
        let removed = {
            let mut inner = self.inner.borrow_mut();
            let at = inner.flush_hooks.iter().position(|(t, _)| *t == token);
            at.and_then(|at| inner.flush_hooks.remove(at))
        };
        drop(removed);
    }

    pub(crate) fn register_keyed_atom_impl(&self, key: &str, id: NodeId) {
        let mut pruned = None;
        let buffered = {
            let mut inner = self.inner.borrow_mut();
            let expected_tid = inner.node(id).and_then(|n| match &n.kind {
                NodeKind::Atom(a) => Some(a.val.type_id()),
                _ => None,
            });
            if expected_tid.is_none() {
                return;
            }
            if let Some(prev_key) = inner.keyed_rev.insert(id, String::from(key))
                && prev_key != key
                && inner.keyed.get(&prev_key) == Some(&id)
            {
                inner.keyed.remove(&prev_key);
            }
            if let Some(old_id) = inner.keyed.insert(String::from(key), id)
                && old_id != id
            {
                inner.keyed_rev.remove(&old_id);
                if let Some(old_n) = inner.node_mut(old_id)
                    && let NodeKind::Atom(old_a) = &mut old_n.kind
                {
                    if let Some(old_ext) = old_a.ext.as_mut()
                        && old_ext.key.as_deref() == Some(key)
                    {
                        old_ext.key = None;
                    }
                    pruned = old_a.maybe_prune_ext();
                }
            }
            if let Some(n) = inner.node_mut(id)
                && let NodeKind::Atom(a) = &mut n.kind
                && let Some(ext) = a.ext.as_mut()
            {
                ext.key = Some(String::from(key));
            }
            match inner.hydrated.get(key) {
                Some(hv) if Some((**hv).type_id()) == expected_tid => inner.hydrated.remove(key),
                _ => None,
            }
        };
        drop(pruned);
        if let Some(val) = buffered {
            self.write_atom_base_raw_impl(id, val);
        }
    }

    pub(crate) fn buffer_hydrated_value_impl(&self, key: String, val: AnyVal) {
        let replaced = self.inner.borrow_mut().hydrated.insert(key, val);
        drop(replaced);
    }

    pub(crate) fn delete_hydrated_key_impl(&self, key: &str) {
        let removed = self.inner.borrow_mut().hydrated.remove(key);
        drop(removed);
    }

    pub(crate) fn find_keyed_atom_impl(&self, key: &str) -> Option<NodeId> {
        self.inner.borrow().keyed.get(key).copied()
    }

    pub(crate) fn find_atom_key_impl(&self, id: NodeId) -> Option<String> {
        let inner = self.inner.borrow();
        if let Some(k) = inner.keyed_rev.get(&id) {
            return Some(k.clone());
        }
        if let Some(NodeKind::Atom(a)) = inner.node(id).map(|n| &n.kind)
            && let Some(ext) = &a.ext
            && let Some(k) = &ext.key
            && inner.keyed.get(k) == Some(&id)
        {
            return Some(k.clone());
        }
        None
    }

    pub(crate) fn is_node_alive_impl(&self, id: NodeId) -> bool {
        self.inner.borrow().node(id).is_some()
    }

    pub(crate) fn keyed_atoms_impl(&self) -> Vec<(String, NodeId)> {
        self.inner
            .borrow()
            .keyed
            .iter()
            .map(|(k, &v)| (k.clone(), v))
            .collect()
    }

    pub(crate) fn push_write_capture_impl(&self, token: u64, capture: WriteCaptureFn) {
        self.inner
            .borrow_mut()
            .write_captures
            .push((token, capture));
    }

    pub(crate) fn pop_write_capture_impl(&self, token: u64) {
        let removed = {
            let mut inner = self.inner.borrow_mut();
            let at = inner.write_captures.iter().rposition(|(t, _)| *t == token);
            at.map(|at| inner.write_captures.remove(at))
        };
        drop(removed);
    }

    pub(crate) fn should_forward_captured_write_impl(&self) -> bool {
        let inner = self.inner.borrow();
        inner.write_captures.len() > 1
            || inner
                .inst_entries
                .iter()
                .any(|e| e.hooks.on_write.is_some())
    }

    pub(crate) fn change_origin_impl(&self) -> usize {
        self.inner.borrow().change_origin
    }

    /// Returns the previous origin.
    pub(crate) fn set_change_origin_impl(&self, origin: usize) -> usize {
        core::mem::replace(&mut self.inner.borrow_mut().change_origin, origin)
    }

    pub(crate) fn is_capturing_writes_impl(&self) -> bool {
        !self.inner.borrow().write_captures.is_empty()
    }

    pub(crate) fn has_write_listeners_impl(&self) -> bool {
        let inner = self.inner.borrow();
        !inner.write_captures.is_empty()
            || inner
                .inst_entries
                .iter()
                .any(|e| e.hooks.on_write.is_some())
    }

    pub(crate) fn emit_captured_write_impl(
        &self,
        id: NodeId,
        prev_base: &AnyVal,
        next_base: &AnyVal,
        prev_base_ver: u64,
    ) {
        self.notify_write_instrumentation(id, prev_base, next_base, prev_base_ver);
    }

    pub(crate) fn register_instrumentation_impl(&self, hooks: ScopeInstrumentation) -> HookGuard {
        let token = {
            let mut inner = self.inner.borrow_mut();
            let tok = inner.alloc_token();
            inner.inst_entries.push(InstEntry { token: tok, hooks });
            tok
        };
        let weak_sc = self.downgrade();
        HookGuard::from_cancel(Box::new(move || {
            let Some(sc) = weak_sc.upgrade() else {
                return;
            };
            let removed = {
                let mut inner = sc.inner.borrow_mut();
                let mut dropped = Vec::new();
                let mut i = 0;
                while i < inner.inst_entries.len() {
                    if inner.inst_entries[i].token == token {
                        dropped.push(inner.inst_entries.swap_remove(i));
                    } else {
                        i += 1;
                    }
                }
                dropped
            };
            drop(removed);
        }))
    }

    pub(crate) fn create_external_signal_impl<T: 'static>(
        &self,
        initial: T,
        equals: Option<TypedEqFn<T>>,
        poll: ExternalPollFn,
        on_watched: Option<WatchedCallback>,
        on_unwatched: Option<UnwatchedCallback>,
    ) -> Computed<T> {
        let eq = match equals {
            Some(f) => wrap_typed_eq(f),
            None => ptr_only_eq(),
        };
        let mut inner = self.inner.borrow_mut();
        let id = inner.alloc_node(Node {
            flags: F_IS_ATOM | F_HAS_VALUE | F_EXTERNAL,
            version: 0,
            mark: 0,
            subs_head: NONE,
            subs_tail: NONE,
            kind: NodeKind::Atom(AtomData {
                val: ValSlot::from_value(initial),
                eq,
                base_ver: 0,
                ext: None,
                external_poll: Some(poll),
            }),
        });
        if on_watched.is_some() || on_unwatched.is_some() {
            let tok = inner.alloc_token();
            drop(inner.add_hook_entry(id, tok, on_watched, on_unwatched));
        }
        Computed::from_id(id)
    }

    pub(crate) fn update_external_silent_impl(&self, id: NodeId, next_val: AnyVal) -> bool {
        let next_slot = ValSlot::from_any(next_val);
        let (prev_val, eq) = {
            let inner = self.inner.borrow();
            let Some(n) = inner.node(id) else {
                return false;
            };
            match &n.kind {
                NodeKind::Atom(a) => (a.val.clone(), a.eq.clone()),
                _ => return false,
            }
        };
        if values_equal(&eq, &prev_val, &next_slot) {
            return false;
        }
        let mut inner = self.inner.borrow_mut();
        if let Some(n) = inner.node_mut(id)
            && let NodeKind::Atom(a) = &mut n.kind
        {
            a.val = next_slot;
            a.base_ver += 1;
            n.version += 1;
            return true;
        }
        false
    }

    pub(crate) fn emit_external_impl(&self, id: NodeId, next_val: AnyVal) -> bool {
        let next_slot = ValSlot::from_any(next_val);
        let (prev_val, eq) = {
            let inner = self.inner.borrow();
            let Some(n) = inner.node(id) else {
                return false;
            };
            match &n.kind {
                NodeKind::Atom(a) => (a.val.clone(), a.eq.clone()),
                _ => return false,
            }
        };
        if values_equal(&eq, &prev_val, &next_slot) {
            return false;
        }
        let (should_flush, displaced) = {
            let mut inner = self.inner.borrow_mut();
            if let Some(n) = inner.node_mut(id)
                && let NodeKind::Atom(a) = &mut n.kind
            {
                a.base_ver += 1;
            }
            inner.emit_atom_inner(id, next_slot)
        };
        drop(displaced);
        if should_flush {
            self.flush_scope();
        }
        true
    }

    pub(crate) fn propagate_external_impl(&self, id: NodeId) {
        let mut inner = self.inner.borrow_mut();
        let head = inner.node(id).map_or(NONE, |n| n.subs_head);
        if head != NONE {
            inner.propagate(id, head);
        }
    }

    pub(crate) fn batch_depth_impl(&self) -> i32 {
        self.inner.borrow().batch_depth
    }

    pub(crate) fn dep_link_count_impl(&self, id: NodeId) -> usize {
        let inner = self.inner.borrow();
        let mut cur = match inner.node(id).map(|n| &n.kind) {
            Some(NodeKind::Computed(c)) => c.deps,
            _ => return 0,
        };
        let mut n = 0;
        while cur != NONE {
            n += 1;
            cur = inner.link(cur).next_dep;
        }
        n
    }

    pub(crate) fn sub_link_count_impl(&self, id: NodeId) -> usize {
        let inner = self.inner.borrow();
        let mut cur = inner.node(id).map_or(NONE, |n| n.subs_head);
        let mut n = 0;
        while cur != NONE {
            n += 1;
            cur = inner.link(cur).next_sub;
        }
        n
    }

    pub(crate) fn is_watching_impl(&self, id: NodeId) -> bool {
        self.inner
            .borrow()
            .node(id)
            .is_some_and(|n| (n.flags & F_WATCHING) != 0)
    }

    pub(crate) fn is_unwatched_impl(&self, id: NodeId) -> bool {
        self.inner
            .borrow()
            .node(id)
            .is_some_and(|n| (n.flags & F_UNWATCHED) != 0)
    }

    pub(crate) fn node_version_impl(&self, id: NodeId) -> u64 {
        self.inner.borrow().node(id).map_or(0, |n| n.version)
    }

    pub(crate) fn has_atom_ext_impl(&self, id: NodeId) -> bool {
        self.inner.borrow().node(id).is_some_and(|n| match &n.kind {
            NodeKind::Atom(a) => a.ext.is_some(),
            _ => false,
        })
    }

    pub(crate) fn report_error_impl(&self, message: &str, source: ErrorSource) {
        self.notify_error_instrumentation(message, source);
    }

    pub(crate) fn with_hydrating_impl<R>(&self, f: impl FnOnce() -> R) -> R {
        let prev = {
            let mut inner = self.inner.borrow_mut();
            let p = inner.hydrating;
            inner.hydrating = true;
            p
        };
        let _guard = DropGuard::new(prev, |p| {
            self.inner.borrow_mut().hydrating = p;
        });
        f()
    }

    pub(crate) fn is_hydrating_impl(&self) -> bool {
        self.inner.borrow().hydrating
    }

    pub(crate) fn get_or_init_ext_impl<E: 'static>(&self, init: impl FnOnce() -> E) -> Rc<E> {
        let tid = core::any::TypeId::of::<E>();
        {
            let inner = self.inner.borrow();
            if let Some(ext) = inner.extensions.as_ref().and_then(|m| m.get(&tid)) {
                return Rc::clone(ext)
                    .downcast::<E>()
                    .expect("scope extension type mismatch");
            }
        }
        let created = Rc::new(init());
        // Outlives the borrow in case `init` installed another instance meanwhile.
        let any_val: AnyVal = created;
        let mut inner = self.inner.borrow_mut();
        let map = inner.extensions.get_or_insert_with(BTreeMap::new);
        let entry = map.entry(tid).or_insert_with(|| Rc::clone(&any_val));
        Rc::clone(entry)
            .downcast::<E>()
            .expect("scope extension type mismatch")
    }
}

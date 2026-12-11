use crate::{
    bitmap::{Bitmap, MAX_BITMAP_BITS},
    collections::{InlineVec, PreallocSet, PreallocVec},
    message::{ChunkMsg, Queued},
    node::SeacastNode,
    state::{GroupBits, PeerSet, PushCand},
    traits::{ChunkBuffer, ObjectCatalog, RngSource, RuntimeEnv},
    types::{
        CapacityConfig, Colour, Duty, FamilyId, GroupId, PeerId, Timestamp, TypeId, TypeParams,
    },
};

/// Per-node state owned by unsolicited pushes: refused source plans and
/// target-ranking scratch.
pub struct PushState {
    /// As a source: the pushes planned at `publish` that were not made, and so
    /// are owed. With the pushes made, the plan (`seacast.md` §4.7
    /// `planned`): whom a chunk is not offered at its acknowledgement.
    pub plan_refused: PreallocSet<(PeerId, GroupId, u32)>,
    /// Scratch for the candidates of a push while they are ordered.
    pub(crate) push_scratch: PreallocVec<PushCand>,
}

impl PushState {
    pub(crate) fn new(cap: &CapacityConfig) -> Self {
        Self {
            plan_refused: PreallocSet::with_capacity(cap.max_stored_chunks),
            push_scratch: PreallocVec::with_capacity(cap.max_peers),
        }
    }

    pub(crate) fn disconnect_peer(&mut self, peer: PeerId) {
        self.plan_refused.retain(|&(q, _, _)| q != peer);
    }

    pub(crate) fn remove_groups(&mut self, gone: impl Fn(&GroupId) -> bool) {
        self.plan_refused.retain(|(_, of, _)| !gone(of));
    }

    pub(crate) fn was_refused(&self, peer: PeerId, group: GroupId, index: u32) -> bool {
        self.plan_refused.contains(&(peer, group, index))
    }
}

/// Peers one chunk of a published group is planned for: its budget `R`, with
/// room above it.
const MAX_PLAN_TARGETS: usize = 8;

impl<B: ChunkBuffer> SeacastNode<B> {
    pub(crate) fn push_published<E, C, R>(
        &mut self,
        group: GroupId,
        n: u32,
        now: Timestamp,
        env: &mut E,
        catalog: &C,
        rng: &mut R,
    ) where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
        R: RngSource,
    {
        self.groups.put_bits(group, GroupBits::Origin, Bitmap::new());

        let prm = catalog.params(group.type_id);
        let r = prm.push.r;
        let paced = prm.availability.paced_announcements();
        // A chunk's targets are at most its budget. A chunk the plan has no room for is
        // pushed to nobody, and so stays in what the relation peers are offered
        // below.
        let mut plan: InlineVec<(u32, InlineVec<PeerId, MAX_PLAN_TARGETS>), MAX_BITMAP_BITS> =
            InlineVec::new();
        for i in 0..n {
            let Some(f) = self.chunks.get(&(group, i)).cloned() else {
                continue;
            };
            let wants =
                |node: &Self, q: PeerId| node.wants_from_me(q, &group, catalog).has(f.index);
            let pool = self.source_set(&f, catalog);
            let chosen = self.choose_push(&f, &group, pool, &wants, r, true, now, catalog, rng);
            let targets = InlineVec::<PeerId, MAX_PLAN_TARGETS>::from_slice(&chosen);
            self.peer_scratch = chosen;
            if !plan.push((i, targets)) {
                break;
            }
            for &p in &targets {
                self.note_push(p, group, i, now, catalog);
            }
        }

        // The peers given their leading holding in this pass carry its mark.
        self.mark += 1;
        let mark = self.mark;
        // Under `link_adaptive` a plan may have more targets than `r`.
        let copies = plan.iter().map(|(_, targets)| targets.len()).max().unwrap_or(0);
        for copy in 0..copies {
            for &(i, ref targets) in plan.iter() {
                if copy < targets.len() {
                    let p = targets[copy];
                    let Some(f) = self.chunks.get(&(group, i)).cloned() else {
                        continue;
                    };
                    let first = self.slots.get_mut(p).is_some_and(|slot| {
                        let first = slot.mark != mark;
                        slot.mark = mark;
                        first
                    });
                    if first && !paced {
                        let bits =
                            self.groups.bits(&group, GroupBits::Origin).unwrap_or(Bitmap::EMPTY) |
                                Bitmap::singleton(i);
                        let holding = self.holding_of(group, bits, catalog);
                        if holding.claim_all {
                            self.groups.rec(group).claimed_all = true;
                        }
                        self.enqueue(p, Queued::from_have(holding), true, env);
                    }
                    if !self.enqueue(p, Queued::from_chunk(&f, false), false, env) {
                        self.unpush(p, group, i, env, catalog);
                    }
                }
            }
        }
    }

    /// Returns the suppression scope of `group`: peers that may push this
    /// family to us (`seacast.md` §4.2 `suppression_scope`).
    pub fn suppression_scope<C>(&self, group: &GroupId, catalog: &C) -> PeerSet
    where
        C: ObjectCatalog<B>,
    {
        let t = group.type_id;
        PeerSet::Scope(t, catalog.family(group), catalog.params(t).relations.m.max(1))
    }

    /// Forwards a verified chunk along each `(group, index)` axis in `axes`
    /// where we have `FORWARD` duty (`seacast.md` §4.4 `forward`).
    pub fn forward<E, C, R>(
        &mut self,
        chunk: &ChunkMsg<B>,
        from_peer: PeerId,
        axes: &[(GroupId, u32)],
        env: &mut E,
        catalog: &C,
        rng: &mut R,
    ) where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
        R: RngSource,
    {
        for &(g, i) in axes {
            if self.expired(&g) || self.dropped(&g) {
                continue;
            }
            let t = g.type_id;
            let paced = catalog.params(t).availability.paced_announcements();
            if catalog.duty_for(&g) != Duty::Forward {
                continue;
            }
            let fam = catalog.family(&g);
            let m = catalog.params(t).relations.m.max(1) as u32;
            let c = (i % m) as u16;
            let pushees = self.out_pushees(t, fam, c);
            let held = |node: &Self, q: PeerId| {
                node.pairs.peer_has(&(q, g)).map(|e| e.has(i)).unwrap_or(false)
            };
            let cand = |node: &Self, q: PeerId| {
                !held(node, q) &&
                    q != from_peer &&
                    node.interest_of_peer(q, &g, catalog).has(i) &&
                    !node.pairs.peer_has(&(q, g)).map(|e| e.complete).unwrap_or(false)
            };
            let holding = self.peers_of(pushees).filter(|&q| held(self, q)).count();
            let budget = if self.pushes(&g, env.now(), catalog) {
                self.config.r_node(catalog.params(g.type_id)).saturating_sub(holding)
            } else {
                0
            };
            let targets =
                self.choose_push(chunk, &g, pushees, &cand, budget, false, env.now(), catalog, rng);
            for &q in targets.iter() {
                let entry = Queued::Chunk { group: g, index: i, solicited: false };
                if self.enqueue(q, entry, false, env) {
                    self.note_push(q, g, i, env.now(), catalog);
                } else if !paced {
                    self.owe(q, g, Bitmap::singleton(i), env);
                }
            }
            if paced {
                self.peer_scratch = targets;
                continue;
            }
            let full_offers = catalog.params(t).availability.full_offers;
            let offer_cand = |node: &Self, q: PeerId| {
                if full_offers {
                    q != from_peer && !node.peer_has_group(q, &g, catalog)
                } else {
                    cand(node, q)
                }
            };
            self.offer_forwarded((g, i), pushees, &targets, offer_cand, env, catalog, rng);
            self.peer_scratch = targets;
            self.announce_extra(g, i, env, catalog);
        }
        self.put_gossip(chunk, catalog);
    }

    /// Chooses up to `budget` push targets among the peers of `set` that `cand`
    /// accepts (`seacast-lite.md` §5.3 `choose_push`, `[c16]`). The targets
    /// come in the node's peer scratch, which the caller gives back
    /// (`self.peer_scratch`).
    #[allow(clippy::too_many_arguments)]
    pub fn choose_push<C, R>(
        &mut self,
        chunk: &ChunkMsg<B>,
        group: &GroupId,
        set: PeerSet,
        cand: &impl Fn(&Self, PeerId) -> bool,
        budget: usize,
        at_source: bool,
        now: Timestamp,
        catalog: &C,
        rng: &mut R,
    ) -> PreallocVec<PeerId>
    where
        C: ObjectCatalog<B>,
        R: RngSource,
    {
        let mut targets = std::mem::replace(&mut self.peer_scratch, PreallocVec::with_capacity(0));
        targets.clear();
        if budget == 0 {
            return targets;
        }
        let prm = catalog.params(group.type_id);
        // A peer that has its link's share of the group is offered instead.
        for q in self.peers_of(set).filter(|&q| cand(self, q) && !self.push_full(q, group, prm)) {
            let _ = targets.push(q);
        }
        // The peers on links not slow are pushed to before any other, up to
        // `r_fast` of them: an offer saves nothing on a link that keeps up.
        let adaptive = prm.push.link_adaptive;
        let budget = match adaptive {
            true => {
                let fast = targets.iter().filter(|&&q| !self.link_slow(q)).count();
                budget.max(fast.min(prm.push.r_fast))
            }
            false => budget,
        };
        if budget >= targets.len() {
            return targets;
        }
        // Ordered by the tiebreak, larger first; under `[c16]` the proven come before
        // the unproven and, of each, those that know less first. A total order, so
        // that the sort needs no buffer.
        let card16 = self.config.card16_enabled;
        let mut order =
            std::mem::replace(&mut self.push.push_scratch, PreallocVec::with_capacity(0));
        order.clear();
        for &p in targets.iter() {
            let (unproven, known) = if card16 {
                let has_bits = &self.pairs.has_bits(&(p, *group));
                let pushed_bits = &self.pairs.pushed_bits(&(p, *group));
                (self.guard_fails(p, group, now, prm), (has_bits | pushed_bits).popcount())
            } else {
                (false, 0)
            };
            let tie = (catalog.tiebreak(&chunk.cached_id, p), catalog.node_id(p));
            let slow = adaptive && self.link_slow(p);
            let _ = order.push(PushCand { slow, unproven, known, tie, peer: p });
        }
        order.as_mut_slice().sort_unstable_by(|a, b| {
            (a.slow, a.unproven, a.known)
                .cmp(&(b.slow, b.unproven, b.known))
                .then(b.tie.cmp(&a.tie))
                .then(a.peer.cmp(&b.peer))
        });
        if card16 && !at_source {
            // The draw stays within one class of link: the links not slow fill
            // the budget before any slow one is drawn.
            let fast = order.iter().take_while(|c| !c.slow).count();
            let (from, to) = match fast {
                0 => (0, order.len()),
                f if budget <= f => (0, f),
                f => (f, order.len()),
            };
            let class = &mut order.as_mut_slice()[from..to];
            // Of the proven, those at or under the median of what they know: drawn at
            // random, ahead of the rest.
            let proven = class.iter().take_while(|c| !c.unproven).count();
            if proven > 0 {
                let median = class[(proven - 1) / 2].known;
                let pool = class[..proven].iter().take_while(|c| c.known <= median).count();
                rng.sample_in_place(&mut class[..pool], (budget - from).min(pool));
            }
        }
        targets.clear();
        for c in order.iter().take(budget) {
            let _ = targets.push(c.peer);
        }
        self.push.push_scratch = order;
        targets
    }

    /// Whether `peer` holds or has been pushed its link's share of `group`'s
    /// `N`, `slow_push_pct` on a slow link and `fast_push_pct` on another: it
    /// is pushed no more of it. Only under `link_adaptive`, and for a coded
    /// group whose shape is known.
    fn push_full(&self, peer: PeerId, group: &GroupId, prm: &TypeParams) -> bool {
        if !prm.push.link_adaptive {
            return false;
        }
        let pct = match self.link_slow(peer) {
            true => prm.push.slow_push_pct,
            false => prm.push.fast_push_pct,
        };
        if pct >= 100 {
            return false;
        }
        let Some(shape) = self.groups.get(group).and_then(|rec| rec.hdr) else {
            return false;
        };
        if shape.k >= shape.n {
            return false;
        }
        let key = (peer, *group);
        let known = self.pairs.has_bits(&key) | self.pairs.pushed_bits(&key);
        known.popcount() >= crate::types::share(shape.n, pct)
    }

    /// Whether chunks of type `t` are pushed (`PushParams::eager`).
    #[inline]
    pub(crate) fn eager<C: ObjectCatalog<B>>(&self, t: TypeId, catalog: &C) -> bool {
        catalog.params(t).push.eager
    }

    /// Whether a chunk of `group` is pushed as it is forwarded or rebuilt:
    /// its type's `eager`, within `push_phase` of the group's first chunk.
    #[inline]
    pub(crate) fn pushes<C>(&self, group: &GroupId, now: Timestamp, catalog: &C) -> bool
    where
        C: ObjectCatalog<B>,
    {
        let t = group.type_id;
        let phase = catalog.params(t).push.push_phase;
        // The group's record is read only for a type with a phase.
        let within = || {
            let first = self.groups.get(group).and_then(|rec| rec.first_chunk);
            first.is_none_or(|at| now - at < phase)
        };
        self.eager(t, catalog) && (phase == f64::INFINITY || within())
    }

    /// Proof guard (`seacast-lite.md` §5.3 `guard_fails(p, g)` `[c16]`):
    /// Demotes a peer that has been pushed at least `R_NODE` chunks of `group`,
    /// the first more than `GUARD_GRACE` ago, without sending any `Have`
    /// holding for `group`.
    pub fn guard_fails(
        &self,
        peer: PeerId,
        group: &GroupId,
        now: Timestamp,
        prm: &TypeParams,
    ) -> bool {
        let Some(e) = self.pairs.pushed(&(peer, *group)) else {
            return false;
        };
        let Some(first_push) = e.first_push else {
            return false;
        };
        let has_any_have = self.pairs.peer_has(&(peer, *group)).is_some();
        (e.popcount() as usize) >= self.config.r_node(prm) &&
            (now - first_push) > prm.push.guard_grace &&
            !has_any_have
    }

    /// Records a chosen push to `peer` under every group the chunk fills, from
    /// the ids alone (`seacast.md` §4.4 `note_push`, R4): a chunk sent
    /// through one axis is not offered or repaired to that peer through
    /// another.
    pub fn note_push<C>(
        &mut self,
        peer: PeerId,
        group: GroupId,
        index: u32,
        now: Timestamp,
        catalog: &C,
    ) where
        C: ObjectCatalog<B>,
    {
        self.mark_pushed(peer, group, index, now, catalog.params(group.type_id).push.push_ttl);
        for (g2, i2) in catalog.cross(&group, index) {
            self.mark_pushed(peer, g2, i2, now, catalog.params(g2.type_id).push.push_ttl);
        }
    }

    fn mark_pushed(
        &mut self,
        peer: PeerId,
        group: GroupId,
        index: u32,
        now: Timestamp,
        push_ttl: u32,
    ) {
        let mut e = self.pairs.pushed(&(peer, group)).unwrap_or_default();
        if e.is_empty() {
            e.first_push = Some(now);
        }
        e.set(index);
        e.ttl = push_ttl;
        self.pairs.set_pushed((peer, group), e);
    }

    /// Converts a skipped or refused push into an owed offer if `peer` is in
    /// the push relation (`unpush`).
    pub fn unpush<E, C>(
        &mut self,
        peer: PeerId,
        group: GroupId,
        index: u32,
        env: &mut E,
        catalog: &C,
    ) where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        let t = group.type_id;
        // Not counted under any group `note_push` marked.
        for (g2, i2) in core::iter::once((group, index)).chain(catalog.cross(&group, index)) {
            if let Some(mut e) = self.pairs.pushed(&(peer, g2)) {
                e.clear(i2);
                self.pairs.set_pushed((peer, g2), e);
            }
        }
        let fam = catalog.family(&group);
        let m = catalog.params(t).relations.m.max(1) as u32;
        let c = (index % m) as u16;
        // Owed to a relation peer, or at a source to a peer of the pool the push was
        // planned from, where it stays in the plan (§4.7).
        let source = self.groups.has_bits(&group, GroupBits::Origin);
        if source {
            self.push.plan_refused.insert((peer, group, index));
        }
        let pooled = source && self.in_set(self.source_pool(t, fam, c), peer);
        if !catalog.params(t).availability.paced_announcements() &&
            (self.push_out.contains(&(peer, t, fam, c)) || pooled)
        {
            self.owe(peer, group, Bitmap::singleton(index), env);
        }
    }

    /// Whom a source pushes below `STRIPE_UPLINK`, and offers to: the relation,
    /// or with none in the family for the colour, the links. The caller filters
    /// by interest (`seacast.md` §4.7 `source_pool`).
    pub fn source_pool(&self, t: TypeId, fam: FamilyId, colour: Colour) -> PeerSet {
        let relation = self.out_pushees(t, fam, colour);
        if self.count(relation) == 0 { self.links(t) } else { relation }
    }

    /// The peers a source's pushes of `chunk` are chosen from, before their
    /// interest is looked at (`seacast.md` §4.7 `candidates_for_source`). A
    /// node that follows its links takes every link at any uplink:
    /// `choose_push` takes those not slow first.
    pub fn source_set<C>(&self, chunk: &ChunkMsg<B>, catalog: &C) -> PeerSet
    where
        C: ObjectCatalog<B>,
    {
        let g = chunk.group;
        let t = g.type_id;
        let stripe =
            self.config.card13_enabled && self.config.uplink_bps >= self.config.stripe_uplink_bps;
        if stripe || catalog.params(t).push.link_adaptive {
            return self.links(t);
        }
        let fam = catalog.family(&g);
        let m = catalog.params(t).relations.m.max(1) as u32;
        self.source_pool(t, fam, (chunk.index % m) as u16)
    }

    /// Returns `true` if `peer` is projected to reach `K` for `group` without
    /// further unsolicited pushes (`seacast.md` §4.9 `projected(p, g)`,
    /// `[c12]`).
    pub fn projected<C>(&self, peer: PeerId, group: &GroupId, catalog: &C) -> bool
    where
        C: ObjectCatalog<B>,
    {
        let Some(h) = self.groups.get(group).and_then(|r| r.hdr.as_ref()) else {
            return false;
        };
        let k = h.k;
        let n = h.n;
        if k == n {
            return false;
        }
        let has = &self.pairs.has_bits(&(peer, *group));
        let sent = self.pairs.sent_to(&(peer, *group)).unwrap_or_default();
        let unconfirmed = sent.and_not(has).popcount();
        has.popcount() + catalog.params(group.type_id).push.fan_in * unconfirmed >= k
    }
}

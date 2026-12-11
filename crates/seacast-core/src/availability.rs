use crate::{
    bitmap::Bitmap,
    collections::{InlineVec, PreallocDeque, PreallocVec},
    message::{ChunkMsg, Have, QueueEntry, Queued},
    node::SeacastNode,
    state::{GossipHistory, Group, GroupBits, MAX_GOSSIP_GROUPS, PeerSet},
    traits::{ChunkBuffer, ObjectCatalog, RngSource, RuntimeEnv, TimerEvent},
    types::{
        AnnounceWidth, AvailabilityParams, CapacityConfig, GenerationPeerId, GroupId, GroupState,
        PeerId, SourceOffers, Timestamp, TypeId,
    },
};

/// One peer's pending gossip, stamped with its connection and timing.
pub type PacedGossip =
    (GenerationPeerId, InlineVec<(GroupId, Bitmap), MAX_GOSSIP_GROUPS>, Timestamp, f64);

/// Per-node state owned by availability announcements: gossip history and
/// paced gossip queue.
pub struct AvailabilityState {
    pub gossip_history: GossipHistory,
    pub pace_queue: PreallocDeque<PacedGossip>,
    pub pace_timer_active: bool,
}

impl AvailabilityState {
    pub(crate) fn new(cap: &CapacityConfig) -> Self {
        Self {
            gossip_history: GossipHistory::with_capacity(6, 3, cap.max_groups),
            pace_queue: PreallocDeque::with_capacity(cap.max_peers * 4),
            pace_timer_active: false,
        }
    }

    pub(crate) fn remove_group(&mut self, group: &GroupId) {
        self.gossip_history.remove_group(group);
        for idx in 0..self.pace_queue.len() {
            if let Some((_, items, ..)) = self.pace_queue.get_mut(idx) {
                items.retain(|(g, _)| g != group);
            }
        }
    }

    pub(crate) fn gossip_step(
        &mut self,
        waiting: &[TypeId],
    ) -> InlineVec<(GroupId, Bitmap), MAX_GOSSIP_GROUPS> {
        let bits = self.gossip_history.gossip_group_bits(waiting);
        self.gossip_history.shift(waiting);
        bits
    }
}

/// The peers the heartbeat gossip of a type goes to, of `eligible`
/// (`D_LAZY`, `GOSSIP_FACTOR`).
fn gossip_width(prm: &AvailabilityParams, eligible: usize) -> usize {
    let factor_n = ((prm.gossip_factor * (eligible as f64)).floor()) as usize;
    eligible.min(prm.d_lazy.max(factor_n))
}

impl<B: ChunkBuffer> SeacastNode<B> {
    fn arm_announcement<E: RuntimeEnv<B>>(group: GroupId, rec: &mut Group, env: &mut E) {
        if rec.announce_armed || rec.t_of.is_none() || rec.state == Some(GroupState::Invalid) {
            return;
        }
        let now = env.now();
        if rec.deadline.is_some_and(|at| at <= now) {
            return;
        }
        rec.announce_at = rec.announce_at.max(now);
        rec.announce_armed = true;
        env.schedule_after(rec.announce_at - now, TimerEvent::AnnounceTick {
            group,
            at_bits: rec.announce_at.to_bits(),
        });
    }

    pub(crate) fn schedule_announcement<E: RuntimeEnv<B>>(&mut self, group: GroupId, env: &mut E) {
        if let Some(rec) = self.groups.get_mut(&group) {
            Self::arm_announcement(group, rec, env);
        }
    }

    pub(crate) fn schedule_link_announcements<E: RuntimeEnv<B>>(&mut self, t: TypeId, env: &mut E) {
        for (&group, rec) in self.groups.iter_mut() {
            if rec.t_of == Some(t) {
                Self::arm_announcement(group, rec, env);
            }
        }
    }

    fn servable_bits(&self, group: &GroupId) -> Bitmap {
        let bits = |field| self.groups.bits(group, field).unwrap_or(Bitmap::EMPTY);
        if self.groups.has_bits(group, GroupBits::Origin) {
            return bits(GroupBits::Mine);
        }
        bits(GroupBits::Received) | bits(GroupBits::Rebuilt)
    }

    fn pending_have<C: ObjectCatalog<B>>(
        &self,
        peer: PeerId,
        group: GroupId,
        servable: Bitmap,
        catalog: &C,
    ) -> Option<Have> {
        let key = (peer, group);
        let known = self.pairs.peer_has(&key).unwrap_or_default();
        let told = self.pairs.offered_to(&key).unwrap_or(Bitmap::EMPTY);
        let interested = servable & self.interest_of_peer(peer, &group, catalog);
        let missing = interested.and_not(&known.bits);
        if known.complete || missing.and_not(&told).is_empty() {
            return None;
        }
        let bits =
            if catalog.params(group.type_id).availability.full_offers { servable } else { missing };
        Some(Have::offer(group, told | bits))
    }

    pub(crate) fn on_announce_tick<E: RuntimeEnv<B>, C: ObjectCatalog<B>, R: RngSource>(
        &mut self,
        group: GroupId,
        at_bits: u64,
        env: &mut E,
        catalog: &C,
        rng: &mut R,
    ) {
        let now = env.now();
        let prm = catalog.params(group.type_id).availability;
        let Some(rec) = self.groups.get_mut(&group) else { return };
        if !rec.announce_armed || rec.announce_at.to_bits() != at_bits {
            return;
        }
        rec.announce_armed = false;
        if !prm.paced_announcements() ||
            rec.state == Some(GroupState::Invalid) ||
            rec.deadline.is_some_and(|at| at <= now)
        {
            return;
        }
        if now < rec.announce_at {
            Self::arm_announcement(group, rec, env);
            return;
        }

        let cursor = rec.announce_cursor;
        let servable = self.servable_bits(&group);
        if servable.is_empty() {
            return;
        }
        let links = self.links(group.type_id);
        let Some(start) = cursor.or_else(|| {
            self.choose_one(links, rng, |peer| {
                self.pending_have(peer, group, servable, catalog).is_some()
            })
        }) else {
            return;
        };
        let end = (now + prm.announce_interval).max(now.next_up());
        let mut cursor = start;
        let mut left = prm.announce_peers_per_tick;
        let mut pending = false;
        for wrapped in [false, true] {
            self.walk(links, |node, peer| {
                if wrapped != (peer < start) ||
                    node.pending_have(peer, group, servable, catalog).is_none()
                {
                    return true;
                }
                pending = true;
                if node.enqueue(peer, Queued::PacedHave { group, until: end.to_bits() }, true, env)
                {
                    cursor = peer + 1;
                    left -= 1;
                }
                left != 0
            });
            if left == 0 || start == 0 {
                break;
            }
        }
        if pending {
            let rec = self.groups.rec(group);
            rec.announce_cursor = Some(cursor);
            rec.announce_at = end;
            Self::arm_announcement(group, rec, env);
        }
    }

    pub(crate) fn paced_have<C: ObjectCatalog<B>>(
        &mut self,
        peer: PeerId,
        group: GroupId,
        now: Timestamp,
        until: u64,
        catalog: &C,
    ) -> Option<Have> {
        if now >= f64::from_bits(until) ||
            !self.is_linked(peer, group.type_id) ||
            self.groups.get(&group).is_none_or(|rec| {
                rec.announce_at.to_bits() != until ||
                    rec.state == Some(GroupState::Invalid) ||
                    rec.deadline.is_some_and(|at| at <= now)
            })
        {
            return None;
        }
        let have = self.pending_have(peer, group, self.servable_bits(&group), catalog)?;
        self.pairs.record_announcement((peer, group), &have.bits).then_some(have)
    }

    /// Sends a holding on the urgent lane (`send_have(p, g)`). For paced
    /// announcements, makes the peer eligible again after a withheld write.
    pub fn send_have<E, C>(&mut self, peer: PeerId, group: GroupId, env: &mut E, catalog: &C)
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        if catalog.params(group.type_id).availability.paced_announcements() {
            // The host can ask to reissue a HAVE it held back after handoff.
            self.pairs.clear_offered_to(&(peer, group));
            self.schedule_announcement(group, env);
            return;
        }
        self.send_holding(peer, group, env, catalog);
    }

    pub(crate) fn send_holding<E, C>(
        &mut self,
        peer: PeerId,
        group: GroupId,
        env: &mut E,
        catalog: &C,
    ) where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        if catalog.params(group.type_id).availability.paced_announcements() {
            return;
        }
        let bits = self.have_bits(&group);
        let h = self.holding_of(group, bits, catalog);
        if h.claim_all {
            self.groups.rec(group).claimed_all = true;
        }
        if self.groups.has_bits(&group, GroupBits::Origin) &&
            catalog.params(group.type_id).availability.merge_holdings &&
            self.sends.merge_waiting(peer, &h)
        {
            return;
        }
        self.enqueue(peer, Queued::from_have(h), true, env);
    }

    /// Builds a holding `Have` message with `claim_all` and `complete` flags
    /// (`holding_of(g, bits)`).
    pub fn holding_of<C>(&self, group: GroupId, bits: Bitmap, catalog: &C) -> Have
    where
        C: ObjectCatalog<B>,
    {
        let n = self
            .groups
            .get(&group)
            .and_then(|r| r.hdr.as_ref())
            .map(|h| h.n)
            .or_else(|| catalog.shape_by_group(&group).map(|h| h.n))
            .unwrap_or(0);
        let (whole, done) = if self.groups.has_bits(&group, GroupBits::Origin) {
            let all_sent = n > 0 && bits.popcount() >= n;
            (all_sent, all_sent)
        } else {
            let mine_count =
                self.groups.bits(&group, GroupBits::Mine).map(|b| b.popcount()).unwrap_or(0);
            // A decoding node claims what it can produce, which may be less than all.
            let whole = n > 0 && mine_count >= n;
            let done = self
                .groups
                .get(&group)
                .and_then(|r| r.stop_pull.as_ref())
                .copied()
                .unwrap_or(false);
            (whole, done)
        };
        Have::holding(group, bits, whole, done)
    }

    /// Returns what our holding says of `group` (`have_bits(g)` in
    /// `seacast-lite.md` §4.2 `[P4]`).
    #[inline]
    pub fn have_bits(&self, group: &GroupId) -> Bitmap {
        self.groups
            .bits(group, GroupBits::Origin)
            .or_else(|| self.groups.bits(group, GroupBits::Mine))
            .unwrap_or(Bitmap::EMPTY)
    }

    /// Whether `peer` is known to hold every index of `group`.
    pub(crate) fn peer_has_group<C>(&self, peer: PeerId, group: &GroupId, catalog: &C) -> bool
    where
        C: ObjectCatalog<B>,
    {
        let Some(entry) = self.pairs.peer_has(&(peer, *group)) else {
            return false;
        };
        if entry.complete {
            return true;
        }
        let n = self
            .groups
            .get(group)
            .and_then(|r| r.hdr.as_ref())
            .map(|h| h.n)
            .or_else(|| catalog.shape_by_group(group).map(|h| h.n));
        n.is_some_and(|n| n > 0 && Bitmap::all_bits(n).and_not(&entry.bits).is_empty())
    }

    /// Sends an offer `Have(offer = true)` to `peer` for indices in `bits`
    /// (`seacast.md` §4.4 `announce`).
    pub fn announce<E, C>(
        &mut self,
        peer: PeerId,
        group: GroupId,
        bits: Bitmap,
        env: &mut E,
        catalog: &C,
    ) where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        let availability = catalog.params(group.type_id).availability;
        if availability.paced_announcements() {
            self.schedule_announcement(group, env);
            return;
        }
        if availability.full_offers {
            if self.peer_has_group(peer, &group, catalog) {
                return;
            }
            let offer_bits = self.groups.bits(&group, GroupBits::Mine).unwrap_or(Bitmap::EMPTY);
            if offer_bits.is_empty() {
                return;
            }
            let offer = Have::offer(group, offer_bits);
            if !self.enqueue(peer, Queued::from_have(offer), false, env) {
                self.owe(peer, group, offer_bits, env);
            }
            return;
        }
        let pushed_bits = &self.pairs.pushed_bits(&(peer, group));
        let peer_has_bits = &self.pairs.has_bits(&(peer, group));
        let interest = self.interest_of_peer(peer, &group, catalog);
        let b = (bits.and_not(pushed_bits).and_not(peer_has_bits)) & interest;
        if b.is_empty() {
            return;
        }
        let offer = Have::offer(group, b);
        if !self.enqueue(peer, Queued::from_have(offer), false, env) {
            self.owe(peer, group, b, env);
        }
    }

    /// Announces `(group, index)` to the links outside the relation, where the
    /// type asks for it (`announce_extra(g, i)`, `[D5]`).
    pub fn announce_extra<E, C>(&mut self, group: GroupId, index: u32, env: &mut E, catalog: &C)
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        let t = group.type_id;
        let prm = catalog.params(t);
        if prm.availability.paced_announcements() ||
            prm.availability.announce_extra != AnnounceWidth::AllJoined
        {
            return;
        }
        let fam = catalog.family(&group);
        self.for_each(PeerSet::Unrelated(t, fam, prm.relations.m.max(1)), |node, q| {
            if prm.availability.full_offers || node.wants_from_me(q, &group, catalog).has(index) {
                node.announce(q, group, Bitmap::singleton(index), env, catalog);
            }
        });
    }

    /// Marks `bits` of `group` as owed to `peer` for the next write (`owe(p, g,
    /// bits)`).
    pub fn owe<E>(&mut self, peer: PeerId, group: GroupId, bits: Bitmap, env: &mut E)
    where
        E: RuntimeEnv<B>,
    {
        let single = self.single_chunk(&group);
        self.sends.owe(peer, group, bits, single, env);
    }

    /// Offers a forwarded chunk to eligible relation peers that were not
    /// chosen as push targets, bounded by `offer_peers`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn offer_forwarded<E, C, R>(
        &mut self,
        (g, i): (GroupId, u32),
        pushees: PeerSet,
        targets: &[PeerId],
        cand: impl Fn(&Self, PeerId) -> bool,
        env: &mut E,
        catalog: &C,
        rng: &mut R,
    ) where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
        R: RngSource,
    {
        let mut offered =
            std::mem::replace(&mut self.shuffle_scratch, PreallocVec::with_capacity(0));
        offered.clear();
        for q in self.peers_of(pushees) {
            if cand(self, q) && !targets.contains(&q) {
                let _ = offered.push(q);
            }
        }
        let cap = catalog.params(g.type_id).availability.offer_peers;
        if offered.len() > cap {
            rng.shuffle(offered.as_mut_slice());
        }
        for &q in offered.iter().take(cap) {
            self.announce(q, g, Bitmap::singleton(i), env, catalog);
        }
        self.shuffle_scratch = offered;
    }

    /// Offers each chunk of a group we publish to its colour's source pool,
    /// except to the peers it was pushed to: one offer a peer
    /// (`offer_at_publish`).
    pub(crate) fn offer_from_source<E, C, R>(
        &mut self,
        group: GroupId,
        n: u32,
        env: &mut E,
        catalog: &C,
        rng: &mut R,
    ) where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
        R: RngSource,
    {
        let t = group.type_id;
        if catalog.params(t).availability.paced_announcements() {
            return;
        }
        let fam = catalog.family(&group);
        let m = catalog.params(t).relations.m.max(1) as u32;
        let pools = |node: &Self, p: PeerId| {
            let mut bits = Bitmap::new();
            for c in 0..m.min(n) {
                if node.in_set(node.source_pool(t, fam, c as u16), p) {
                    for i in (c..n).step_by(m as usize) {
                        bits.set(i);
                    }
                }
            }
            bits
        };
        // Every pool is within the links.
        let mut offered =
            std::mem::replace(&mut self.shuffle_scratch, PreallocVec::with_capacity(0));
        offered.clear();
        for p in self.peers_of(self.links(t)) {
            if !pools(self, p).is_empty() {
                let _ = offered.push(p);
            }
        }
        let cap = catalog.params(t).availability.offer_peers;
        if offered.len() > cap {
            rng.shuffle(offered.as_mut_slice());
        }
        // `announce` leaves out a push that was made.
        for &p in offered.iter().take(cap) {
            let bits = pools(self, p);
            self.announce(p, group, bits, env, catalog);
        }
        self.shuffle_scratch = offered;
    }

    /// `SOURCE_OFFERS = PUBLISH`: a chunk of a group we publish is written for
    /// the first time. It joins our holding (`origin_written`).
    pub(crate) fn origin_written<E, C>(
        &mut self,
        group: GroupId,
        index: u32,
        env: &mut E,
        catalog: &C,
    ) where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        let Some(mut orig) = self.groups.bits(&group, GroupBits::Origin) else {
            return;
        };
        if orig.has(index) {
            return;
        }
        orig.set(index);
        self.groups.put_bits(group, GroupBits::Origin, orig);
        if catalog.params(group.type_id).availability.paced_announcements() {
            return;
        }
        self.for_each(self.suppression_scope(&group, catalog), |node, q| {
            node.send_holding(q, group, env, catalog);
        });
    }

    /// Keeps `chunk` for the heartbeat's gossip, if its type is gossiped at
    /// all: the history is bounded, and a type announced to every joined
    /// peer would crowd the others out of it.
    pub(crate) fn put_gossip<C>(&mut self, chunk: &ChunkMsg<B>, catalog: &C)
    where
        C: ObjectCatalog<B>,
    {
        let t = chunk.group.type_id;
        let availability = catalog.params(t).availability;
        if !availability.paced_announcements() &&
            availability.announce_extra == AnnounceWidth::Sample &&
            !self.dropped(&chunk.group)
        {
            self.availability.gossip_history.put(chunk);
        }
    }

    /// A chunk of a group we publish is known to have arrived somewhere: a
    /// peer's holding names it, or its first copy's room timed out. It joins
    /// our holding, and the pool's peers not planned for it are offered it;
    /// a refused push is owed, and not offered again (`seacast.md` §4.7
    /// `origin_acked`, `[c3, P4]`).
    pub fn origin_acked<E, C>(&mut self, group: GroupId, index: u32, env: &mut E, catalog: &C)
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        // At `PUBLISH` the offers left at publish and the holding grew at the write.
        if catalog.params(group.type_id).availability.source_offers == SourceOffers::Publish {
            return;
        }
        let Some(mut orig) = self.groups.bits(&group, GroupBits::Origin) else {
            return;
        };
        if orig.has(index) {
            return;
        }
        orig.set(index);
        self.groups.put_bits(group, GroupBits::Origin, orig);
        let t = group.type_id;
        if catalog.params(t).availability.paced_announcements() {
            return;
        }
        self.for_each(self.suppression_scope(&group, catalog), |node, q| {
            node.send_holding(q, group, env, catalog);
        });
        let fam = catalog.family(&group);
        let c = (index % catalog.params(t).relations.m.max(1) as u32) as u16;
        // `announce` leaves out a push that was made.
        self.for_each(self.source_pool(t, fam, c), |node, p| {
            if !node.push.was_refused(p, group, index) {
                node.announce(p, group, Bitmap::singleton(index), env, catalog);
            }
        });
    }

    /// Sends one peer's paced gossip per tick (`seacast-lite.md` §6.4
    /// `on_pace_tick`).
    pub fn on_pace_tick<E, C>(&mut self, env: &mut E, catalog: &C)
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        self.availability.pace_timer_active = false;
        let now = env.now();
        while let Some((q, group_bits, at, period)) = self.availability.pace_queue.pop_front() {
            let Some(q) = self.slots.resolve(q).filter(|_| now - at < period) else {
                continue;
            };
            self.send_gossip(q, &group_bits, env, catalog);
            break;
        }
        if let Some(&(.., period)) =
            self.availability.pace_queue.front().filter(|_| !self.availability.pace_timer_active)
        {
            self.availability.pace_timer_active = true;
            env.schedule_after(period / 16.0, TimerEvent::PaceTick);
        }
    }

    /// Announces gossip bitmaps to `peer` for `SAMPLE` object types
    /// (`send_gossip(q, ids)`).
    pub fn send_gossip<E, C>(
        &mut self,
        peer: PeerId,
        group_bits: &[(GroupId, Bitmap)],
        env: &mut E,
        catalog: &C,
    ) where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        for (g, bits) in group_bits {
            if self.expired(g) {
                continue;
            }
            let t = g.type_id;
            if catalog.params(t).availability.announce_extra == AnnounceWidth::Sample {
                self.announce(peer, *g, *bits, env, catalog);
            }
        }
    }

    /// A peer on a slow link is offered no more of a coded group than it
    /// lacks to decode, counting what it holds and what it has been pushed,
    /// sent and offered: it then asks this node for no more. The lowest
    /// indices are kept.
    pub(crate) fn trim_offers<C>(&mut self, peer: PeerId, entry: &mut QueueEntry<B>, catalog: &C)
    where
        C: ObjectCatalog<B>,
    {
        if !self.link_slow(peer) {
            return;
        }
        for h in entry.haves.as_mut_slice().iter_mut().filter(|h| h.offer) {
            let prm = catalog.params(h.group.type_id);
            if !prm.availability.link_adaptive || prm.availability.paced_announcements() {
                continue;
            }
            let Some(shape) = self.groups.get(&h.group).and_then(|rec| rec.hdr) else {
                continue;
            };
            if shape.k >= shape.n {
                continue;
            }
            let key = (peer, h.group);
            let known = self.pairs.has_bits(&key) |
                self.pairs.pushed_bits(&key) |
                self.pairs.sent_to(&key).unwrap_or_default() |
                self.pairs.offered_to(&key).unwrap_or_default();
            let cap = crate::types::share(shape.n, prm.availability.slow_offer_pct);
            let room = cap.saturating_sub(known.popcount()) as usize;
            let mut kept = Bitmap::new();
            for index in h.bits.and_not(&known).iter().take(room) {
                kept.set(index);
            }
            h.bits = kept;
        }
        entry.haves.retain(|h| !h.offer || !h.bits.is_empty());
    }

    /// Records offers written to `peer` so answers to asks on them are exempt
    /// from `SERVE_BUDGET` (`seacast.md` §4.5 `offers_in`).
    pub(crate) fn note_offers_written<C: ObjectCatalog<B>>(
        &mut self,
        peer: PeerId,
        entry: &QueueEntry<B>,
        catalog: &C,
    ) {
        for h in entry.haves.iter() {
            if h.offer && !catalog.params(h.group.type_id).availability.paced_announcements() {
                self.pairs.add_offered_to((peer, h.group), &h.bits);
            }
        }
    }

    pub(crate) fn gossip_to_unrelated<E, C, R>(
        &mut self,
        group_bits: &InlineVec<(GroupId, Bitmap), MAX_GOSSIP_GROUPS>,
        now: Timestamp,
        env: &mut E,
        catalog: &C,
        rng: &mut R,
    ) where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
        R: RngSource,
    {
        if group_bits.is_empty() {
            return;
        }

        let mut eligible = std::mem::replace(&mut self.peer_scratch, PreallocVec::with_capacity(0));
        eligible.clear();
        // `joined_peers()` that hold no relation with this node (`seacast.md` §3):
        // a link of a type the node runs, not a JOIN received alone.
        let types = catalog.joined_types();
        for &q in self.peers.iter() {
            let joined = types.iter().any(|&t| self.in_set(self.links(t), q));
            if joined && !self.is_related(q) {
                let _ = eligible.push(q);
            }
        }
        // One sample for the beat, as wide as the widest of its types asks: a
        // type's groups go to as many of the first of it as the type asks. Paced in
        // the shortest of their heartbeats.
        let len = eligible.len();
        let width = |g: &GroupId| gossip_width(&catalog.params(g.type_id).availability, len);
        let (mut n, mut narrow, mut period) = (0, usize::MAX, f64::INFINITY);
        for (g, _) in group_bits.iter() {
            n = n.max(width(g));
            narrow = narrow.min(width(g));
            period = period.min(catalog.params(g.type_id).heartbeat);
        }
        rng.sample_in_place(eligible.as_mut_slice(), n);

        for (rank, &q) in eligible[..n].iter().enumerate() {
            let mut bits = *group_bits;
            if rank >= narrow {
                bits.retain(|(g, _)| rank < width(g));
            }
            if self.config.paced_gossip {
                let was_empty = self.availability.pace_queue.is_empty();
                let _ = self.availability.pace_queue.push_back((
                    self.slots.stamp(q),
                    bits,
                    now,
                    period,
                ));
                if was_empty && !self.availability.pace_timer_active {
                    self.availability.pace_timer_active = true;
                    env.schedule_after(period / 16.0, TimerEvent::PaceTick);
                }
            } else {
                self.send_gossip(q, &bits, env, catalog);
            }
        }
        self.peer_scratch = eligible;
    }
}

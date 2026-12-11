use crate::{
    bitmap::{Bitmap, MAX_BITMAP_BITS, MAX_CHUNKS},
    collections::{
        InlineVec, MAX_ENTRY_CONTROL, MAX_INLINE_OFFERS, PeerSets, PeerSlab, PreallocMap,
        PreallocSet, PreallocVec,
    },
    message::{Have, Queued, Want},
    node::SeacastNode,
    state::{AskPeers, GroupBits, Pairs, Peer, PeerSet},
    traits::{ChunkBuffer, ObjectCatalog, PenaltyReason, RngSource, RuntimeEnv, TimerEvent},
    types::{
        Ask, ChunkId, Duty, GroupId, InterestKind, NO_PEER, NodeConfig, NodeId, PeerId, Timestamp,
        TypeId, TypeParams,
    },
};

/// Per-node state owned by the pull mechanism: offer ledger, promises,
/// parking, standing requests and serve accounting.
pub struct PullState {
    /// The parks of a node whose connection closed, until their end: a
    /// `PeerId` is a connection's, and a park outlives it (`seacast-lite.md`
    /// §8.1).
    pub kept_parks: PreallocMap<(NodeId, GroupId), Timestamp>,
    pub serve_count: PreallocMap<(PeerId, ChunkId), usize>,
    pub standing: PeerSets<(GroupId, u32)>,
    /// The ids answered in the frame `on_want` handles, with each answer's
    /// position: an id is answered once a frame (§4.5).
    pub(crate) frame_ids: PreallocMap<ChunkId, usize>,
    /// Peers whose standing request for a chunk was routed (`seacast.md` §4.5
    /// `routed_standing`).
    pub routed_standing: PeerSets<(GroupId, u32)>,
    // Pull discipline, offer ledger, promises, and parking (`seacast-lite.md` §6.1, §8.1)
    pub offers: PreallocMap<Ask, InlineVec<PeerId, MAX_INLINE_OFFERS>>,
    pub tried: AskPeers<Timestamp>,
    /// When each ask was last made and, for a type with an `ask_limit`, of
    /// which peer; `NO_PEER` otherwise.
    pub asked_at: PreallocMap<Ask, (Timestamp, PeerId)>,
    pub promises: AskPeers<u64>,
    pub asked_parked: PeerSets<(GroupId, u32)>,
    pub last_resort_armed: PreallocSet<(GroupId, u32)>,
    pub retry_armed: PreallocSet<Ask>,
    pub held_back: PreallocMap<(GroupId, u32), Ask>,
    /// Groups with offers taken in over the IHAVE limits: their asks are the
    /// next heartbeat's.
    pub(crate) held_groups: PreallocSet<GroupId>,
    /// The heartbeat's other set of held groups: it takes up those held when
    /// its pass begins while a retry holds a group again in this one.
    pub(crate) held_spare: PreallocSet<GroupId>,
    /// Unknown groups a peer has named in WANTs, counted apart from `named`,
    /// with the time each place ends (`seacast.md` §4.5 `admitted_group`).
    pub(crate) wanted_groups: PreallocMap<(PeerId, GroupId), u64>,
    /// Routed requests of a node passed on per type since `reset_period`
    /// (`seacast.md` §4.5 `forwarded`, X6). By node, so that connecting again
    /// does not reset the count.
    pub forwarded: PreallocMap<(NodeId, TypeId), usize>,
}

impl PullState {
    pub(crate) fn new(config: &NodeConfig) -> Self {
        let cap = &config.capacities;
        Self {
            kept_parks: PreallocMap::with_capacity(cap.max_kept_parks),
            serve_count: PreallocMap::with_capacity(cap.max_seen_ids),
            standing: PeerSets::with_capacity(cap.max_asks, cap.max_peers),
            frame_ids: PreallocMap::with_capacity(MAX_BITMAP_BITS),
            routed_standing: PeerSets::with_capacity(cap.max_asks, cap.max_peers),
            offers: PreallocMap::with_capacity(cap.max_asks),
            tried: AskPeers::with_capacity(
                cap.max_ask_peers,
                config.max_asks_per_peer,
                cap.max_peers,
            ),
            asked_at: PreallocMap::with_capacity(cap.max_asks),
            promises: AskPeers::with_capacity(
                cap.max_ask_peers,
                config.max_asks_per_peer,
                cap.max_peers,
            ),
            asked_parked: PeerSets::with_capacity(cap.max_asks, cap.max_peers),
            last_resort_armed: PreallocSet::with_capacity(cap.max_asks),
            retry_armed: PreallocSet::with_capacity(cap.max_asks),
            held_back: PreallocMap::with_capacity(cap.max_asks),
            held_groups: PreallocSet::with_capacity(2 * cap.max_groups),
            held_spare: PreallocSet::with_capacity(2 * cap.max_groups),
            wanted_groups: PreallocMap::with_capacity(cap.max_peers * config.max_pending_groups),
            forwarded: PreallocMap::with_capacity(cap.max_peers * cap.max_types),
        }
    }

    pub(crate) fn restore_parks(
        &mut self,
        peer: PeerId,
        id: NodeId,
        now: Timestamp,
        pairs: &mut Pairs,
    ) {
        self.kept_parks.retain(|&(of, group), &mut until| {
            if of == id && now < until {
                pairs.set_park((peer, group), until);
            }
            of != id && now < until
        });
    }

    pub(crate) fn save_parks(&mut self, peer: PeerId, id: NodeId, now: Timestamp, pairs: &Pairs) {
        self.kept_parks.retain(|_, &mut until| now < until);
        for (&(q, group), until) in pairs.parks() {
            if q == peer && now < until {
                self.kept_parks.insert((id, group), until);
            }
        }
    }

    pub(crate) fn reset_period(&mut self) {
        self.forwarded.clear();
    }

    pub(crate) fn disconnect_peer(&mut self, peer: PeerId) {
        self.serve_count.retain(|&(q, _), _| q != peer);

        self.standing.remove_peer(peer);
        self.routed_standing.remove_peer(peer);

        // Remove peer from ordered offer lists
        self.offers.retain(|_, list| {
            list.remove_item(&peer);
            !list.is_empty()
        });

        // Close promises and tried records for this peer
        self.tried.remove_peer(peer);
        // Its asks count against no pair of the next connection with its id.
        self.asked_at.retain(|_, asked| {
            if asked.1 == peer {
                asked.1 = NO_PEER;
            }
            true
        });
        self.promises.remove_peer(peer);
        self.asked_parked.remove_peer(peer);
        self.wanted_groups.retain(|&(q, _), _| q != peer);
    }

    pub(crate) fn remove_groups(
        &mut self,
        slots: &mut PeerSlab<Peer>,
        gone: impl Fn(&GroupId) -> bool,
    ) {
        self.serve_count.retain(|(_, id), _| !gone(&GroupId::of_chunk_id(id)));
        self.kept_parks.retain(|(_, of), _| !gone(of));
        self.standing.retain_keys(|(of, _)| !gone(of));
        self.routed_standing.retain_keys(|(of, _)| !gone(of));

        // The pull state: offers with their announcers' counts, then what hangs off an
        // ask.
        self.offers.retain(|ask, announcers| {
            if !gone(&ask.group) {
                return true;
            }
            for &p in announcers.iter() {
                if let Some(slot) = slots.get_mut(p) {
                    slot.listed_count = slot.listed_count.saturating_sub(1);
                }
            }
            false
        });
        self.tried.retain(|ask, _, _| !gone(&ask.group));
        self.asked_at.retain(|ask, _| !gone(&ask.group));
        self.promises.retain(|ask, _, _| !gone(&ask.group));
        self.asked_parked.retain_keys(|(of, _)| !gone(of));
        self.last_resort_armed.retain(|(of, _)| !gone(of));
        self.retry_armed.retain(|ask| !gone(&ask.group));
        self.held_back.retain(|(of, _), _| !gone(of));
        self.wanted_groups.retain(|&(peer, ref of), _| {
            if gone(of) {
                if let Some(slot) = slots.get_mut(peer) {
                    slot.wanted_count = slot.wanted_count.saturating_sub(1);
                }
            }
            !gone(of)
        });
    }
}

impl<B: ChunkBuffer> SeacastNode<B> {
    /// Whether `peer` may have WANT state kept for `group`: always for an open
    /// group, else as one of the `MAX_PENDING_GROUPS` unknown groups it has
    /// named in WANTs, counted apart from `named`. A place lasts `GROUP_TTL`
    /// from the group's first naming (`seacast.md` §4.5 `admitted_group`).
    pub fn admit_want_group(
        &mut self,
        peer: PeerId,
        group: &GroupId,
        now: Timestamp,
        prm: &TypeParams,
    ) -> bool {
        if self.groups.get(group).is_some_and(|r| r.hdr.is_some()) ||
            self.pull.wanted_groups.contains_key(&(peer, *group))
        {
            return true;
        }
        let Some(slot) = self.slots.get_mut(peer) else {
            return false;
        };
        if slot.wanted_count >= self.config.max_pending_groups || self.pull.wanted_groups.is_full()
        {
            return false;
        }
        self.pull.wanted_groups.insert((peer, *group), (now + prm.retention.group_ttl).to_bits());
        slot.wanted_count += 1;
        true
    }

    /// Frees every peer's WANT place for `group`, which has opened.
    pub(crate) fn release_wanted_group(&mut self, group: &GroupId) {
        let slots = &mut self.slots;
        self.pull.wanted_groups.retain(|&(peer, ref of), _| {
            if of == group {
                if let Some(slot) = slots.get_mut(peer) {
                    slot.wanted_count = slot.wanted_count.saturating_sub(1);
                }
                return false;
            }
            true
        });
    }

    /// Frees the WANT places whose lifetime has passed, with the asker's
    /// standing requests, route marks and interest bits for the group
    /// (`seacast.md` §4.5 `release_wanted_groups`).
    pub(crate) fn release_wanted_groups(&mut self, now: Timestamp) {
        let (slots, pairs) = (&mut self.slots, &mut self.pairs);
        let (standing, routed) = (&mut self.pull.standing, &mut self.pull.routed_standing);
        self.pull.wanted_groups.retain(|&(peer, group), &mut until| {
            if f64::from_bits(until) > now {
                return true;
            }
            if let Some(slot) = slots.get_mut(peer) {
                slot.wanted_count = slot.wanted_count.saturating_sub(1);
            }
            pairs.clear_want_p(&(peer, group));
            standing.remove_peer_if(peer, |&(of, _)| of == group);
            routed.remove_peer_if(peer, |&(of, _)| of == group);
            false
        });
    }

    #[inline]
    pub fn over_ihave_limits(&self, peer: PeerId, t: TypeId, prm: &TypeParams) -> bool {
        self.slots.get(peer).is_some_and(|s| {
            let beat = s.beat(t);
            beat.ihave_frames > prm.pull.max_ihave_messages ||
                beat.ihave_asked >= prm.pull.max_ihave_length
        })
    }

    pub(crate) fn expire_pull_state<C: ObjectCatalog<B>>(&mut self, now: Timestamp, catalog: &C) {
        self.release_wanted_groups(now);

        // `tried`, and `asked_parked` with it, live as long as an offer does; an ask's
        // time, its window; a park, `PARK_TTL` (`seacast-lite.md` §8.1).
        let cutoff = |t: TypeId| now - catalog.params(t).pull.offer_ttl;
        let asked_parked = &mut self.pull.asked_parked;
        self.pull.tried.retain(|ask, peer, at| {
            if at >= cutoff(ask.group.type_id) {
                return true;
            }
            asked_parked.remove(&(ask.group, ask.index), peer);
            false
        });
        let (groups, pairs, config) = (&mut self.groups, &mut self.pairs, &self.config);
        self.pull.asked_at.retain(|ask, &mut (at, peer)| {
            let prm = catalog.params(ask.group.type_id);
            let per_bytes = groups.ask_per_bytes(&ask.group, &prm.pull);
            let open = now - at < config.ask_window(prm, per_bytes);
            if !open {
                if let Some(rec) = groups.get_mut(&ask.group) {
                    rec.asks_open = rec.asks_open.saturating_sub(1);
                }
                if peer != NO_PEER {
                    pairs.sub_ask(&(peer, ask.group));
                }
            }
            open
        });

        // Expire OFFER_TTL (30s after announcer's last offer of the group,
        // `seacast-lite.md` §8.1)
        while let Some((p, g)) = self.pairs.expired_offer(cutoff) {
            let bits = self.pairs.take_offered(&(p, g)).unwrap_or(Bitmap::EMPTY);
            self.drop_offers(g, &bits, p);
        }
    }

    pub(crate) fn retry_held_offers<E, C>(&mut self, env: &mut E, catalog: &C, waiting: &[TypeId])
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        let due = |t| !waiting.contains(&t);
        // Every ask held back is retried, a batch at a time. A retry that is held back
        // again waits for the next heartbeat: at most as many are taken as were
        // held.
        let mut left = self.pull.held_back.iter().filter(|(_, a)| due(a.group.type_id)).count();
        while left > 0 {
            let mut batch: InlineVec<Ask, MAX_CHUNKS> = InlineVec::new();
            let of_beat = self.pull.held_back.iter().filter(|(_, a)| due(a.group.type_id));
            for (_, &a) in of_beat.take(left.min(MAX_CHUNKS)) {
                let _ = batch.push(a);
            }
            left -= batch.len();
            for a in &batch {
                self.pull.held_back.remove(&(a.group, a.index));
            }
            for a in batch {
                self.retry_offer(a, env, catalog);
            }
        }

        // Offers taken in over the limits: what they name is asked for now, a group at
        // a time. A group held again by a retry waits for the next heartbeat, and
        // takes no other group's turn.
        let spare =
            core::mem::replace(&mut self.pull.held_spare, crate::PreallocSet::with_capacity(0));
        let mut held = core::mem::replace(&mut self.pull.held_groups, spare);
        for &g in held.iter() {
            if !due(g.type_id) {
                self.pull.held_groups.insert(g);
                continue;
            }
            for a in self.ledger(&g, catalog) {
                self.retry_offer(a, env, catalog);
            }
        }
        held.clear();
        self.pull.held_spare = held;
    }

    /// Handles an arriving offer (`Have` with `offer = true`, `seacast.md`
    /// §4.3 `on_offer` + `seacast-lite.md` §4.4).
    pub fn on_offer<E, C, R>(
        &mut self,
        peer: PeerId,
        h: &Have,
        env: &mut E,
        catalog: &C,
        rng: &mut R,
    ) -> InlineVec<Ask, MAX_BITMAP_BITS>
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
        R: RngSource,
    {
        let g = h.group;
        if self.expired(&g) {
            return InlineVec::new();
        }
        // An offer is a HAVE bitmap: one naming an index the group does not have is
        // ignored and counts against its sender (`seacast-lite.md` §8.2).
        if !self.valid_have(h, catalog) {
            env.penalise(peer, PenaltyReason::InvalidHaveBitmap);
            return InlineVec::new();
        }
        if !self.admit_group(peer, &g, catalog.params(g.type_id)) {
            return InlineVec::new();
        }
        if !h.bits.is_empty() {
            self.record_holding(peer, Have::holding(g, h.bits, false, false), env, catalog, rng);
        }

        let t = g.type_id;
        let now = env.now();
        let interest = match self.groups.bits(&g, GroupBits::Interest) {
            Some(interest) => interest,
            None => catalog.own_interest(&g),
        };
        // No pull state is kept for an offer that names nothing this node wants:
        // its bits are already recorded in `peer_has` above.
        if (h.bits & interest)
            .and_not(&self.groups.bits(&g, GroupBits::Mine).unwrap_or(Bitmap::EMPTY))
            .is_empty()
        {
            return InlineVec::new();
        }
        let known_at = *self.groups.rec(g).known_at.get_or_insert(now);

        // Over the IHAVE limits the offer is recorded and nothing is done per index:
        // what it lets the node ask for is the next heartbeat's (`seacast-lite.md`
        // §4.4).
        if self.over_ihave_limits(peer, t, catalog.params(t)) {
            let mine = self.groups.bits(&g, GroupBits::Mine);
            let wanted = (h.bits & interest).and_not(&mine.unwrap_or(Bitmap::EMPTY));
            let held = self.pairs.offered(&(peer, g)).unwrap_or_default();
            self.pairs.set_offered((peer, g), held | wanted);
            self.pairs.set_offer_at((peer, g), now);
            self.pull.held_groups.insert(g);
            return InlineVec::new();
        }

        let start_delay = catalog.params(t).pull.start_delay;
        if now - known_at < start_delay {
            return self.deferred_offers(peer, h, &interest, known_at, env, catalog);
        }

        let mine = self.groups.bits(&g, GroupBits::Mine).unwrap_or(Bitmap::EMPTY);
        let wanted = (h.bits & interest).and_not(&mine);
        let can_request = catalog.can_request(&g);

        let mut candidates: InlineVec<Ask, MAX_BITMAP_BITS> = InlineVec::new();
        for i in wanted.iter() {
            let a = Ask::new(g, i);
            self.add_offer(a, peer, now);
            if self.gated(a) || !can_request {
                continue;
            }
            if self.tied_to_root(peer, a) {
                continue;
            }
            if self.parked(peer, &g, now) {
                self.last_resort(a, env, catalog);
                continue;
            }
            if self.outstanding(peer, a) {
                continue;
            }
            let _ = candidates.push(a);
        }

        rng.shuffle(candidates.as_mut_slice());
        self.rarest_first(candidates.as_mut_slice(), catalog.params(t));
        let mut asks = InlineVec::new();
        for a in candidates {
            if self.over_ihave_limits(peer, t, catalog.params(t)) {
                self.pull.held_back.insert((a.group, a.index), a);
            } else if self.may_ask(a, peer, env, catalog) {
                let _ = asks.push(a);
                if let Some(beat) = self.slots.get_mut(peer).and_then(|slot| slot.beat_mut(t)) {
                    beat.ihave_asked += 1;
                }
            }
        }
        asks
    }

    /// Records offers arriving before `START_DELAY` and schedules their first
    /// retry after the delay (`seacast.md` §4.3 `deferred_offers`,
    /// `[D8]`). Under `rarest_asks`, one start timer per group wakes the whole
    /// ledger in rarest-first order instead of firing index by index.
    fn deferred_offers<E, C>(
        &mut self,
        peer: PeerId,
        h: &Have,
        interest: &Bitmap,
        known_at: Timestamp,
        env: &mut E,
        catalog: &C,
    ) -> InlineVec<Ask, MAX_BITMAP_BITS>
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        let g = h.group;
        let now = env.now();
        let mine = self.groups.bits(&g, GroupBits::Mine).unwrap_or(Bitmap::EMPTY);
        let wanted = (h.bits & interest).and_not(&mine);
        let pull = &catalog.params(g.type_id).pull;
        let start_at = known_at + pull.start_delay;
        for i in wanted.iter() {
            let a = Ask::new(g, i);
            self.add_offer(a, peer, now);
            if !pull.rarest_asks {
                self.arm_offer_start(a, start_at, now, env);
            }
        }
        if pull.rarest_asks && !wanted.is_empty() {
            self.arm_offer_start(Ask::new(g, 0), start_at, now, env);
        }
        InlineVec::new()
    }

    /// Dispatches `TimerEvent::RetryOffer`. A start-delay timer under
    /// `rarest_asks` evaluates the group's offer ledger in rarest-first order.
    pub(crate) fn on_retry_offer_timer<E, C, R>(
        &mut self,
        ask: Ask,
        env: &mut E,
        catalog: &C,
        rng: &mut R,
    ) where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
        R: RngSource,
    {
        let start = self.pull.retry_armed.remove(&ask);
        let prm = catalog.params(ask.group.type_id);
        if start && prm.pull.rarest_asks {
            let mut asks = self.ledger(&ask.group, catalog);
            // Break rarity ties at random before sorting rarest-first.
            rng.shuffle(asks.as_mut_slice());
            self.rarest_first(asks.as_mut_slice(), prm);
            for a in asks {
                self.retry_offer(a, env, catalog);
            }
            return;
        }
        self.retry_offer(ask, env, catalog);
    }

    /// Arms a `start_delay` timer once per key. Under `rarest_asks`, callers
    /// pass `Ask::new(group, 0)` as the group's sole start marker; no ordinary
    /// ask timer can collide with it while `now - known_at < start_delay`. If
    /// `retry_armed` is full, the group falls back to `held_groups` for the
    /// next heartbeat rather than stranding.
    fn arm_offer_start<E: RuntimeEnv<B>>(
        &mut self,
        ask: Ask,
        start_at: Timestamp,
        now: Timestamp,
        env: &mut E,
    ) {
        if self.pull.retry_armed.contains(&ask) {
            return;
        }
        if self.pull.retry_armed.insert(ask) {
            env.schedule_after((start_at - now).max(0.0) + 1e-6, TimerEvent::RetryOffer(ask));
        } else {
            self.pull.held_groups.insert(ask.group);
        }
    }

    /// Handles incoming `Want` asks from `peer` (`seacast.md` §4.5 `on_want`),
    /// returning deduplicated `(group, index)` answers with zero heap
    /// allocation.
    pub fn on_want<E, C, R>(
        &mut self,
        peer: PeerId,
        wants: &[Want],
        env: &mut E,
        catalog: &C,
        rng: &mut R,
    ) -> InlineVec<(GroupId, u32), MAX_BITMAP_BITS>
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
        R: RngSource,
    {
        let mut answers: InlineVec<(GroupId, u32), MAX_BITMAP_BITS> = InlineVec::new();
        // The indices answered in this frame, by group; past the table's room,
        // read from the answers.
        let mut taken: InlineVec<(GroupId, Bitmap), MAX_ENTRY_CONTROL> = InlineVec::new();
        let any_probe = wants.iter().any(|w| w.probe);

        for w in wants {
            let g = w.group;
            let at = match taken.iter().position(|(of, _)| *of == g) {
                Some(at) => Some(at),
                None => taken.push((g, Bitmap::new())).then(|| taken.len() - 1),
            };
            if self.expired(&g) {
                continue;
            }
            let t = g.type_id;
            let declared =
                self.join_recv(peer, t).is_some_and(|j| j.interest == InterestKind::Declared);
            let serve_limit = catalog.params(t).pull.serve_limit;
            let count = self.groups.get(&g).and_then(|r| r.hdr.as_ref()).map(|h| h.n);
            let max_idx = count.unwrap_or(catalog.params(t).max_indices);
            let budget = catalog.params(t).pull.max_served_per_heartbeat;
            // Routed only through a node whose duty towards `peer` is FORWARD (§4.5).
            let hops = if self.join_sent(peer, t).is_some_and(|j| j.duty == Duty::Forward) {
                w.hops
            } else {
                0
            };
            let our_interest = self.our_interest_for(peer, &g, catalog);

            for idx in w.bits.iter() {
                let answered = match at {
                    Some(at) => taken[at].1.has(idx),
                    None => answers.contains(&(g, idx)),
                };
                if answered {
                    continue;
                }
                if idx >= max_idx {
                    continue;
                }
                let peer_claimed =
                    self.pairs.peer_has(&(peer, g)).map(|e| e.has(idx)).unwrap_or(false);
                // Outside what we serve: ignored without penalty and leaves no state,
                // except where `peer` itself claimed the chunk (penalised below).
                if self.outside(peer, &g, idx, hops > 0, catalog) && !peer_claimed {
                    continue;
                }
                if !self.admit_want_group(peer, &g, env.now(), catalog.params(g.type_id)) {
                    continue;
                }
                let in_our_interest = our_interest.has(idx);
                if declared && !(hops > 0 && !in_our_interest) {
                    let now = env.now();
                    self.groups.rec(g).known_at.get_or_insert(now);
                    let mut wanted = self.pairs.want_p(&(peer, g)).unwrap_or_default();
                    wanted.set(idx);
                    self.pairs.set_want_p((peer, g), wanted);
                }
                // The peer's probe of our claim: answered whatever it holds, once
                // for the group (`seacast.md` §4.6 `probe_of_claim`). A plain ask
                // of an index the same frame also probes takes that probe if valid.
                let claimed = self.groups.bits(&g, GroupBits::Mine);
                let waiting = self.probe_waiting_of.get(&(peer, g)).copied();
                let probed_in_frame = w.probe ||
                    any_probe &&
                        wants.iter().any(|o| o.probe && o.group == g && o.bits.has(idx));
                let flagged = probed_in_frame &&
                    claimed.is_some_and(|mine| mine.has(idx)) &&
                    !self.pairs.probe_served(&(peer, g)) &&
                    waiting.is_none_or(|j| j == idx);
                if peer_claimed && !flagged {
                    env.penalise(peer, PenaltyReason::AskedForClaimedChunk);
                    continue;
                }
                if self.pairs.served(&(peer, g)) >= serve_limit {
                    continue;
                }
                let Some(&mid) = self.known_id.get(&(g, idx)) else {
                    let passed =
                        hops > 0 && self.route_want(peer, t, g, idx, hops, env, catalog, rng);
                    // Claimed, not stored: we are decoding. The first probe per asker and
                    // group is kept and answered once, when the chunk is stored, in place
                    // of a standing WANT of that index from the asker (§4.6).
                    if flagged && waiting.is_none() {
                        if !self.probe_waiting_of.is_full() &&
                            self.probe_waiting.insert((g, idx), peer)
                        {
                            self.probe_waiting_of.insert((peer, g), idx);
                            self.pull.standing.remove(&(g, idx), peer);
                            self.pull.routed_standing.remove(&(g, idx), peer);
                        }
                    } else if (declared || w.standing) &&
                        waiting != Some(idx) &&
                        (hops == 0 || passed || in_our_interest)
                    {
                        self.pull.standing.insert((g, idx), peer);
                        if hops > 0 {
                            self.pull.routed_standing.insert((g, idx), peer);
                        }
                    }
                    continue;
                };
                if self.groups.get(&g).and_then(|r| r.state.as_ref()) ==
                    Some(&crate::types::GroupState::Invalid)
                {
                    continue;
                }
                // An id asked twice in one frame is answered and counted once; a
                // probe of the cell through its other type takes its exemption on
                // the answer already chosen (§4.5).
                if let Some(&ans_idx) = self.pull.frame_ids.get(&mid) {
                    if flagged {
                        self.pairs.set_probe_served((peer, g));
                        let (ag, aidx) = answers[ans_idx];
                        if let Some(of) =
                            self.resolve_chunk(&ag, aidx).map(|f| (peer, f.group, f.index))
                        {
                            self.probe_answers.insert(of);
                        }
                    }
                    continue;
                }
                if self.unwanted.contains(&(peer, mid)) && !flagged {
                    continue;
                }
                if self.pull.serve_count.get(&(peer, mid)).copied().unwrap_or(0) >=
                    catalog.params(t).pull.gossip_retransmission
                {
                    continue;
                }
                // An answer whose counts cannot be kept is not given: the limits
                // would not hold.
                if self.pull.serve_count.is_full() &&
                    !self.pull.serve_count.contains_key(&(peer, mid)) ||
                    !self.pairs.has_room(&(peer, g))
                {
                    continue;
                }
                let counted =
                    !flagged && !self.pairs.offered_to(&(peer, g)).is_some_and(|b| b.has(idx));
                if counted && self.slots.get(peer).is_none_or(|s| s.beat(t).served_now >= budget) {
                    continue;
                }
                if counted {
                    if let Some(beat) = self.slots.get_mut(peer).and_then(|slot| slot.beat_mut(t)) {
                        beat.served_now += 1;
                    }
                }
                *self.pull.serve_count.entry_or_default((peer, mid)) += 1;
                self.pairs.add_served((peer, g));
                if flagged {
                    // The cap is taken, and the answer passes the write's filter once,
                    // under the chunk's own group and index (`serve_probe`).
                    self.pairs.set_probe_served((peer, g));
                    if let Some(of) = self.resolve_chunk(&g, idx).map(|f| (peer, f.group, f.index))
                    {
                        self.probe_answers.insert(of);
                    }
                }
                if let Some(at) = at {
                    taken[at].1.set(idx);
                }
                self.pull.frame_ids.insert(mid, answers.len());
                let _ = answers.push((g, idx));
            }
        }
        self.pull.frame_ids.clear();
        answers
    }

    /// Our interest in `group` as we declared it to `peer` (`seacast.md` §4.5
    /// `our_interest_for`).
    pub(crate) fn our_interest_for<C>(&self, peer: PeerId, group: &GroupId, catalog: &C) -> Bitmap
    where
        C: ObjectCatalog<B>,
    {
        let Some(j) = self.join_sent(peer, group.type_id) else {
            return Bitmap::EMPTY;
        };
        match j.interest {
            InterestKind::All => Bitmap::EVERY_INDEX,
            InterestKind::Derived => catalog.own_interest(group),
            InterestKind::Declared => Bitmap::EMPTY,
        }
    }

    /// Whether `(group, index)` is outside what this node serves `peer` once
    /// the group's gate is open (`seacast.md` §4.5 `outside`).
    pub(crate) fn outside<C>(
        &self,
        peer: PeerId,
        group: &GroupId,
        index: u32,
        routed: bool,
        catalog: &C,
    ) -> bool
    where
        C: ObjectCatalog<B>,
    {
        if !catalog.authenticable(group) ||
            self.groups.has_bits(group, GroupBits::Origin) ||
            self.groups.bits(group, GroupBits::Mine).is_some_and(|m| m.has(index))
        {
            return false;
        }
        if routed && self.join_sent(peer, group.type_id).is_some_and(|j| j.duty == Duty::Forward) {
            return false;
        }
        !self.our_interest_for(peer, group, catalog).has(index)
    }

    /// Sweeps standing requests and `want_p` bits that arrived before `group`'s
    /// gate opened and fall outside what this node serves (`seacast.md` §4.5
    /// `drop_outside`).
    pub(crate) fn drop_outside<C>(&mut self, group: GroupId, catalog: &C)
    where
        C: ObjectCatalog<B>,
    {
        // One index at a time, so that no list of every (index, peer) is needed.
        let mut indices = Bitmap::new();
        for &(g, i) in self.pull.standing.keys() {
            if g == group {
                indices.set(i);
            }
        }
        let mut out = std::mem::replace(&mut self.peer_scratch, PreallocVec::with_capacity(0));
        for i in indices.iter() {
            out.clear();
            for q in self.pull.standing.iter(&(group, i)) {
                let routed = self.pull.routed_standing.contains(&(group, i), q);
                if self.outside(q, &group, i, routed, catalog) {
                    let _ = out.push(q);
                }
            }
            for &q in out.iter() {
                self.pull.standing.remove(&(group, i), q);
                self.pull.routed_standing.remove(&(group, i), q);
            }
        }
        self.peer_scratch = out;
        // Pairs exist only for connected peers.
        for k in 0..self.peers.len() {
            let q = self.peers[k];
            let Some(bits) = self.pairs.want_p(&(q, group)) else {
                continue;
            };
            let mut kept = bits;
            for i in bits.iter() {
                let routed = self.pull.routed_standing.contains(&(group, i), q);
                if self.outside(q, &group, i, routed, catalog) {
                    kept.clear(i);
                }
            }
            if kept.is_empty() {
                self.pairs.clear_want_p(&(q, group));
            } else if kept != bits {
                self.pairs.set_want_p((q, group), kept);
            }
        }
    }

    /// Strips standing requests, route marks and `want_p` bits at or past
    /// `group`'s index count `n` once it is known (`seacast.md` §4.5
    /// `drop_wants_beyond`).
    pub(crate) fn drop_wants_beyond(&mut self, group: GroupId, n: u32) {
        self.pull.standing.retain_keys(|&(g, i)| g != group || i < n);
        self.pull.routed_standing.retain_keys(|&(g, i)| g != group || i < n);
        self.pairs.retain_want_p(&group, &self.peers, |i| i < n);
    }

    /// Passes a routed sample request this node cannot answer one step on: to
    /// a link that serves the index, or, where none does and steps are left,
    /// to a forwarding link (`seacast.md` §4.5 `route_want`). Returns `true`
    /// if the next peer's queue admitted the request.
    #[allow(clippy::too_many_arguments)]
    fn route_want<E, C, R>(
        &mut self,
        peer: PeerId,
        t: TypeId,
        group: GroupId,
        index: u32,
        hops: u8,
        env: &mut E,
        catalog: &C,
        rng: &mut R,
    ) -> bool
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
        R: RngSource,
    {
        // By node and type: a connection's end does not reset the count.
        let Some(id) = self.slots.get(peer).map(|s| s.node_id) else {
            return false;
        };
        let key = (id, t);
        let passed = match self.pull.forwarded.get(&key) {
            Some(&n) => n,
            // No room for a count: the limit could not be held.
            None if self.pull.forwarded.is_full() => return false,
            None => 0,
        };
        if passed >= catalog.params(t).pull.forward_limit {
            return false;
        }
        let now = env.now();
        let mut left = 0;
        let mut pick = self.choose_one(self.links(t), rng, |q| {
            q != peer &&
                self.join_recv(q, t).is_some_and(|j| j.interest != InterestKind::Declared) &&
                self.interest_of_peer(q, &group, catalog).has(index) &&
                !self.parked(q, &group, now)
        });
        if pick.is_none() && hops > 1 {
            pick = self.choose_one(self.links(t), rng, |q| {
                q != peer && self.join_recv(q, t).is_some_and(|j| j.duty == Duty::Forward)
            });
            left = hops - 1;
        }
        let Some(q) = pick else {
            return false;
        };
        let want = Want { hops: left, ..Want::standing(group, Bitmap::singleton(index)) };
        if !self.enqueue(q, Queued::from_want(want), false, env) {
            return false;
        }
        *self.pull.forwarded.entry_or_default(key) += 1;
        true
    }

    /// Serves standing `Want` requests that preceded the arrival of `(group,
    /// index)` (`serve_standing`).
    pub fn serve_standing<E, C>(&mut self, group: GroupId, index: u32, env: &mut E, catalog: &C)
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        if !self.pull.standing.contains_key(&(group, index)) {
            return;
        }
        if self.resolve_chunk(&group, index).is_none() {
            self.pull.standing.remove_key(&(group, index));
            self.pull.routed_standing.remove_key(&(group, index));
            return;
        }
        let t = group.type_id;
        let serve_limit = catalog.params(t).pull.serve_limit;
        let budget = catalog.params(t).pull.max_served_per_heartbeat;
        let now = env.now();

        self.for_each(PeerSet::Standing(group, index), |node, q| {
            let peer_already_has =
                node.pairs.peer_has(&(q, group)).map(|e| e.has(index)).unwrap_or(false);
            let served_so_far = node.pairs.served(&(q, group));
            let counted = !node.pairs.offered_to(&(q, group)).is_some_and(|b| b.has(index));
            let over = counted && node.slots.get(q).is_none_or(|s| s.beat(t).served_now >= budget);
            if peer_already_has ||
                served_so_far >= serve_limit ||
                over ||
                !node.pairs.has_room(&(q, group))
            {
                return;
            }
            if counted {
                if let Some(beat) = node.slots.get_mut(q).and_then(|slot| slot.beat_mut(t)) {
                    beat.served_now += 1;
                }
            }
            node.pairs.add_served((q, group));
            let entry = Queued::Chunk { group, index, solicited: true };
            if !node.enqueue(q, entry, false, env) {
                let single = node.single_chunk(&group);
                node.sends.owe_answer(q, group, index, single);
            }
            node.note_push(q, group, index, now, catalog);
        });
        self.pull.standing.remove_key(&(group, index));
        self.pull.routed_standing.remove_key(&(group, index));
    }

    /// Answers the probes kept for `(group, index)`, now stored, received or
    /// rebuilt, as `on_want` answers a probe, with its one exemption
    /// (`seacast.md` §4.6 `serve_waiting_probe`).
    pub fn serve_waiting_probe<E, C>(
        &mut self,
        group: GroupId,
        index: u32,
        env: &mut E,
        catalog: &C,
    ) where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        if !self.probe_waiting.contains_key(&(group, index)) {
            return;
        }
        let Some(of) = self.resolve_chunk(&group, index).map(|f| (f.group, f.index)) else {
            return;
        };
        let t = group.type_id;
        let serve_limit = catalog.params(t).pull.serve_limit;
        let now = env.now();
        self.for_each(PeerSet::ProbeWaiting(group, index), |node, q| {
            node.probe_waiting_of.remove(&(q, group));
            if node.pairs.probe_served(&(q, group)) || node.pairs.served(&(q, group)) >= serve_limit
            {
                return;
            }
            node.pairs.add_served((q, group));
            node.pairs.set_probe_served((q, group));
            node.probe_answers.insert((q, of.0, of.1));
            let entry = Queued::Chunk { group, index, solicited: true };
            if !node.enqueue(q, entry, false, env) {
                let single = node.single_chunk(&group);
                node.sends.owe_answer(q, group, index, single);
            }
            node.note_push(q, group, index, now, catalog);
        });
        self.probe_waiting.remove_key(&(group, index));
    }

    /// Returns `true` if `peer` may legitimately be asked for `(group, index)`
    /// (`may_be_asked(p, g, i)`).
    pub fn may_be_asked<C>(&self, peer: PeerId, group: &GroupId, index: u32, catalog: &C) -> bool
    where
        C: ObjectCatalog<B>,
    {
        let offered_us = self.pairs.offered(&(peer, *group)).map(|b| b.has(index)).unwrap_or(false);
        let in_interest = self.interest_of_peer(peer, group, catalog).has(index);
        let claimed_all =
            self.pairs.peer_has(&(peer, *group)).map(|e| e.claim_all).unwrap_or(false);
        offered_us || in_interest || claimed_all
    }

    /// Checks if an ask for `a` may be sent now (`seacast-lite.md` §6.1
    /// `may_ask(a, p)` `[c5]`).
    pub fn may_ask<E, C>(&mut self, ask: Ask, peer: PeerId, env: &mut E, catalog: &C) -> bool
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        let now = env.now();
        let prm = catalog.params(ask.group.type_id);
        let per_bytes = self.groups.ask_per_bytes(&ask.group, &prm.pull);
        let (iwant_win, ask_limit) = (self.config.ask_window(prm, per_bytes), prm.pull.ask_limit);
        let last = self.pull.asked_at.get(&ask).copied();
        let known = match last {
            Some((at, _)) if now - at < iwant_win => return false,
            Some(_) => true,
            // An ask that cannot be recorded is not made: nothing would stop its repeat. The
            // next heartbeat takes its group up again.
            None if self.pull.asked_at.is_full() => {
                self.pull.held_groups.insert(ask.group);
                return false;
            }
            // Nor, of a peer on a slow link, one for an index past what the node
            // lacks to decode. Of any peer under `cap_asks`.
            None if (prm.pull.cap_asks || prm.pull.link_adaptive && self.link_slow(peer)) &&
                self.asks_reach_share(&ask.group, peer, catalog) =>
            {
                self.pull.held_groups.insert(ask.group);
                return false;
            }
            None => false,
        };
        // The same for an ask over the peer's bound or the table's, and for
        // one over the type's bound on the peer and group or uncounted.
        let pair = (peer, ask.group);
        let counted = ask_limit != usize::MAX;
        if !self.pull.tried.has_room(ask, peer) ||
            counted && !(self.ask_room(ask, peer, ask_limit) && self.pairs.has_room(&pair))
        {
            self.pull.held_groups.insert(ask.group);
            return false;
        }
        if counted {
            // The ask leaves the peer it was last made of.
            if let Some((_, of)) = last.filter(|asked| asked.1 != NO_PEER) {
                self.pairs.sub_ask(&(of, ask.group));
            }
            self.pairs.add_ask(pair);
        }
        self.pull.asked_at.insert(ask, (now, if counted { peer } else { NO_PEER }));
        if !known && let Some(rec) = self.groups.get_mut(&ask.group) {
            rec.asks_open = rec.asks_open.saturating_add(1);
        }
        self.pull.tried.insert(ask, peer, now);
        env.schedule_after(iwant_win + prm.pull.retry_slack, TimerEvent::RetryOffer(ask));
        true
    }

    /// Whether `peer` has a place for `ask` under `limit`, its type's
    /// `ask_limit`. The ask takes no second place of the peer it was last
    /// made of.
    fn ask_room(&self, ask: Ask, peer: PeerId, limit: usize) -> bool {
        if limit == usize::MAX {
            return true;
        }
        let own = self.pull.asked_at.get(&ask).is_some_and(|asked| asked.1 == peer);
        self.pairs.asks(&(peer, ask.group)).saturating_sub(own as usize) < limit
    }

    /// Under `rarest_asks`, puts first the asks the fewest peers announced,
    /// as far as their lists tell.
    fn rarest_first(&self, asks: &mut [Ask], prm: &TypeParams) {
        if prm.pull.rarest_asks {
            asks.sort_unstable_by_key(|ask| self.pull.offers.get(ask).map_or(0, |list| list.len()));
        }
    }

    /// Whether the chunks held of `group` and the indices asked for are as
    /// many as it takes to decode. A node that decodes at `K` computes the
    /// rest, so it asks for no more: a source that offers every chunk is not
    /// made to send them all to each peer. An index left out is asked for
    /// when one asked for does not come, at the heartbeat's retry. Not for a
    /// group that is not coded, nor for a node that does not decode at `K`,
    /// nor of a peer whose link is not slow: that one is asked for all. Under
    /// `cap_asks` every peer is asked so, and a node that does not decode at
    /// `K` too where any `K` chunks satisfy its interest.
    ///
    /// `K` is in a chunk's header and in no offer. Before the group's first
    /// chunk it is taken as half of what `peer` offers, a coded group having
    /// as much parity as data: of a group that is not coded half is asked for
    /// then, and the rest once a chunk has told.
    fn asks_reach_share<C>(&self, group: &GroupId, peer: PeerId, catalog: &C) -> bool
    where
        C: ObjectCatalog<B>,
    {
        let Some(rec) = self.groups.get(group) else {
            return false;
        };
        let prm = catalog.params(group.type_id);
        if !catalog.decode_at_k(group) {
            let any_k = self
                .groups
                .bits(group, GroupBits::Interest)
                .is_some_and(|interest| interest.is_unbounded());
            if !(prm.pull.cap_asks && any_k) {
                return false;
            }
        }
        let pct = prm.pull.slow_ask_pct;
        let cap = match rec.hdr {
            Some(shape) if shape.k < shape.n => crate::types::share(shape.n, pct),
            Some(_) => return false,
            None => {
                let offered = self.pairs.offered(&(peer, *group)).unwrap_or_default();
                crate::types::share(offered.popcount(), pct).max(1)
            }
        };
        let held = self.groups.bits(group, GroupBits::Mine).map_or(0, |mine| mine.popcount());
        held + rec.asks_open as u32 >= cap
    }

    /// Retries an ask after `IWANT_WINDOW` closes (`seacast-lite.md` §6.1
    /// `retry_offer(a)`).
    pub fn retry_offer<E, C>(&mut self, ask: Ask, env: &mut E, catalog: &C)
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        if self.held(ask) ||
            self.groups
                .get(&ask.group)
                .and_then(|r| r.stop_pull.as_ref())
                .copied()
                .unwrap_or(false) ||
            self.expired(&ask.group)
        {
            return;
        }
        if !catalog.can_request(&ask.group) {
            return;
        }
        let now = env.now();
        let prm = catalog.params(ask.group.type_id);
        let start_delay = prm.pull.start_delay;
        if start_delay > 0.0 &&
            let Some(known_at) = self.groups.get(&ask.group).and_then(|rec| rec.known_at) &&
            now - known_at < start_delay
        {
            let start_ask = if prm.pull.rarest_asks { Ask::new(ask.group, 0) } else { ask };
            self.arm_offer_start(start_ask, known_at + start_delay, now, env);
            return;
        }
        let per_bytes = self.groups.ask_per_bytes(&ask.group, &prm.pull);
        let (iwant_win, ask_limit) = (self.config.ask_window(prm, per_bytes), prm.pull.ask_limit);
        if let Some(&(at, _)) = self.pull.asked_at.get(&ask) {
            if now - at < iwant_win {
                return;
            }
        }
        let cand = |q: PeerId| !self.parked(q, &ask.group, now) && !self.tied_to_root(q, ask);
        if !self.announcers(ask).any(cand) {
            self.last_resort(ask, env, catalog);
            return;
        }
        // An announcer at its bound is passed over for one with room. With none, the
        // group waits for a place to free, as `may_ask` holds it.
        let free = |q: PeerId| cand(q) && !self.outstanding(q, ask);
        let room = |q: PeerId| {
            free(q) && self.pull.tried.has_room(ask, q) && self.ask_room(ask, q, ask_limit)
        };
        let Some(pick) = self.pick_announcer(ask, room) else {
            if self.announcers(ask).any(free) {
                self.pull.held_groups.insert(ask.group);
            } else {
                env.schedule_after(iwant_win + prm.pull.retry_slack, TimerEvent::RetryOffer(ask));
            }
            return;
        };
        if self.may_ask(ask, pick, env, catalog) {
            let want = Want::pull_ask(ask);
            self.enqueue(pick, Queued::from_want(want), false, env);
        }
    }

    /// Returns `true` if an ask for `ask` to `peer` is currently promised or
    /// queued (`outstanding(q, a)`).
    pub fn outstanding(&self, peer: PeerId, ask: Ask) -> bool {
        self.pull.promises.contains(ask, peer) || self.sends.ask_waiting(peer, ask)
    }

    /// Records `peer`'s offer of `ask` (`seacast-lite.md` §6.1 `add_offer(a,
    /// p)`).
    pub fn add_offer(&mut self, ask: Ask, peer: PeerId, now: Timestamp) {
        let key = (peer, ask.group);
        let mut offered = self.pairs.offered(&key).unwrap_or_default();
        offered.set(ask.index);
        self.pairs.set_offered(key, offered);
        self.pairs.set_offer_at(key, now);

        let max_offers = self.config.max_offers_per_ask;
        let max_listed = self.config.max_listed_per_peer;
        let Some(slot) = self.slots.get_mut(peer) else {
            return;
        };
        // With no room for the ask's list the peer is not listed: a count taken
        // for a list that is not kept would never be given back.
        if self.pull.offers.is_full() && !self.pull.offers.contains_key(&ask) {
            return;
        }
        let list = self.pull.offers.entry_or_default(ask);
        if !list.contains(&peer) && list.len() < max_offers && slot.listed_count < max_listed {
            if list.push(peer) {
                slot.listed_count += 1;
            }
        }
    }

    /// Drops `peer`'s offers and queued/promised asks of `(group, index)`
    /// (`drop_offer` in `seacast-lite.md` §6.1).
    pub fn drop_offer(&mut self, group: GroupId, index: u32, peer: PeerId) {
        self.drop_offers(group, &Bitmap::singleton(index), peer);
    }

    /// [`Self::drop_offer`] for every index of `bits`, with one pass over the
    /// peer's queue.
    pub fn drop_offers(&mut self, group: GroupId, bits: &Bitmap, peer: PeerId) {
        if let Some(offered) = self.pairs.offered(&(peer, group)) {
            self.pairs.set_offered((peer, group), offered.and_not(bits));
        }
        for index in bits.iter() {
            let ask = Ask::new(group, index);
            let mut remove_ask = false;
            if let Some(list) = self.pull.offers.get_mut(&ask) {
                if list.remove_item(&peer) {
                    if let Some(slot) = self.slots.get_mut(peer) {
                        slot.listed_count = slot.listed_count.saturating_sub(1);
                    }
                }
                remove_ask = list.is_empty();
            }
            if remove_ask {
                self.pull.offers.remove(&ask);
            }
            self.pull.promises.remove(ask, peer);
        }
        self.sends.cancel_asks(peer, group, bits);
    }

    /// The peers that offered `ask`: its offer list, then every other peer
    /// whose offers of the group name the index (`announcers(a)`). Their order
    /// is [`Self::announcer_rank`].
    pub fn announcers(&self, ask: Ask) -> impl Iterator<Item = PeerId> + '_ {
        let listed = self.pull.offers.get(&ask).map(|list| list.as_slice()).unwrap_or(&[]);
        let others = self.pairs.offering(&ask.group).filter(move |q| {
            !listed.contains(q) &&
                self.pairs.offered(&(*q, ask.group)).is_some_and(|b| b.has(ask.index))
        });
        listed.iter().copied().chain(others)
    }

    /// Where `q` stands among the announcers of `ask`, smaller first: the offer
    /// list in its order, then the others by HMAC-SHA-256 of the ask and peer
    /// under `NodeConfig::order_key`, larger first (`seacast-lite.md` §6.1).
    fn announcer_rank(&self, ask: Ask, q: PeerId) -> (u64, u64, u64) {
        let listed = self.pull.offers.get(&ask).and_then(|list| list.iter().position(|&p| p == q));
        match listed {
            Some(at) => (0, at as u64, 0),
            None => {
                let mut msg = [0u8; 47];
                msg[0] = ask.group.type_id.0;
                msg[1..33].copy_from_slice(&ask.group.key);
                msg[33..35].copy_from_slice(&ask.group.index.to_le_bytes());
                msg[35..39].copy_from_slice(&ask.index.to_le_bytes());
                msg[39..47].copy_from_slice(&q.to_le_bytes());
                let score = crate::hmac::hmac_sha256_u64(&self.config.order_key, &msg);
                (1, !score, !q)
            }
        }
    }

    /// The announcer of `ask` to ask among those `free` takes: one not tried
    /// yet, else the one tried longest ago; of several, the first in the
    /// announcers' order.
    fn pick_announcer(&self, ask: Ask, free: impl Fn(PeerId) -> bool) -> Option<PeerId> {
        let free = || self.announcers(ask).filter(|&q| free(q));
        let untried = free()
            .filter(|&q| !self.pull.tried.contains(ask, q))
            .min_by_key(|&q| self.announcer_rank(ask, q));
        untried.or_else(|| {
            free().min_by(|&a, &b| {
                let ta = self.pull.tried.get(ask, a).unwrap_or(f64::NEG_INFINITY);
                let tb = self.pull.tried.get(ask, b).unwrap_or(f64::NEG_INFINITY);
                ta.partial_cmp(&tb)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| self.announcer_rank(ask, a).cmp(&self.announcer_rank(ask, b)))
            })
        })
    }

    /// Returns all offered and not-yet-held asks of `group` (`seacast-lite.md`
    /// §6.1 `ledger(g)`).
    pub fn ledger<C>(&self, group: &GroupId, catalog: &C) -> InlineVec<Ask, MAX_BITMAP_BITS>
    where
        C: ObjectCatalog<B>,
    {
        let mut bits = Bitmap::new();
        for q in self.pairs.offering(group) {
            if let Some(b) = self.pairs.offered(&(q, *group)) {
                bits |= b;
            }
        }
        let mine = self.groups.bits(group, GroupBits::Mine).unwrap_or(Bitmap::EMPTY);
        let mut out = InlineVec::new();
        for i in bits.and_not(&mine).iter() {
            let _ = out.push(Ask::new(*group, i));
        }
        self.rarest_first(out.as_mut_slice(), catalog.params(group.type_id));
        out
    }

    /// Parks `peer` for `ask.group` when its promise expires unanswered
    /// (`promise_due(a, p, at)`).
    pub fn promise_due<E, C>(
        &mut self,
        ask: Ask,
        peer: PeerId,
        at_bits: u64,
        env: &mut E,
        catalog: &C,
    ) where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        if self.pull.promises.get(ask, peer) != Some(at_bits) {
            return;
        }
        self.pull.promises.remove(ask, peer);
        let now = env.now();
        let park_ttl = catalog.params(ask.group.type_id).pull.park_ttl;
        self.pairs.set_park((peer, ask.group), now + park_ttl);
    }

    /// Returns `true` if `peer` is currently parked for `group` (`parked(p,
    /// a)`).
    #[inline]
    pub fn parked(&self, peer: PeerId, group: &GroupId, now: Timestamp) -> bool {
        self.pairs.park(&(peer, *group)).map(|until| now < until).unwrap_or(false)
    }

    /// Arms a doubling backoff retry when every announcer of `ask` is parked
    /// (`last_resort(a)`).
    pub fn last_resort<E, C>(&mut self, ask: Ask, env: &mut E, catalog: &C)
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        let k = (ask.group, ask.index);
        let now = env.now();
        let untied = |q: &PeerId| !self.tied_to_root(*q, ask);
        if self.pull.last_resort_armed.contains(&k) ||
            self.announcers(ask).filter(untied).any(|q| !self.parked(q, &ask.group, now))
        {
            return;
        }
        let done_len = self.pull.asked_parked.count(&k);
        let all_done =
            self.announcers(ask).filter(untied).all(|q| self.pull.asked_parked.contains(&k, q));
        if all_done {
            return;
        }
        self.pull.last_resort_armed.insert(k);
        let factor = 1u64.checked_shl(done_len as u32).unwrap_or(u64::MAX);
        let t = ask.group.type_id;
        let pull = &catalog.params(t).pull;
        let delay = (pull.promise + self.groups.ask_per_bytes(&ask.group, pull)) * (factor as f64);
        env.schedule_after(delay, TimerEvent::AskParked(ask));
    }

    /// Asks a parked announcer once more when `last_resort`'s timer fires
    /// (`ask_parked(a)`).
    pub fn ask_parked<E, C>(&mut self, ask: Ask, env: &mut E, catalog: &C)
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        let k = (ask.group, ask.index);
        self.pull.last_resort_armed.remove(&k);
        if self.held(ask) ||
            self.groups
                .get(&ask.group)
                .and_then(|r| r.stop_pull.as_ref())
                .copied()
                .unwrap_or(false) ||
            self.expired(&ask.group) ||
            !catalog.can_request(&ask.group)
        {
            return;
        }
        let now = env.now();
        let prm = catalog.params(ask.group.type_id);
        let per_bytes = self.groups.ask_per_bytes(&ask.group, &prm.pull);
        let iwant_win = self.config.ask_window(prm, per_bytes);
        if let Some(&(at, _)) = self.pull.asked_at.get(&ask) {
            if now - at < iwant_win {
                return;
            }
        }
        // An announcer unparked meanwhile first, else one not asked while parked.
        let untied = |q: PeerId| !self.tied_to_root(q, ask);
        let unparked = |q: PeerId| untied(q) && !self.parked(q, &ask.group, now);
        let unasked = |q: PeerId| untied(q) && !self.pull.asked_parked.contains(&k, q);
        let any_unparked = self.announcers(ask).any(unparked);
        if !any_unparked && !self.announcers(ask).any(unasked) {
            return;
        }
        let cand = |q: PeerId| if any_unparked { unparked(q) } else { unasked(q) };
        let free = |q: PeerId| cand(q) && !self.outstanding(q, ask);
        let room = |q: PeerId| free(q) && self.pull.tried.has_room(ask, q);
        let Some(pick) = self.pick_announcer(ask, room) else {
            if self.announcers(ask).any(free) {
                self.pull.held_groups.insert(ask.group);
            } else {
                self.pull.last_resort_armed.insert(k);
                env.schedule_after(iwant_win + prm.pull.retry_slack, TimerEvent::AskParked(ask));
            }
            return;
        };
        let want = Want::pull_ask(ask);
        if self.may_ask(ask, pick, env, catalog) &&
            self.enqueue(pick, Queued::from_want(want), false, env)
        {
            if self.parked(pick, &ask.group, now) {
                self.pull.asked_parked.insert(k, pick);
            }
        }
    }

    /// A chunk of `group` has come, and its asks no longer count against their
    /// peers' bounds: under its type's `refill_asks` one group of the type
    /// whose asks were held back is taken up now, `group` before any other,
    /// as the heartbeat would take it.
    pub(crate) fn take_up_held<E, C>(&mut self, group: GroupId, env: &mut E, catalog: &C)
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        let t = group.type_id;
        if !catalog.params(t).pull.refill_asks {
            return;
        }
        // A group that pulls no more has nothing to take up.
        let stopped = |g: &GroupId| {
            self.groups.get(g).and_then(|r| r.stop_pull.as_ref()).copied() == Some(true)
        };
        if stopped(&group) {
            self.pull.held_groups.remove(&group);
        }
        let held = match self.pull.held_groups.contains(&group) {
            true => Some(group),
            false => self.pull.held_groups.iter().find(|g| g.type_id == t).copied(),
        };
        let Some(g) = held else {
            return;
        };
        self.pull.held_groups.remove(&g);
        for a in self.ledger(&g, catalog) {
            self.retry_offer(a, env, catalog);
        }
    }

    /// `sender`: the peer the chunk came from, where it came from one. Under
    /// an `ask_limit` an ask open of another peer stays that peer's until it
    /// answers (`ask_answered`) or its window ends: the peer has the ask to
    /// serve, and takes no second meanwhile (EIP-8529
    /// `MAX_REQUESTS_PER_PEER`).
    pub(crate) fn close_promises(
        &mut self,
        group: GroupId,
        index: u32,
        of_peer: Option<PeerId>,
        sender: Option<PeerId>,
    ) {
        let ask = Ask::new(group, index);
        if let Some(peer) = of_peer {
            self.pull.promises.remove(ask, peer);
            return;
        }
        self.pull.tried.remove_ask(ask);
        self.pull.promises.remove_ask(ask);
        if let Some(list) = self.pull.offers.remove(&ask) {
            for p in list {
                if let Some(slot) = self.slots.get_mut(p) {
                    slot.listed_count = slot.listed_count.saturating_sub(1);
                }
            }
        }
        let owed = |asked: &(Timestamp, PeerId)| {
            asked.1 != NO_PEER && sender.is_some_and(|sender| sender != asked.1)
        };
        if !self.pull.asked_at.get(&ask).is_some_and(owed) &&
            let Some((_, of)) = self.pull.asked_at.remove(&ask)
        {
            if let Some(rec) = self.groups.get_mut(&group) {
                rec.asks_open = rec.asks_open.saturating_sub(1);
            }
            if of != NO_PEER {
                self.pairs.sub_ask(&(of, group));
            }
        }
        self.pull.asked_parked.remove_key(&(group, index));
        self.pairs.clear_offered(&group, index);
    }

    /// `group`'s count is known now: the holdings, offers, asks, tries and
    /// promises of an index it has not go (`drop_beyond`, `seacast-lite.md`
    /// §4.2, §8.2). Every
    /// ask is of an offered index, so the offers name them all. A tie past the
    /// count went at its release, before the group could open.
    pub(crate) fn drop_beyond(&mut self, group: GroupId, n: u32) {
        // A holding saved before the count was known keeps no index past it:
        // it would count toward the group being whole elsewhere.
        let within = Bitmap::all_bits(n);
        for k in 0..self.peers.len() {
            let key = (self.peers[k], group);
            if let Some(mut e) = self.pairs.peer_has(&key) {
                if !e.bits.and_not(&within).is_empty() {
                    e.bits = e.bits & within;
                    self.pairs.set_peer_has(key, e);
                }
            }
        }
        let mut beyond = Bitmap::new();
        for q in self.pairs.offering(&group) {
            if let Some(bits) = self.pairs.offered(&(q, group)) {
                beyond |= &bits;
            }
        }
        let beyond = beyond.and_not(&Bitmap::all_bits(n));
        if beyond.is_empty() {
            return;
        }
        let mut offering = std::mem::replace(&mut self.peer_scratch, PreallocVec::with_capacity(0));
        offering.clear();
        for q in self.pairs.offering(&group) {
            let _ = offering.push(q);
        }
        for &q in offering.iter() {
            self.drop_offers(group, &beyond, q);
        }
        self.peer_scratch = offering;
        for i in beyond.iter() {
            self.close_promises(group, i, None, None);
        }
    }

    /// `peer` sent a chunk the node holds. An ask of it for that chunk, left
    /// open when the chunk came from another peer (`close_promises`), is
    /// answered: its place under `ask_limit` is free, and the asks held back
    /// are taken up.
    pub(crate) fn ask_answered<E, C>(&mut self, ask: Ask, peer: PeerId, env: &mut E, catalog: &C)
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        if self.pull.asked_at.get(&ask).is_none_or(|asked| asked.1 != peer) {
            return;
        }
        self.pull.asked_at.remove(&ask);
        if let Some(rec) = self.groups.get_mut(&ask.group) {
            rec.asks_open = rec.asks_open.saturating_sub(1);
        }
        self.pairs.sub_ask(&(peer, ask.group));
        self.take_up_held(ask.group, env, catalog);
    }

    pub(crate) fn close_promises_of_group(&mut self, group: &GroupId) {
        self.pull.promises.retain(|a, _, _| &a.group != group);
        // A group that pulls no more gives back the places its tries hold under
        // `max_asks_per_peer`, which would last until `OFFER_TTL`.
        self.pull.tried.retain(|a, _, _| &a.group != group);
        self.pull.asked_parked.retain_keys(|(of, _)| of != group);
    }
}

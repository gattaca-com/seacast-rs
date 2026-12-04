use crate::{
    bitmap::{Bitmap, MAX_CHUNKS},
    collections::{InlineVec, MAX_JOINED_TYPES, PreallocVec},
    node::{SeacastNode, period_ns},
    traits::{ChunkBuffer, DeferredStore, ObjectCatalog, RngSource, RuntimeEnv, TimerEvent},
    types::{AnnounceWidth, Ask, GroupId, NO_PEER, PeerId, Timestamp, TypeId, TypeParams},
};

/// The peers the heartbeat gossip of a type goes to, of `eligible`
/// (`D_LAZY`, `GOSSIP_FACTOR`).
fn gossip_width(prm: &TypeParams, eligible: usize) -> usize {
    let factor_n = ((prm.gossip_factor * (eligible as f64)).floor()) as usize;
    eligible.min(prm.d_lazy.max(factor_n))
}

impl<B: ChunkBuffer> SeacastNode<B> {
    /// Seconds from the last `TimerEvent::Heartbeat` to the next, which the
    /// host arms: the time to the earliest heartbeat of a joined type. With
    /// no type joined at the last beat, and before the first, as it was.
    pub fn heartbeat_delay(&self) -> f64 {
        self.beat_step as f64 / 1e9
    }

    /// Advances the heartbeat timer by one beat, `heartbeat_delay` after the
    /// last, and returns the joined types whose heartbeat it is not. Every
    /// type has its period (`TypeParams::heartbeat`), counted in beats and
    /// not read from the clock. A type joined since the last beat has its
    /// heartbeat now.
    fn next_beat<C>(&mut self, catalog: &C) -> InlineVec<TypeId, MAX_JOINED_TYPES>
    where
        C: ObjectCatalog<B>,
    {
        let joined = catalog.joined_types();
        let step = self.beat_step;
        self.beat_left.retain(|t, _| joined.contains(t));
        let mut waiting = InlineVec::new();
        let mut next = u64::MAX;
        for &t in joined.iter() {
            let left = match self.beat_left.get(&t) {
                Some(&left) if left > step => {
                    let _ = waiting.push(t);
                    left - step
                }
                _ => period_ns(catalog.params(t).heartbeat),
            };
            self.beat_left.insert(t, left);
            next = next.min(left);
        }
        if next != u64::MAX {
            self.beat_step = next;
        }
        waiting
    }

    /// Runs heartbeat maintenance (`seacast.md` §4.8 `on_heartbeat`,
    /// `seacast-lite.md` §6.4) with zero heap allocation, for the types
    /// whose heartbeat this beat is: their counts by peer start again, their
    /// asks held back are retried, what lives a number of heartbeats grows
    /// older, their relations are kept up and their chunks gossiped. What
    /// lives a time is ended at any beat past it, whatever its type.
    pub fn on_heartbeat<E, C, R, D>(
        &mut self,
        env: &mut E,
        catalog: &C,
        rng: &mut R,
        deferred_store: &mut D,
    ) where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
        R: RngSource,
        D: DeferredStore<B>,
    {
        let waiting = self.next_beat(catalog);
        let due = |t: TypeId| !waiting.contains(&t);
        for slot in self.slots.iter_mut() {
            slot.beats.retain(|t, _| !due(*t));
        }
        // Every ask held back is retried, a batch at a time. A retry that is held back
        // again waits for the next heartbeat: at most as many are taken as were
        // held.
        let mut left = self.held_back.iter().filter(|(_, a)| due(a.group.type_id)).count();
        while left > 0 {
            let mut batch: InlineVec<Ask, MAX_CHUNKS> = InlineVec::new();
            let of_beat = self.held_back.iter().filter(|(_, a)| due(a.group.type_id));
            for (_, &a) in of_beat.take(left.min(MAX_CHUNKS)) {
                let _ = batch.push(a);
            }
            left -= batch.len();
            for a in &batch {
                self.held_back.remove(&(a.group, a.index));
            }
            for a in batch {
                self.retry_offer(a, env, catalog);
            }
        }

        // Offers taken in over the limits: what they name is asked for now, a group at
        // a time. A group held again by a retry waits for the next heartbeat, and
        // takes no other group's turn.
        let spare = core::mem::replace(&mut self.held_spare, crate::PreallocSet::with_capacity(0));
        let mut held = core::mem::replace(&mut self.held_groups, spare);
        for &g in held.iter() {
            if !due(g.type_id) {
                self.held_groups.insert(g);
                continue;
            }
            for a in self.ledger(&g, catalog) {
                self.retry_offer(a, env, catalog);
            }
        }
        held.clear();
        self.held_spare = held;

        let now = env.now();
        self.expire_groups(env, catalog, deferred_store);
        self.expire_heartbeat_ttls(now, catalog, &waiting);
        self.drop_stale_ties(env, catalog);
        let group_bits = self.gossip_history.gossip_group_bits(&waiting);
        self.gossip_history.shift(&waiting);

        // A backoff lives until it runs out, whatever the type's duty (§3).
        self.backoff.retain(|_, until| *until > now);
        for t in catalog.joined_types().into_iter().filter(|&t| due(t)) {
            self.maintain_relations(t, env, catalog, rng);
        }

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
        let width = |g: &GroupId| gossip_width(catalog.params(g.type_id), len);
        let (mut n, mut narrow, mut period) = (0, usize::MAX, f64::INFINITY);
        for (g, _) in group_bits.iter() {
            n = n.max(width(g));
            narrow = narrow.min(width(g));
            period = period.min(catalog.params(g.type_id).heartbeat);
        }
        rng.sample_in_place(eligible.as_mut_slice(), n);

        for (rank, &q) in eligible[..n].iter().enumerate() {
            let mut bits = group_bits;
            if rank >= narrow {
                bits.retain(|(g, _)| rank < width(g));
            }
            if self.config.paced_gossip {
                let was_empty = self.pace_queue.is_empty();
                let _ = self.pace_queue.push_back((self.slots.stamp(q), bits, now, period));
                if was_empty && !self.pace_timer_active {
                    self.pace_timer_active = true;
                    env.schedule_after(period / 16.0, TimerEvent::PaceTick);
                }
            } else {
                self.send_gossip(q, &bits, env, catalog);
            }
        }
        self.peer_scratch = eligible;
    }

    /// Drops the ties on a group that has no state and that its sender no
    /// longer names: one the domain never told of (`seacast-lite.md` §4.2
    /// `drop_stale_waits`). A tie on a group with state goes at its expiry.
    fn drop_stale_ties<E, C>(&mut self, env: &mut E, catalog: &C)
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        let mut stale: InlineVec<(PeerId, GroupId), MAX_CHUNKS> = InlineVec::new();
        loop {
            stale.clear();
            for key in self.tied.keys() {
                let dead = !self.named.contains_key(key) && self.groups.get(&key.1).is_none();
                if dead && !stale.push(*key) {
                    break;
                }
            }
            if stale.is_empty() {
                return;
            }
            for &(p, g) in stale.iter() {
                if let Some(bits) = self.tied.remove(&(p, g)) {
                    self.drop_tie(p, g, &bits, env, catalog);
                }
            }
            self.reindex_ties();
        }
    }

    /// Sends one peer's paced gossip per tick (`seacast-lite.md` §6.4
    /// `on_pace_tick`).
    pub fn on_pace_tick<E, C>(&mut self, env: &mut E, catalog: &C)
    where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
    {
        self.pace_timer_active = false;
        let now = env.now();
        while let Some((q, group_bits, at, period)) = self.pace_queue.pop_front() {
            let Some(q) = self.slots.resolve(q).filter(|_| now - at < period) else {
                continue;
            };
            self.send_gossip(q, &group_bits, env, catalog);
            break;
        }
        if let Some(&(.., period)) = self.pace_queue.front().filter(|_| !self.pace_timer_active) {
            self.pace_timer_active = true;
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
            if catalog.params(t).announce_extra == AnnounceWidth::Sample {
                self.announce(peer, *g, *bits, env, catalog);
            }
        }
    }

    pub(crate) fn expire_heartbeat_ttls<C>(
        &mut self,
        now: Timestamp,
        catalog: &C,
        waiting: &[TypeId],
    ) where
        C: ObjectCatalog<B>,
    {
        // Expire HAVE_TTL (counted in heartbeats); what was sent to the peer goes with
        // its claims, and the peer leaves the holders of what it claimed.
        let holders = &mut self.holders;
        self.pairs.heartbeat(now, waiting, |peer, group, bits| {
            for i in bits.iter() {
                holders.remove(&(group, i), peer);
            }
        });

        self.sampled_from.retain(|_, until| *until > now);

        // Groups a peer named and has not named since.
        let slots = &mut self.slots;
        self.named.retain(|&(peer, group), left| {
            if waiting.contains(&group.type_id) {
                return true;
            }
            if *left > 1 {
                *left -= 1;
                return true;
            }
            if let Some(slot) = slots.get_mut(peer) {
                slot.named_count = slot.named_count.saturating_sub(1);
            }
            false
        });

        self.release_wanted_groups(now);

        // `tried`, and `asked_parked` with it, live as long as an offer does; an ask's
        // time, its window; a park, `PARK_TTL` (`seacast-lite.md` §8.1).
        let cutoff = |t: TypeId| now - catalog.params(t).offer_ttl;
        let asked_parked = &mut self.asked_parked;
        self.tried.retain(|ask, peer, at| {
            if at >= cutoff(ask.group.type_id) {
                return true;
            }
            asked_parked.remove(&(ask.group, ask.index), peer);
            false
        });
        let (groups, pairs, config) = (&mut self.groups, &mut self.pairs, &self.config);
        self.asked_at.retain(|ask, &mut (at, peer)| {
            let open = now - at < config.ask_window(catalog.params(ask.group.type_id));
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
}

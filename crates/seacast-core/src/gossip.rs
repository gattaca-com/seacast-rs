use crate::{
    bitmap::MAX_CHUNKS,
    collections::{InlineVec, MAX_JOINED_TYPES},
    node::{SeacastNode, period_ns},
    traits::{ChunkBuffer, DeferredStore, ObjectCatalog, RngSource, RuntimeEnv},
    types::{GroupId, PeerId, Timestamp, TypeId},
};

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
        self.retry_held_offers(env, catalog, &waiting);

        let now = env.now();
        self.expire_groups(env, catalog, deferred_store);
        self.expire_heartbeat_ttls(now, catalog, &waiting);
        self.drop_stale_ties(env, catalog);
        let group_bits = self.availability.gossip_step(&waiting);

        // A backoff lives until it runs out, whatever the type's duty (§3).
        self.backoff.retain(|_, until| *until > now);
        for t in catalog.joined_types().into_iter().filter(|&t| due(t)) {
            self.maintain_relations(t, env, catalog, rng);
        }

        self.gossip_to_unrelated(&group_bits, now, env, catalog, rng);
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

        self.expire_pull_state(now, catalog);
    }
}

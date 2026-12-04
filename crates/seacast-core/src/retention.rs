use crate::{
    node::SeacastNode,
    traits::{ChunkBuffer, DeferredStore, ObjectCatalog, RuntimeEnv},
    types::{RetentionParams, Timestamp},
};

impl RetentionParams {
    pub(crate) fn is_due(
        &self,
        now: Timestamp,
        active: Timestamp,
        deadline: Option<Timestamp>,
    ) -> bool {
        now - active > self.group_ttl || deadline.is_some_and(|at| now > at)
    }

    pub(crate) fn tombstone_until(&self, now: Timestamp, deadline: Option<Timestamp>) -> Timestamp {
        deadline.unwrap_or(now + self.tombstone_ttl)
    }
}

impl<B: ChunkBuffer> SeacastNode<B> {
    /// Selects groups past their active lifetime (`seacast-lite.md` §8.1) and
    /// hands each batch to group cleanup (`retire_groups`): a group `GROUP_TTL`
    /// after its last chunk or its completion leaves a tombstone and nothing
    /// else; a deferred chunk goes `GROUP_TTL` after it arrived; a tombstone
    /// goes after its own time. A group the domain gave a deadline goes at it
    /// if that is sooner, as do its deferred chunks, and its tombstone is kept
    /// until it.
    pub(crate) fn expire_groups<E, C, D>(
        &mut self,
        env: &mut E,
        catalog: &C,
        deferred_store: &mut D,
    ) where
        E: RuntimeEnv<B>,
        C: ObjectCatalog<B>,
        D: DeferredStore<B>,
    {
        let now = env.now();
        let mut at = 0;
        while at < self.pending.len() {
            if now > self.pending[at].0 {
                let (_, peer, chunk) = self.pending.remove(at);
                self.pending_ids.remove(&chunk.cached_id);
                deferred_store.release(peer, &chunk);
            } else {
                at += 1;
            }
        }

        // A record nothing has stamped yet counts from now.
        for (_, rec) in self.groups.iter_mut() {
            if rec.known_at.is_none() && rec.last_activity.is_none() {
                rec.known_at = Some(now);
            }
        }
        // Every group due is ended together: each table is walked once a heartbeat, not
        // once a group.
        loop {
            for (&group, rec) in self.groups.iter() {
                let active = rec.last_activity.or(rec.known_at).unwrap_or(now);
                let retention = &catalog.params(group.type_id).retention;
                if retention.is_due(now, active, rec.deadline) {
                    self.expiring.insert(group);
                }
            }
            if self.expiring.is_empty() {
                break;
            }
            self.retire_groups(now, catalog);
        }

        self.tombstones.retain(|_, &mut until| now <= until);
    }
}

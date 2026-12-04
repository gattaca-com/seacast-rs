# Open items

Working notes for whoever picks this up next. Nothing here is decided unless it says so. Remove an item when it is done; put design that has landed in `README.md`, not here.

## The Waggle binding (`seacast-waggle`)

- **The relations on Waggle are the core's own** (`TypeParams::host_relations` false: JOIN from `connect_peer(.., send_joins: true, ..)` and `on_join`, GRAFT and PRUNE from `maintain_relations` and `on_graft`), where on gossipsub the host maps the mesh to one colour. Silver's Waggle branch keeps `payload_params`' `m: 1` and symmetric relations with this path; whether a type should take more colours or other floors on Waggle is open.
- **The lanes are the host's.** Silver and Lighthouse put every message of a type on its one topic by default, and can put the messages without pieces on a control topic of its own; every node of a network does the same. A control stream made no measurable difference in the lab.
- **Interop:** Prysm speaks SEACAST on gossipsub only. Lighthouse has a Waggle branch with the same topics and wire types as Silver.

## The WOOF binding (`seacast-woof`)

- **The binding is HAVE and WANT only.** The object ID, the piece, the header and the chunking are the host's codec. Silver has one for aggregates in its SEACAST handler (`handler/seacast/woof.rs`, branch `seacast-waggle`), beside its own aggregate path and on the same store, behind `[seacast] woof` (off by default). Its chunks are the EIP's 64 plain slices, or with `woof_coded` 32 chunks and 32 of Reed-Solomon parity.
- **A topic's stream is the JOIN and the GRAFT** (decided 2026-12-03). The wire has none of JOIN, GRAFT and PRUNE, and the type runs with `TypeParams::host_relations`. Silver's network tile tells of a subscription read (`P2pStreamSubscribed`) and opens a stream that has no message to carry (`WaggleOpen`). To settle: every peer on the topic is in the one relation, and how wide the node then pushes was not compared with the EIP's two peers; a node whose own stream to a peer ends opens it again only with its next message, and until then that peer holds it to have left; a pull-only node's mode message has no place on this wire.
- **A group's level 1 is the application's word on its header** (decided 2026-12-03). Silver's handler hands the `SignedAggregateHeader` to Beacon State at the group's first chunk and answers `Defer` until the verdict: passed, the chunks that waited are taken (`on_groups_authenticated`); rejected, their senders are at fault; already covered by what Beacon State verified, the group is not taken; not tellable (its block is not there), the header goes again at the next block. Beacon State runs on the header what it runs on an aggregate before its signature and proof: slot window, target, one committee, bits of the committee's size, attesters, the block attested, the aggregator one of the committee's.
- **The header's votes rank its group.** The header's `Attestation` has the `aggregation_bits` and `committee_bits`, so an aggregate in the EIP's messages is held and not forwarded as one in SEACAST's own frames is: of a slot and committee the one with the most votes is forwarded. A held group's `have` is not written either, since its reader takes a `have` as an offer.
- **The signature is not the EIP's, and level 1 does not check it** (left so, decided 2026-12-03). The header carries the aggregate's own signature, over `AggregateAndProof`, where the EIP signs the `AggregateHeader`. It cannot be verified from the header, so it is verified with the proof, at level 2. Until then a header with a wrong signature passes level 1, and as the header's root does not commit the signature it takes its group: after level 2 fails the group is not opened again. Signing the `AggregateHeader` changes what the validator client signs under `woof`, and needs the chunks' root there; such an aggregate is not a valid `SignedAggregateAndProof` for a peer on gossipsub.
- **One header a slot and aggregator** (the EIP's rule, applied 2026-12-03). Silver's handler holds the header of the first aggregate of a slot and aggregator to pass level 1. A message about another whose group has no assembly is dropped, and of two whose headers wait the second to pass is not taken, both at no cost to the sender. With the signature not checked this has a cost: a header written under an aggregator's index without its key takes the aggregator's place at the node, where before it took one of the slot's groups.
- **The EIP's rules on a sender.** A second copy of a chunk from one sender, a `have` without a chunk an earlier one had and a `request` of a chunk the sender sent are dropped and counted (`WoofChunksRefused`, `WoofMetadataRefused`) and not penalised: **to do**, penalise once a lab run counts none between honest nodes. A `request` of a chunk in the sender's own `have` was the node's rule already and is penalised (`AskedForClaimedChunk`). The state is by peer and assembly, so the rules start at a group's first chunk, and it goes when the peer's connection closes.
- **A type as the EIP recommends** (`TypeParams::woof`, added 2026-12-04 with the options `push_phase`, `ask_limit` and `rarest_asks`; the values that were `NodeConfig::woof`'s moved into it the same day, when the settings became the type's). It sets `fan_in` to 1 (2026-12-04): no node but the source pushes, and with the default of 2 the projection of card 12 stopped the source of a coded group at half of `K` to a peer. Silver's aggregates take it under `woof` (`[seacast] woof_rules`, on by default; off keeps SEACAST's rules and Silver's tuning in the EIP's messages). **Not covered:** `ANNOUNCE_INTERVAL` (a holding is written a chunk), push targets by the messages waiting, and the per-byte part of the request timeout, which the factory takes for the largest chunk. A place under `ask_limit` whose ask got no answer is free at the type's heartbeat after its window, not at the window's end; until then the ask is made of the same peer again where no other has a place. **Open:** that ask is for the same index, and a chunk is served to a peer once, so a served chunk that is lost on the way from a group's only holder is not had again, and the asker stays at that index though another would do for a coded group. Seen between two nodes in Silver's test of coded chunks under loss; a stream that delivers does not lose a chunk, so a lab run should not meet it. Not decided: ask for another index after a window without an answer.
- **What a lab run with the trace showed** (2026-12-04, 16 Silver nodes, aggregates on WOOF by the EIP's rules, log target `woof`, checked by `network_test/scripts/10-woof-check.py`). Held: no request of a chunk announced or sent to the peer, the header with every piece to a peer not known to hold it, no push but the source's, every chunk of an aggregate that is not withheld announced to every peer. **Not held in the run, and what was done after it** (2026-12-04, none of it in an image or a lab run yet):
  - *The core.* A chunk pushed to a peer and then asked for by it was written twice: the push and the served ask both left the queue. **Fixed** by the type option `send_once`, set by `TypeParams::woof`: the write drops a chunk that `sent_to` has for the peer, so it holds whichever of the two is queued first. The core kept `sent_to` already, and read it for the projection alone. Off, the default, a pushed chunk is served too, as the specification has it. **Limit:** `sent_to` goes with the peer's holding of the group after `have_ttl` heartbeats without a HAVE from it (the specification's lifetime), and a chunk the peer asks for after that is written again. The push and the ask of the run were milliseconds apart, so the run's case is covered; not decided whether a type that sends once keeps `sent_to` for the group's life. A peer's place under `ask_limit` was free when its chunk came from another peer, so the peer got a second ask with the first unanswered. **Fixed** (decided 2026-12-04): the place is the peer's until its own copy comes (`ask_answered`, which takes up the asks held back) or the ask's window has passed, when the heartbeat frees it as before; the record is `asked_at`'s, which names the peer already. The second copy still comes: the EIP has no message that takes an ask back. The group's `asks_open` counts the ask until then, which is read under `cap_asks` and for a slow link alone. A type without an `ask_limit` is as before, and the simulator's summary is unchanged.
  - *Silver.* A `have` was written for each chunk, a source's at publish as many as the chunks, where the EIP may batch by `ANNOUNCE_INTERVAL` (a MAY: a message a chunk is within the EIP): it counts against WOOF in a comparison of messages. **Changed:** the HAVEs of an aggregate that are queued for a peer together are written as one `have`, with no wait; the wait of `ANNOUNCE_INTERVAL` is not made. A node that let an aggregate go while the core still asked wrote the ask with an empty `have`. An aggregate withheld (Silver's rule of one forwarded aggregate, not the EIP's) was asked for and neither announced nor served. **Changed after the run** (decided 2026-12-04, in Silver's writer, not in an image yet): withheld means not pushed and not announced to a peer told nothing of it; a peer told of it before is told of every later chunk, and a chunk a peer requests is sent. SEACAST's own frames are as before: the writer cannot tell a served chunk from a pushed one there. An aggregate was let go at the end of its slot, a few seconds after it is published, where the EIP tracks it to `MAXIMUM_GOSSIP_CLOCK_DISPARITY` past the end of the slot `MIN_ATTESTATION_INCLUSION_DELAY_PQ` (2) after its own: the asks after it were not served, at one ask a peer most nodes did not have the chunks by then, and a node told of an aggregate it let go, its own too, asked for it again, of a peer it sent the chunk to. **Changed:** `[seacast] retention_slots` (the lab's `SEACAST_RETENTION_SLOTS`) keeps a group whole slots after its own and the disparity past the last; unset it is none, and 2 for an aggregate by `woof_rules`. The store has room for the slots kept, its bytes are as before. A message about an aggregate freed lately is ignored (the EIP's check of the tracking window). The window is counted from the slot the node first heard of the aggregate in, not from the aggregate's own: one heard late is kept longer than the EIP asks, which it allows. **A second lab run** (2026-12-04, with the changes above) held every rule of the list but one: a node with every chunk of an aggregate whose body Beacon State did not pass dropped it and served no more of it, where the votes being known (`Seen`) is no fault of the aggregate. **Changed** (decided 2026-12-04, not in an image yet): on `Seen` an aggregate in EIP-8529's messages is kept, held as one that failed, and its chunks are served to a peer that asks; a rejected one is dropped as before, and the store's line is `seacast group seen`. **A peer whose stream of the topic opens** is told what the node holds of the aggregates it forwards, by the core's announcement to a relation that joins (`on_relation_join`), and nothing of one it holds back, as for any peer told nothing (decided 2026-12-04). Nothing was changed for it: a Silver test holds the first (`a_peer_that_joins_is_told_what_is_held`) and one the second (`a_held_aggregate_is_told_on_and_served`). In that run's trace a `have` followed within the EIP's interval at all but one of the streams that opened again. The chunks the check counted as told to no peer were on connections that closed where a test run of mine on the host stalled it: an earlier note here called that a gap, which it was not shown to be. The EIP has no sentence on a peer that joins: the reading is that a peer told nothing is owed the `have`. **Counted by node** (Beacon State's counters, in the node's metrics as `source="beacon_state"`): `AggregatesAccepted`, an aggregate verified and recorded, and `AggregatesCovered`, one refused because recorded aggregates of its committee and vote hold every bit of it, at the header's check or at the whole aggregate's. One refused for its aggregator alone is in neither. **The check is a setting of Silver** (`aggregate_coverage_check`, on unless the file says; the lab's `AGGREGATE_COVERAGE_CHECK`): off, such an aggregate is accepted with its votes not recorded again, a departure from the gossip rules, and `AggregatesCovered` stays at zero. The first-seen rule by aggregator and epoch is not under it, and neither is the handler's own rule that forwards one aggregate of a slot and committee (`Store::rank`), which holds back a covered aggregate with the check off too.
- **The heartbeat takes up each held group once.** A group that a retry held again was taken by the same heartbeat a second time in place of another, which then waited. Found with `ask_limit`, where a group holds itself again as a rule. The simulator's summary is unchanged.
- **Coded chunks are not the EIP's.** The proof with its length before it is cut in 32 segments, and the tree is the EIP's over the 64 chunks. A chunk is longer than `MAX_PROOF_CHUNK_SIZE` for a proof over half the EIP's bound.
- **Checked in Silver's handler tests, between two nodes, by the EIP's rules unless said:** an aggregate crosses plain and coded, a coded one under loss (by SEACAST's rules, see the open item above), a lost plain chunk is asked for; a peer is asked for one chunk at a time, and for every chunk it tells of by SEACAST's rules; without loss no chunk is written twice to a peer; a `have` never loses a bit; a `request` names no chunk of the `have` beside it; the header goes with the first chunk to a peer and with no other; no frame of the type is a JOIN, GRAFT or PRUNE, and a peer is linked and related by its stream alone. In the network tile's tests, a stream opened without a message has its subscription written and read. A group waits for the word on its header, is taken, dropped or charged by it, and a held group writes nothing. One header is held of a slot and aggregator, and a sender's second copy, shrunk `have` and `request` of a chunk it sent are dropped (by SEACAST's rules, which ask at once for all a `have` adds), each shown to fail with its rule off. **Not checked:** Beacon State's level 1 on a header, which has no test (no test there builds a PQ aggregate), a relay between two peers, a lab run, and any byte of another implementation: the layouts are tested to the byte from the SSZ rules, and the chunks' root against a reference in Python.
- **Readings of the EIP to confirm:** `AggregateID`, `ProofChunkMetadata`, `ProofChunk` and `AggregatePiece` are declared without a base class and read as `Container`.

## Integration into Silver (network and control tiles)

The node runs in the network tile, with its send queues. Decided; not checked against Silver's code.

- **Network tile:** `SeacastNode` (with `SendQueues`), the catalog, and the writer that calls `next_to_send`. Received chunks are written to tcache there, so the tile links `seacast-codec`.
- **Other threads:** level 2 (`start_decode` hands the job, `on_decoded` takes the result) and the domain's verdict (`Domain::authenticate` answers `Defer` on a cache miss, the host calls `on_groups_authenticated` when the verdict is cached).

What the host must hold to:

- **`B` must be `Send`, and a chunk's bytes must stay valid until `on_decoded`.** The decode job carries buffer handles to another thread. The core checks neither.
- **`Domain` is a cache in the network tile.** `authenticate`, `authenticable`, `deadline` and `sample_scope` are called on the node's thread. `on_groups_authenticated` calls `authenticate` again, so the verdict must be cached before that call.
- **Chunks of a group wait while its verdict is pending**, bounded by the `DeferredStore` and by `max_pending_groups` a peer. A slow verdict therefore drops chunks. Not measured.
- **A decode works on the chunks held when it was started.** Chunks that arrive during the decode are stored and not decoded from. `on_decoded` after the group has expired is ignored. A second `on_decoded` for one group is not guarded against.
- **`start_decode` clones the handles of the chunks held into the node's scratch**, and a host that decodes on the node's thread through `decode_group` collects them a second time.
- **The byte window is node-wide.** It works as is only if one network tile owns all peers. With peers spread over several tiles it must be split or shared.

Questions that need Silver's code read (tcache):

- **Chunk lifetime in tcache.** The node keeps a handle for the group's whole life, to serve late asks and to decode from any K chunks. If tcache can overwrite an entry before the group ends, the handle dangles. Either tcache is sized for the worst case over a group's lifetime, or accepted chunks are copied into a per-group slot store, which the codec's in-place functions (`complete_in_place`, `body_into`) already support.

## Open design questions in the core

- **One catalog object implements all three traits.** `PayloadCatalog` therefore forwards every `TypeCodec` method to its `SegmentedCodec`. Passing codec, domain and policy to the node as separate arguments would remove the forwarding and change every entry point's signature.
- **No catalog composes several types.** `SegmentedCodec` and `StandaloneCodec` are each one type's `TypeCodec`; a host with several types dispatches on the group's `type_id` itself. A node joins at most `MAX_JOINED_TYPES`.
- **Cost with many types is not measured.** A host with a type per subnet joins up to about 200. `maintain_relations` and the heartbeat's gossip walk every joined type, `joined_types()` returns `MAX_JOINED_TYPES` ids by value, and each connection's record holds three maps sized `max_types`.
- **A chunk's context is in every chunk.** A type whose context is long (a column's commitments) pays it N times. `seacast.md` sends a header once a group and link; not done here.
- **A cancelled push leaves an offer owed** through `SendQueues::owe`. Whether the node should send that offer itself was left open.
- **`on_chunk_head` trusts the host's proof check.** It drops a copy of a chunk held, or of one that waits, on its head alone. A host that leaves the proof to `TypeCodec::check_proof` must not call it. A copy of a chunk that waits is told only by its id, which no chunk's head gives, since the id hashes the frame: such a copy from another peer is read. The entry has one test, with scripted peers.
- **Capacities follow the types joined** (`CapacityConfig::size_for`, from `TypeParams::max_indices` and `max_groups_per_slot`). Open points:
  - **Only `max_types`, `max_groups` and `max_stored_chunks` are derived.** `max_owed_pairs`, `max_pairs`, `max_asks`, `max_seen_ids`, `max_deferred_chunks` and `max_ask_peers` also grow with the groups and are still the host's to set.
  - **A group's bitmaps are kept in its record only while they name no index past 63** (`GroupBits`, read and written through `Groups::bits`, `put_bits`, `edit_bits`). One that names a higher index is kept in a row of `max_wide_groups` rows, a row a group. With no row left the write is dropped and the bitmap stays as it was: the node then holds a chunk it does not count as held. Nothing counts or logs it. `CapacityConfig::size_for` takes a type as wide if its `max_indices` is above 64.
  - **A read of a bitmap copies it**, 136 bytes, where it was a reference into the record. Not measured.
  - **The table of records has room for twice `max_groups` rounded up to a power of two.**
  - **A group's repair sample is kept beside its record** (`rsamples`, `max_repair_samples` groups). Full, a group asks for no sample and its verdict is `Repaired`, as when no custodian could be asked. `CapacityConfig::size_for` does not set it.
  - **`cancel_group` walks every peer's queue** at each group's end, so its cost is peers times the queue length a group. With thousands of groups a slot this is not measured.
  - **What is owed of a group of one chunk is dropped at a full ring** (`max_owed_single_per_peer`), offers and answers each in a ring of their own. A dropped offer reaches the peer by the heartbeat's gossip; a dropped answer breaks the promise the peer runs on its ask. A group that ended stays in the ring until it is taken, and takes a place meanwhile.
  - **What is owed of the other groups is one table for all peers**, by peer and group (`Owed`, `max_owed_pairs`), offers and answers each in one. A peer has an equal share of it (`max_owed_pairs / max_peers` pairs): what is owed of a pair beyond its peer's share is dropped, with the same effect as at a full ring; nothing counts or logs it. The lowest group owed to a peer is found by a pass over the whole table, a pass for each group an entry takes: only for a peer that is owed something. Not measured.
  - **A group counts as of one chunk by its header** (`Shape::n == 1`), not by its type's `max_indices`: what is owed of a group not open goes to the map.
- **A popped chunk must get a verdict.** A host that takes a chunk from `pop_unverified` and never calls `on_validated` leaves its id in `verifying` until the group ends, and other copies are refused meanwhile. There is no timeout.
- **A deadline is fixed when first asked**, and a group known only from offers has none until its first chunk.
- **Memory.** The per (peer, group) table is the largest. Ideas not tried: peer lists held inline, a dense index for pairs. `cargo run --release -p seacast-core --example node_size` prints the heap a node holds after `new`. Most of it is the send queues: three lanes of `max_queue_entries_per_peer` entries and two maps of `max_groups` bitmaps for every peer id, allocated whether the peer is connected or not. An entry is as wide as a control message with its bitmap, also when it stands for a chunk.

## Reed-Solomon

- **The FFT parity path covers K a power of two only.** For another K the points `0..2K` are not closed under XOR and the matrix is used. Whether such a K can use a transform without changing the code is open; padding K up changes the parity, so it is a specification change.
- **The NEON and ARMv8 SHA2 arms are compiled and linted for `aarch64-apple-darwin` where they are written, and run on one Apple core**: its tests and benchmark, which asserts every root.
- **`STREAMS` is four on aarch64 by analogy with x86.** On one Apple core two, three and four streams hash at the same rate: its SHA2 rounds overlap less than SHA-NI's do on the x86 core tried, and two streams already reach the limit. Four is kept for a core that overlaps more; none has been tried.
- **The NEON three-input XOR needs the `sha3` target feature**; without it two XORs are used. This one is still chosen at compile time: a build for a baseline aarch64 target uses two XORs on every CPU.
- **The kernels are chosen at run time** (`Arm` in `sha256.rs`, `Code` and `Kernel` in `reed_solomon.rs`). Open points:
  - **A kernel's entry point is called, not inlined**, since its caller is compiled for the baseline. Against a build with `-C target-cpu=native` the benchmark is level, but for the parity of a group over GF(2^16), which is slower: a butterfly there is a call per plane of a strip.
  - **Code outside the kernels is compiled for the baseline.** The XOR of two strips was such a loop and is now the kernel's (`Kernel::xor`). The copies between a chunk and its planes (`gf16::load`, `store`) are not: compiling them with the kernel's instructions was tried and gained nothing.
  - **The four-stream SHA-NI arm needs AVX**, for the three-operand encoding. A CPU with SHA-NI and no AVX hashes one message at a time; none was tried.
  - **The single-stream SHA-NI arm moves its message words by position**, so that they stay in registers without the round loop being unrolled, which the baseline build does not do. The same change made the four-stream arm slower and is not made there. The ARMv8 arm indexes its words as before and was not measured in a baseline build.
  - **One body compiled for two sets of instructions through `#[inline(always)]` was tried** for the four-stream arm, with and without AVX, and was slower than either compiled directly.
  - **The run-time choice on aarch64 is linted for `aarch64-apple-darwin` and not run.**
- **The row count from which `rs_parity_rows` takes the transform** is one constant for the GFNI kernel, measured, and one for the others, placed from the benchmark's sweep on AVX2 and on one NEON machine: two shapes each, not a sweep of both paths.
- **`combine` copies each strip of the sources side by side on the kernels that make a pass per row**, since segments of one buffer evict each other from the cache. Measured on AVX2; on NEON it is inferred from one machine's benchmark, where the in-place lines were several times slower than the same work on separately allocated chunks, and not yet rerun there. The destinations are still written where they lie.
- **The GFNI and NEON arms compute several rows a pass; AVX2 does not.** It has sixteen registers and needs two for a coefficient's tables, so at most four rows of one vector; not tried.
- **Running the transform in the parity chunks themselves, with no work buffer, was tried and was slower.** Chunks a multiple of the page size apart land in the same cache sets.
- **`fft::parity` allocates its work buffer on every call**, K strips.
- **Recovery over GF(2^8) is still by matrix.** Its cost grows with the chunks lost; a transform-based erasure decode would bound it. Not tried there.
- **The `GF(2^16)` Leopard-RS implementation (`reed_solomon/gf16.rs`) is kept in `seacast-codec` (`#[allow(dead_code)]`)**, but `segment.rs` enforces the specification's `MAX_CHUNKS = 256` limit for coded groups (`version == 2`), sending larger bodies plain (`version == 1`). Open points on `gf16.rs` if it is ever enabled:
  - **A 10 MiB body is not coded.** K = 640 gives 1280 chunks and a bitmap names 1024 (`BITMAP_WORDS`). Twenty words would take it, and widen every bitmap, queue entry and pair record. The code's tables follow `MAX_BITMAP_BITS`.
  - **The format is not in the specification.** It is that of `leo_encode` of Leopard-RS with as many recovery shards as original ones, and the descriptor does not name it: the count alone says which field. A change needs a descriptor version.
  - **Compatibility is checked against parity from one build of the reference** (`github.com/catid/leopard` at `910ad0a`, the legacy `leo_encode`): six cases, by a hash and the first bytes, in `test_parity_is_leopards`. The reference's decoder has not been run on chunks made here, and no port of Leopard (`reed-solomon-simd`, `klauspost/reedsolomon`) has been checked.
  - **Only the wide code is Leopard's.** A group of 256 chunks or fewer is the specification's GF(2^8) code, which is not Leopard's 8-bit code.
  - **Leopard picks its transform length from the recovery count.** The code here is always that of `K` recovery shards, which is what a group has. `rs_parity_rows` with fewer rows gives rows of that code, not what `leo_encode` gives for the smaller count.
  - **A chunk is split into two planes in the work buffer and joined on the way out**, a copy each way. A kernel over the blocks as they lie would save both; not written.
  - **Recovery costs the same whatever is lost**: two transforms over twice the points and the derivative. With few chunks lost a matrix over GF(2^16) would do less; not written.
  - **The transform of the data does not skip the zero slots** past `K`, and the transform to the parity is not cut to the `K` rows, as Leopard's is, so K just past a power of two pays for twice the points.
  - **The locator is a sum of logarithms per point and point not known**, quadratic in the points. A Walsh transform would make it `n log n`; not measured as a share of recovery.
  - **`parity` and `restore` allocate their work buffers on every call**, and the tables are built at the first wide call (`LazyLock`): the first group pays for them. `restore` builds a constant for every chunk known and wanted on every call.
  - **The bytes past a kernel's last whole vector go through the logarithm tables**, a symbol at a time, as does every byte of the portable arm. Only a segment whose half is not whole vectors has such bytes.
  - **The strip length was placed from the benchmark on the GFNI kernel only.**
  - **The NEON butterfly is type-checked for `aarch64-apple-darwin` and has not run.** The AVX2 and portable arms were tested by building for `haswell` and `x86-64`.
  - **No group of more than 256 chunks has gone through the core or the simulator.** The codec's tests cover it; the core already took plain groups of that length.
  - **`MAX_CODED_BODY` is four times what it was**, so a host that reserves it per group reserves that much more, and a coded group may decompress to that.
- **`gfni::row` is `#[inline]`** because adding the FFT module stopped it being inlined into `combine`, which slowed recovery. The other kernels' `row` were already out of line and are unchanged.

## Findings of the 2026-11-23 study

A study of commit `1e486ee` against the specification listed defects by number (F1 to F20, R2 to R4). Addressed 2026-11-23:

- **F13: the pad of a short last data chunk is checked to be zero after the decode** (`decode_and_reencode`), so level 2 gives the same verdict whichever chunks a node decodes from.
- **F12: `build_group` refuses a body past `MAX_PLAIN_BODY`** with a panic of its own, documented, where `MerkleTree::build` panicked.
- **F11: `PROTOCOL_ID` was `/seacast-rs/2.0.0`.** Gone with the local wire format (below).
- **F2, F6, F7, F9: admission before any change of state.** A chunk the chunk table refuses is neither counted nor claimed (`store_chunk`); a GRAFT the relation tables cannot keep is answered no; an answer whose counts cannot be kept (`serve_count`, the pair's record) is not given; the default deferred store reserves nothing for a peer it cannot count, and a count of zero gives its place back. At `publish` a chunk not stored is not claimed, and the group is still marked complete.
- **F4: a peer has a share of the owed table** (above).
- **F16: an owed answer whose chunk has gone is passed over** (`pop_owed_answer`).
- **F3: a probe's answer named by the chunk's other group is read** (`on_chunk_head`, through `cross`).
- **F18: a probed claimant's copy that comes while another's is being verified answers the probe at the verdict** (`verifying_claimant`, one claimant an id).
- **F17: a probe with no room for its promise has no verdict, and the repair duty is armed again at its own time.**
- **F14: the default repair candidates** (README). The simulator's tier 4 row moved with it: fewer repair pushes, more answers, a later p99.
- **F8: the id of a rejected chunk of a group with no record is not kept in `seen_ids`.** A repeat is checked and counted against its sender again.
- **F19: a holding saved before the count was known is cut at it** (`drop_beyond`, also called from `publish`).
- **R2, R3: a JOIN is never dropped, and a repeated GRAFT or PRUNE is owed once** (README). A GRAFT or PRUNE refused by a full ring is still dropped; for a PRUNE or an answer the two ends then disagree until upkeep or a later message sets it right.
- **R4: `on_relation_join` lists the groups of the type and family only**, still 512 at most.
- **F10, F20 in part:** a peer is not counted as listed for an ask whose list the offers table has no room for; the holders follow a holding as the pair's record keeps it.

Left as they are:

- **F1: `complete_in_place` does not compute again the chunks that are there** (see "Level 2 hashing").
- **F10: the window tracks at most `max_peers * 64` chunks**, a full tombstone table lets an expired group back, and `pending` has one cap for all peers.
- **F20: with the pool of wide bitmaps empty, a pair's indices past 127 are not kept**, and with no wide row left a group's bitmap is not written.
- **`probe_answers` full:** a probe's answer then loses its exemption at the write.

## Links told apart by the host

Added 2026-11-26, after Silver's lab on rate-limited links. The origin of a body sent each peer the whole coded set (see the next section), and a full mesh of nine peers on a slow uplink lost streams to the receivers' stall rule. Silver can now tell when a peer is behind: the transport takes no more than the path's congestion window, and the oldest message waiting for a peer is timed.

- **`set_link_slow` and `link_adaptive`.** The host's word is a flag of the peer, reset with the connection. The node pushes to links not slow first and wider (`choose_push`), trims the offers it writes to a slow link (`trim_offers`, at the write, so every path to an offer passes it), and bounds its asks of a slow link (`may_ask`).
- **`slow_push_pct` bounds pushes to a slow link** (`slow_push_full` in `choose_push`'s candidates): a peer that holds or has been pushed that share of the group's `N` is offered instead. Not for the pushes of rebuilt chunks. 100, the default, is no bound.
- **`fast_push_pct` bounds pushes to a link that is not slow**, by the same rule (`push_full`). Without it a node with one link not slow pushes every chunk of a group to that peer, which needs `K` of the `N`, and none to the others; with every link slow the chunks are dealt over all of them by the tiebreak. At 50 the one peer takes `K` and the rest are dealt over the slow links. It also halves what is pushed to each peer where no link is slow. 100, the default, is no bound.
- **The ask bound of the next section is now of slow links only.** With `link_adaptive` off the node asks as the specification does, and the simulator's summary is the one from before that section.
- **Open: the flag is of the path from this node to the peer, and an ask loads the path back.** The same flag stands for both. On an asymmetric path it is wrong one way.
- **Open: an offer cut at the write is not owed.** A peer on a slow link that lacks more than it was offered, a connection of its other sources having dropped, is not offered the rest by this node until its link is no longer slow.
- **Open: no simulator setting marks a link slow**, so nothing here is measured outside Silver's lab.
- **Open: every link starts as not slow.** The first burst to a new peer is pushed wide.
- **`[c16]`'s random draw at forward stays within one class of link.** It drew among the proven up to the median of what they know, across the boundary between links not slow and slow ones, so a slow peer could take a push while enough fast ones were left out. It now draws among the fast ones when they fill the budget, and among the slow ones for the rest otherwise (`choose_push`). With `link_adaptive` off every link is in one class, as before.

## Settings by type, and a heartbeat for each (2026-12-04)

- **What moved.** Thirty settings of `NodeConfig` are `TypeParams`' now: the push degrees, `source_offers`, `offer_peers`, `merge_holdings`, `guard_grace`, `fan_in`, the link options and their four shares, `cap_asks`, `refill_asks`, `rarest_asks`, `ask_window` (was `iwant_window`, and a type's optional window before), `retry_slack`, `park_ttl`, `offer_ttl`, `group_ttl`, `tombstone_ttl`, `heartbeat`, `have_ttl`, `push_ttl`, `d_lazy`, `gossip_factor`, `gossip_retransmission` and the three heartbeat budgets. `NodeConfig::woof` is gone: nothing of it was the node's.
- **What stayed the node's, and why.** The uplink values, the window and the write order are one link's or the node's by nature. `max_asks_per_peer`, `max_listed_per_peer`, `max_pending_groups` and `max_offers_per_ask` bound tables kept by peer over all types; a type's own bound on asks is `ask_limit`. `max_unwanted_ids` is the node's value, counted by type. `pull_only` stays the node's switch; one type is made pull only by clearing its `eager`. **Open:** whether `sample_outstanding`, the cards and `paced_gossip` should be a type's.
- **One timer.** The host arms the heartbeat as before, now `heartbeat_delay()` after each beat. A period is counted in beats in whole nanoseconds, so equal periods beat together and the simulator's summary is unchanged. A direct `on_timer(Heartbeat)` is a beat whatever the clock says, which the limit tests rely on. A type joined later has its first heartbeat at the next beat, and with no type joined the delay stays what it was.
- **Lifetimes in seconds end at any beat.** A type with a short heartbeat makes every table's expiry scan run that often, for all types. Not measured. If it shows, the scans can be given their own period.
- **Gossip.** One sample a beat, as wide as the widest gossiped type asks, a type's groups to as many of its first peers as the type asks. The peers eligible are those linked for any joined type, as before, not those linked for the type gossiped: a peer not linked for a type is announced nothing of it.
- **Counts by peer and type** (`Peer::beats`) have room for `max_types` types and hold only joined types that wait for their heartbeat, so the table does not fill. On a full table nothing is counted.
- **A frame's offers are counted by type** through `Peer::frame_type`, so `on_frame_part` keeps its `offered` flag: a frame that alternates types counts once a run, which errs against its sender.
- **Silver follows** (2026-12-04, not committed): its tuning goes to every type's parameters as it went to the node, and it arms the heartbeat from `heartbeat_delay()`. Its types still share one set of values. The aggregates' type under `woof` is `TypeParams::woof` for its largest chunk, with the binding's `m` and `symmetric`; the node's `eager` still applies to it. **To do:** decide which of the tuning is the payloads' alone. **Lab:** the image is built against a checkout that is not pushed with `SEACAST_RS_REPO` (`network_test/scripts/01-build-images.sh`, `ONLY=silver-waggle`): the crates are patched in by path and the lock file is resolved again in the image.
- **Not verified:** two types with different heartbeats outside the two tests of `limits.rs` (`a_type_has_its_own_heartbeat`, `a_type_has_its_own_bounds_in_a_heartbeat`); the simulator runs equal periods only. Paced gossip with mixed periods has no test.

## Pull-only nodes

- **`NodeConfig::pull_only`.** A pull-only node takes the path of a type that is not `EAGER` everywhere (`SeacastNode::eager`): forward pushes nothing, publish offers every chunk, rebuilt chunks are offered.
- **Behind the `pull-only` cargo feature** of `seacast-core`, off by default. Without it `eager` reads the type's parameter alone, so the chunk path is as before.
- **The peer's mark and the mode message are gone** (removed 2026-12-04): `set_peer_pull_only`, the gossipsub binding's `"MODE"` entry and the Waggle binding's kind `0x80`. They were a message the specification does not have. A pull-only node among nodes that push is pushed to as any other.
- **Silver without the mode message** (2026-12-04). A peer's mode message was also what let a Silver node ask for a group on an offer alone, which a pull-only source's groups need: Silver admits a group by its first chunk. No message tells it now, so a build with `seacast-pull-only` lets every node ask on an offer alone, for the types not admitted by a header. **Open:** an aggregate in EIP-8529's messages published by a pull-only node is asked for by no peer, since its header comes with its first chunk; and whether this should be a setting of the host and not of the build.
- A pull-only node can ask for a group only once its host lets it (`authenticable`). The trait's default now lets it ask on an offer alone; a host that implements the method and admits a group by its first chunk must still let a pull-only node ask before one comes.

## Offers bounded in number

- **`offer_peers` bounds the peers offered a chunk at forward and a group at publish.** The candidates are gathered in `shuffle_scratch` and sampled with the node's rng only when there are more than the bound, so with the default (no bound) no random number is drawn and the simulator's summary is unchanged. `offer_from_source` takes the rng for it.
- **Open: heartbeat gossip and `push_rebuilt`'s offers are not bounded,** and a peer left out of every chunk's sample learns of the group from heartbeat gossip only.

## Asks bounded by what a decode takes

Added 2026-11-26. In Silver's lab the origin of an aggregate sent each of its peers the whole coded set: it pushes a chunk to `R` peers and offers the rest, and each peer asked for every chunk it was offered and did not hold.

- **`may_ask` refuses an index once held plus asked reach `K`** (`asks_reach_share`, `Group::asks_open`; the bound is now `slow_ask_pct` of `N`, which is `K` at the default of 50). The count of open asks follows `asked_at`: up at a first ask of an index, down when its record goes (the chunk came, or the window ran out and the heartbeat swept it).
- **The simulator's summary changed**, by intent: in the two payload settings the answers to asks fell by about half and the chunks rebuilt rose a little; the delays and the invariants are as they were. The cell settings are unchanged.
- **Before the group's first chunk the threshold is guessed** as half of what the peer offers: it is in a chunk's header and in no offer. The guess holds while a coded group has as much parity as data (`build_group`). Of a group that is not coded half is asked for then and the rest at the first heartbeat after a chunk has told; an offer that names only part of a group is under-asked the same way. Open: the rest could be asked for when the header comes, not at the heartbeat.
- **Open: an index left out waits for the heartbeat.** Where the chunks asked for do not come and no other announcer has them, the rest are asked for at the next heartbeat, not at the ask's own retry.
- **Open: not in the specification.** It is a scheduling choice of the asker (`seacast.md` §0 leaves those to the node), but `seacast-lite.md` §6.1 states the ask for every index.

## A frame without context, and attachments

Added 2026-11-26, for the signed aggregate in Silver: its chunks are to carry the aggregator's claim (committee, votes, a signature) and not a slot and block root, and only to a peer that does not have it yet.

- **`Layout::Attached`** is the payload's frame less its context, with the group key the descriptor's alone. `PayloadCodec` takes the layout; `Layout::Payload` is the specification's and stays the default.
- **The attachment is opaque here.** The binding frames it and splits it off; what is in it, when it is sent and what it is checked against are the host's. The node is not told of it: `TypeCodec::context` is empty for this layout, so the domain's answer on a group has to come from what the host kept of the attachment.
- **Open: the window does not count an attachment.** `wire_size` is the frame's.
- **Open: nothing binds an attachment to its group.** The group key commits the descriptor only. A host that needs the bond puts the group's root under the attachment's signature, or checks the attachment against the decoded body.
- **Open: a group key without the slot has no time in it.** A body sent again in a later slot is the same group, and a tombstone of it refuses it until the tombstone goes.

## Several chunk topics in one node

Added 2026-11-26, for a client that segments more than the payload (Silver: the envelope and the signed aggregate). Before it such a client ran a node a topic, each with its own tables, timers and send window.

- **The type is the topic's.** `TopicCatalogs` holds a `PayloadCatalog` a type, type `i` at place `i`; `PayloadCodec::of` and `topic_join` make a topic's codec and JOIN. The single-type constructors are the case of one, and the payload's vectors are unchanged.
- **A topic can be left unrun** (`PayloadCatalog::joined`, 2026-12-04). Off, the type keeps its place and its id in `TopicCatalogs` and is not among `joined_types()`: no JOIN of it is written and nothing of it is taken. For Silver's `seacast_payloads = false`: envelopes go whole on gossipsub and the aggregates alone are the node's, which is the lab's WOOF arm (`SEACAST_PAYLOADS=false` with `SEACAST_WOOF=true`). Checked in Silver's handler test `payloads_off_go_whole`; the single `PayloadCatalog` does not read the flag. **Not checked:** a lab run, and a peer that runs the type against a node that does not.
- **An entry that names no topic is typed by lookup.** The readers of `control` still return the payload's type; the host sets the type from the topic (IHAVE) or from the group on record (IWANT, IDONTWANT) before it hands the entry to `Inbound`.
- **Open: nothing here tests two topics end to end.** `a_topic_gives_its_type` covers the codec and the ids. The two-node test of both kinds under loss is in the client (`two_kinds_cross_in_one_node` in Silver's adapter); `tests/nodes.rs` runs one topic.
- **Open: one send window for all topics of a peer.** The types now share `SendQueues` and its window, where two nodes had one each. Whether a large body of one type delays the other's chunks has not been measured.

## The specification's v0.12.0 to v0.13.0-rc.1 changes

No rule changed. The pseudo-code of `seacast-lite.md` and `seacast-bindings.md` is the same at both versions, and `seacast.md`'s differs by the two items marked below. Applied 2026-11-26, with the restructure that followed the release candidate (reasons moved to `seacast-rationale.md` and `seacast-lite-rationale.md`, BCP 14 key words):

- **Heartbeat gossip goes to `joined_peers()`** (`seacast.md` §3, defined in v0.13.0-rc.1): the links of a type the node runs, where it went to any peer whose JOIN was recorded. The two differ only while our JOIN to the peer is owed to a full queue. Covered by `heartbeat_gossip_goes_to_links_only` in `crates/seacast-core/tests/limits.rs`.
- **`propose_colour` removed** (`seacast.md` §1.4, §4.1; pseudo-code change): nothing called it.
- **`on_header_validated`'s order** (`seacast.md` §4.2; pseudo-code change): no change here, `on_groups_authenticated` walks the host's slice in order.
- **A sample's hunt ends when it arrives** (`seacast.md` §4.10, prose): no change here, `ask_sample` returns for an index held.
- **Citations renamed** to `seacast.md`, `seacast-lite.md` and `seacast-bindings.md` throughout, which the v0.12.0 entry below recorded but had not done. Section numbers are unchanged.

Open:

- **Whether the normal lane's control should bypass the window** is now listed as open in `seacast-lite.md` §7.1. Nothing done.
- **The moved prose was not read line by line.** "No rule changed" rests on the pseudo-code, the settings tables and the commit messages.
- **A client's aggregate chunks carry other bytes where the payload's frame has `beacon_block_root`.** Silver's adapter writes `committee_bits` and `aggregation_bits` there, to tell a group whose votes one held already has before its chunks are taken. The core and `PayloadCodec` treat those 32 bytes as opaque, so nothing changes here, but `Chunk::beacon_block_root` in `seacast-gossipsub` no longer names every use, and the specification has no such frame.

## The specification's v0.10.11 to v0.12.0 changes

Applied 2026-11-23:

- **Asks outside what the node serves (`seacast.md` §4.5 `outside`, `drop_outside`):** ignored without penalty once `authenticable(g)` is true; asks arriving before the gate are swept in `on_groups_authenticated`. `PenaltyReason::AskOutsideOfferOrInterest` was removed.
- **Routed requests and `FORWARD_LIMIT` (`seacast.md` §4.5):** routed asks outside our interest add no `want_p` bit and are kept in `standing` only when `route_want` passes them on; `forwarded` is keyed by `(NodeId, TypeId)` and increments only when `enqueue` succeeds.
- **WANT bounds and deduplication (`seacast.md` §4.5):** indices bounded by `TypeParams::max_indices` (`MAX_INDICES`) before open and swept by `drop_wants_beyond`; unknown groups in WANTs tracked in `wanted_groups` separately from `named`, a place lasting `GROUP_TTL` from the group's first naming and freed with the asker's standing requests, route marks and interest bits (`release_wanted_groups`, at each heartbeat and before a group opens); duplicate asks/chunk IDs in one frame charged once; answers on our own written offers (`offered_to`, recorded in `next_to_send`) and claim probes are exempt from `max_served_per_heartbeat`.
- **Chunks and holdings on unjoined links (`seacast.md` §2, §4.2, §4.3):** accepted for any type the node runs; `claim_all` on an unjoined link does not enter `claims` and ties on an unjoined link do not become offers.
- **Per-type `MAX_RELATIONS` (`TypeParams::max_relations`, `relation_room`):** counts `(family, colour)` pairs across `push_in`, `push_out`, `grafted_in`, `grafted_out`, backoffs not run out and our GRAFTs and PRUNEs still owed; GRAFTs for new pairs at the limit are ignored without answer. `NodeConfig::max_relations_per_link` is removed. `relation_room` walks the relation keys of the type, not their peers; past a bound taken from the tables' lengths it also walks `grafted_in`, `grafted_out` and `backoff`, which hold every link's entries. It runs at each GRAFT received and for each candidate of our own GRAFTs, not on the chunk path.
- **A holding that repeats a bit frees the room of a copy written since** (`seacast.md` §4.3, v0.10.12).
- **Source `publish` answers standing requests (`seacast.md` §4.7).**
- **`SAMPLE_OUTSTANDING` moved from `TypeParams` to `NodeConfig` (`seacast.md` §4.10, v0.11.1).**
- **Spec filenames updated to `seacast.md`, `seacast-lite.md` and `seacast-bindings.md` (v0.12.0).**

## The specification's v0.10.4 to v0.10.11 changes

Applied 2026-11-22:

- **`on_validated` and `forward` skip axes where the index is already `Received`** (`seacast.md` §4.2, §4.4, v0.10.6), while still forwarding an index held only as `Rebuilt`. Covered by `a_second_id_for_a_received_index_is_not_forwarded` in `crates/seacast-core/tests/limits.rs`.
- **The window's waiter line skips writers mid-write** (`RuntimeEnv::is_writing`, `SeacastNode::write_waits`, `seacast.md` §4.11, v0.10.7 and v0.10.9). `RuntimeEnv::is_writing` defaults to `false`, and the simulator does not model mid-write backpressure. Covered by `the_window_line_skips_a_writer_mid_write` in `crates/seacast-core/tests/limits.rs`.
- **The Waggle, libp2p stream, partial-messages and draft native QUIC bindings are not implemented**, and cell header form (c) has no wire kind defined in the specification.

## The specification's v0.10.2 to v0.10.4 changes

Applied 2026-11-18, the README's first departure lists them. Open:

- **The standalone binding's encoding (`seacast-codec::wire`) was removed 2026-11-23** for the gossipsub binding (below). The node still marks the first unsolicited push of a group on a link (`QueueEntry::first_of_group`) and tells `wire_size`; no type sends anything with it.
- **The chunk id's content is built on the data's leaf** (decided, after the binding's hash of the body cost each chunk a second pass over its data). `sha256(leaf || the frame before the data)` binds every byte level 1 reads, so ids stay unforgeable; a hash of the data alone would let a copy with the right data and a wrong proof, rejected and marked seen, shut out the honest one. The codec benchmark's `decode_and_reencode` is back near its former time.
- **`SegmentedCodec::check_proof` trusts a nonzero `memo` as the data's leaf.** `identify` computes it from the bytes; a host that sets `memo` otherwise must set the leaf.
- **The group carries its type** (`GroupId::type_id`), as the binding's does. `Policy::type_of_group`, the separate types of `Have`, `Want` and `ChunkMsg`, and the type a peer named a group with went; the trait methods that take a group, and `DecodeJob`, no longer take a type beside it.
- **Hashing the wider `GroupId` moved the simulator's Sampling p99.** With the group hashed by its key alone the summary is byte-identical to before, so the binding's other changes left it as it was; the shift is `fxhash`'s order over the wider key.
- **The simulator's groups keep their former keys at index 0**, a column's not its block root and column. A cell is carried with its column's group and id on either axis, as the binding's id is.
- **`Evidence` stays in the node's message types** and `RuntimeEnv::publish_evidence` remains; the wire sends none, as the binding reserves its kind.
- **The IHAVE limits keep their defaults, 128 frames and 2048 asks a heartbeat**, under the specification's reference values (4096 and 5000). Decided; the values are each node's own.
- **The simulator's Rows setting moved with `note_push` across axes**: one eager copy and seven repair copies fewer, the same latencies. No other change moved the summary; at the default `SOURCE_OFFERS` the source is as before.
- **The new rules are tested with scripted peers only** (`crates/seacast-core/tests/limits.rs`): the simulator reaches no dropped group, pull-only source, refused or unwritten probe, departed claimant or probe kept while decoding.
- **`drop_beyond` takes the indices from the offers.** Every ask, try and promise is of an offered index, so they are covered; a tie past the count goes at its release instead, which comes before the group can open.
- **`serve_waiting_probe` does not hold to the heartbeat's serving budget**, as the draft's does not; `serve_standing` here does.

## The specification's v0.10 changes

`informed-diffusion-spec` moved from v0.8 to v0.10.1 (2026-11-15). The README's first departure lists what is applied and what is not. Open on what is applied:

- **`probe_answers` shares `max_groups` as its capacity** and has no limit test of its own: an asker can add one entry per group it probes, which the per-peer limit on groups bounds.
- **The simulator's row setting now starts its asks after one second** (`START_DELAY`, decided in §6.3), so its latencies are a second longer than in earlier summaries.

- **The relation upkeep is not run by the simulator**, which writes its relations into the sets at setup. The answered GRAFT, the backoff and the owed messages are covered by one test in `crates/seacast-core/tests/limits.rs`, with one peer; two nodes grafting each other have not been run against each other.
- **`SendQueues` owes at most `max_queue_entries_per_peer` relation messages a peer**, and drops the newest beyond that.
- **`PRUNE_BACKOFF` defaults to 12 seconds and `FORWARD_LIMIT` to 1.** The draft states both by their bounds; each node's value is its own, so neither is a departure. The 12 seconds have not been checked against the backoff's upper bound (how long a node may stay below its floor once its candidates have refused).
- **`plan_refused` holds a source's refused pushes** until their group expires, sized by `max_stored_chunks`. Full, a refused push is offered a second time at its acknowledgement.

Open on the floors, the sampler and the rest of §4.1:

- **`link_deficits` is called by nothing here.** The simulator opens no links. It is covered by one test in `crates/seacast-core/tests/limits.rs`. Silver's host is to poll it and to subtract the links it has opened that are not joined yet.
- **`reset_period` is called by nothing here.** The simulator runs one block. Silver's host is to call it at the slot boundary.
- **`NodeConfig::order_key` defaults to zero.** The host must draw it. Ordering beyond an ask's offer list uses HMAC-SHA-256 (`crates/seacast-core/src/hmac.rs`). Nothing on the wire carries it.
- **The keyed order of the announcers has no test.**
- **The symmetric relation is covered by one test with scripted peers.** No simulator setting uses a symmetric type.
- **The sampler's second phase, its peer of high custody and its limit in flight are covered by one test.** The simulator's sampling setting reaches the first phase and routed requests of one step; `ROUTE_HOPS` above one has not been run.
- **The simulator's sampling setting scopes "one sample per peer" by block** (`Domain::sample_scope`), and its interest check now counts pushes only: an answer to a forwarder's own WANT is outside its interest by design (§4.5).
- **`sampled_from` and `held_samples` share `max_asks` as their capacity, `samples_in_flight` shares `max_groups`, `forwarded` `max_peers`.** They hold the node's own asks, except `forwarded`, which a peer fills with one entry. Full, a sample is reported unreachable.
- **A set of peers is named, not copied.** `PeerSet` says how a set is read from the node's bitmasks (`links`, `in_pushers`, `out_pushees`, `suppression_scope`, `source_pool`, a chunk's standing requests, a group's claimants). `SeacastNode::walk` and `for_each` read it a word at a time and hand the node to a closure for each peer; `peers_of`, `count` and `in_set` read it without one. A change the closure makes to the set it walks counts for the words not yet read: no loop body does that today.
- **Where a set is ordered or sampled it is written to a scratch list in the node**, with room for every peer (`peer_scratch`, `shuffle_scratch`, `push_scratch`): `choose_push`, the heartbeat's gossip sample, the repair shuffles, and the pruning of a symmetric relation. The list is taken out of the node while in use and must be put back: a path that returns without it leaves the scratch empty, and the next use then keeps no peer.
- **One peer is picked by two passes**, a count and a walk to the peer drawn (`choose_one`): the same draw as `RngSource::choice` over the list, which is not made. The announcer to ask is picked in one pass by its rank (`pick_announcer`).
- **Lists of a fixed length that remain:**
  - `Policy::repair_to` returns a list of 64: a host's own choice of repair targets is cut there.
  - A source's plan keeps `MAX_PLAN_TARGETS` (8) targets a chunk, and an ask's offer list `max_offers_per_ask`: both bound by design, not by the peers.
- **`choose_push` orders its candidates with an unstable sort over a total key**, where it sorted twice with a stable sort. The stable sort allocates past a short length, which the allocation test did not reach.
- **A claimant to probe is drawn in peer id order**, not in the order the claims came. The simulator's summary did not move.
- **Peer lists are now in peer id order**, not the order of connection. The simulator connects in id order, so its summary did not move; a host that connects in another order draws its targets from lists in another order.
- **Walks over the peers that remain**, none on the chunk path: `maintain_relations` (the relations held one way), `repair_candidates`, the heartbeat's choice of gossip targets, `disconnect_peer` (a pass over each table) and group expiry.
- **`CapacityConfig::max_relation_keys` bounds the keys (type, family, colour) with a relation, a direction, not the relations.** Each key holds a bitmask of `max_peers` bits. The relations of one link are bounded by `MAX_RELATIONS` (`TypeParams::max_relations`).
- **A group's offers and holdings need a row in the pair table's index**, sized `max_groups + max_peers * max_pending_groups` rows and at most `max_pairs`. Past that an offer or a holding of a new group is not kept, as with a full pair table.
- **The writer still scans its own queue**: `choose_normal_index` reads the normal lane up to three times a write, with a `holders` lookup a chunk.
- **`family_word` reads a row a colour**: a type of many colours costs that many lookups a word of the bitmask, a chunk. Not measured.
- **The slab holds the state keyed by the peer alone or by peer and type** (`Peer`), and the send queue has a slab of its own in `SendQueues`. The tables keyed by peer and something unbounded per peer are still global maps: the relations (`push_*`, `grafted_*`, `backoff`), `pairs`, `tied`, `named`, `serve_count`, `unwanted`, `probe_answers`, `plan_refused`, `sampled_from`, `rsample_asked`, `sends.sent`. Moving them into the slot changes their capacity from one shared budget to the worst case of every peer, and makes the reads across peers (`forward` over a family's relations) a walk over the slots. Not measured either way.
- **A connection past `max_peers` is no longer refused by the node.** A peer id out of range panics; the host admits connections.
- **`forwarded` is keyed by `NodeId` with capacity `max_peers`.** Nodes that connect, route one request and leave fill it within a period; routed requests of a node without a count are then refused until `reset_period`.
- **`tried` and `promises` (`AskPeers`) are one flat map each, by ask and peer,** with a bitmask of peers an ask so that an arriving chunk closes its records without a scan. Each is bounded twice: `max_ask_peers` records in the node and `max_asks_per_peer` for one peer. Open points:
  - **The bound per peer delays a pull from one announcer.** An offer of more chunks than the bound makes that many asks; the rest wait for the heartbeat, which retries them while the peer's records are still open. The default bound is one group's indices (`MAX_BITMAP_BITS`), so a pull of one whole group from one announcer is not cut; asks of several groups open at one peer can be. The specification's own limit, `MAX_IHAVE_LENGTH`, counts asks per heartbeat and is above the default bound. The simulator's settings do not reach either bound, so this delay is not measured.
  - **A probe that cannot record its promise is not sent** and the decode is not deferred.
  - **Closing a connection scans the two maps** if the peer has a record. A group's end scans them always, and its completion or drop too.
  - **A refused record is not logged or counted.** The core has no log.
- **`kept_parks` is bounded by `max_kept_parks`.** Full, a park is not kept and the node's next connection starts without it. Entries past their end go at the next connect or disconnect, and with their group.
- **A chunk whose verdict comes after its connection closed is dropped unseen**, also when the verdict is `Accept`: the proof check is spent and the chunk must come again. Chunks of a closed connection still in `unverified` are handed to the host all the same. Both could be avoided by taking the chunk with no sender.
- **`PromiseDue` and `WindowTimeout` carry a plain `PeerId`.** Their `at_bits` is the guard: a closed connection's entry is gone, and the next connection's has another time. Two connections of one peer id that make the same ask at the same clock reading are not told apart.
- **A forwarder's WANT for a routed request starts no timer.** If the next hop never answers, the standing request it kept for the asker goes with the group.
- **`TimerEvent::Resample` changed shape**: one index, an optional peer and the phase. A host only passes it back.

## Level 2 hashing

- **Four leaves at a time on SHA-NI matched the 16-lane AVX-512 kernel on full batches** on the one machine tried (Zen 5), so `sha256/x16.rs` could go there. Not measured on an Intel core, where the SHA-NI rounds may not overlap as well; the 16-lane kernel stays until it is.
- **`ChunkMsg::memo` is 32 bytes a chunk the node holds**, in every table of chunks. Memory has not been measured with it.
- **A chunk whose `memo` is zero is hashed at level 2**: one a host passed through neither `identify` nor `SegmentedCodec::check_proof`. A publisher's own carry their leaf's digest from `build_chunks`, which hashes each leaf a second time after `build_group` built the tree.
- **`decode_and_reencode` takes the digest of the K chunks it decodes from only.** A parity chunk given beyond those is computed again and hashed, as the specification's re-encode does, so that every node gives the same verdict. `complete_in_place` does not: it leaves a chunk that is there as it is, so a group whose committed parity is not the code's passes at a node that holds all the data. That was so before the digests were reused.
- **A slot that changes after its level 1 is not detected by level 2**, since its digest is not recomputed. Before, the full rehash caught it.

## Small cleanups

- `projected`, `valid_have`, `tie` and `interest_satisfied` keep an unused `_catalog` parameter.
- `tied` and `tied_bits` appear to hold the same thing since ties became keyed by group; check and merge.
- `tied_to_root` keeps the specification's name though the core has no root.
- `SendQueues`' methods are still `pub`, as when a host kept the queues. Only `connect`, `disconnect` and the queue's state need to be seen outside `seacast-core`, the last by the tests.
- `build_chunks` copies each data segment into a frame with its header and proof: one extra copy of the body at the publisher. The benchmark does not cover it.

## Tests and simulator

- The simulator's domain returns no deadline (it has no slots), so deadlines are covered only by `a_deadline_ends_a_group_and_bounds_its_tombstone` in `crates/seacast-core/tests/limits.rs`.
- The host in `crates/seacast-sim/tests/payload.rs` has a slot in its context and could return a slot-boundary deadline; it returns none.

## Specification

- Every departure is listed in the README, "Where this differs from the specification", in the change that makes it. A host's own departures (its object types, what its contexts hold) are the host's to list.
- The departures listed in the README have not been written into `informed-diffusion-spec`. The spec repository is unchanged.
- That list was built from the changes made here, each checked by searching the spec for the rule in question. A full audit of the core against both protocol files has not been done, so older departures may be missing.
- "Serving" in that list: the ask-legitimacy check was compared with the `on_want` pseudocode only. The spec's prose may already state the condition, in which case it is an enforcement and not a departure.

## The gossipsub binding

Added 2026-11-23: `crates/seacast-gossipsub` (`seacast-bindings.md` §4), for integration into Silver and rust-libp2p. Open:

- **One client adapter, in Silver, not merged** (2026-11-24): `crates/gossip/src/handler/seacast` on the branch `seacast-gossip` of `pq-silver`, behind its `seacast` feature. Its tests run two handlers over real gossipsub frames with timers and loss. It takes the first two groups it sees in a slot as authentic, as Prysm's interim authority does, since a chunk names no block. Here, `crates/seacast-gossipsub/tests/nodes.rs` still runs `PayloadCatalog` over a plain struct in place of gossipsub's `RPC` and fires no timer.
- **A frame kept in two parts** (`ChunkBytes::tail`, 2026-11-24) is read by `PayloadCodec` and by level 2 only. `SegmentedCodec` and the frame-level functions of `seacast-codec` take a whole frame. `PayloadCatalog` is generic over its codec, so a host that keeps a group's chunks in place gives its own `decode` (over `complete_in_place`).
- **A sender's chunks of a group not yet authenticated are kept up to a limit.** Seen from the adapter when its domain still deferred a group until its block (it no longer defers): a receiver whose block arrived after an uncoded group's chunks (more of them than the limit) kept the first of them, and did not get the rest from the source that had pushed them all, within the seconds the test ran. Not investigated: whether repair gets them later, or from another peer.
- **One test vector from another implementation, for the payload's chunk only** (2026-11-24, made again 2026-11-25): `crates/seacast-gossipsub/tests/prysm_segments.txt`, a coded group of six segments from Prysm's `seacast-devnet` at `958496b95c`, whose chunk is the specification's `Chunk`, made with `segments.Build`, `segments.WithContext` and `p2p.MsgID`. Every chunk names slot 9 and the block root `0xb1` x 32. It covers the frame, the group id, the group key, the message id, the proofs and the Reed-Solomon parity. `prysm_plain_segments.txt` is the same body as a plain group with snappy, cut at 1000 bytes. No vector covers the control strings. The two implementations' snappy encoders may write different bytes for one body, so a publisher's descriptor is not compared, only read. The specification notes that its research harness writes a WANT's index big-endian; here it is little-endian, as the text and Prysm have it.
- **The payload's frame is `seacast-lite.md`'s again** (local branch `spec-chunk`, 2026-11-25): the frame, `group_key` and the context `slot | beacon_block_root` are as at `dac6b00`, for a Prysm that moved to the specification's `Chunk`. The rest of the parity commit stays: a plain group cut from the compressed body (`encoding = 1` with `version = 1`) and a frame read in two parts (`split_parts`). `tests/prysm.rs` reads vectors of this frame from Prysm at `958496b95c`.
- **The content id costs a second pass over a chunk's bytes**, beside the data's leaf digest, on receive and at publish. Not measured: the codec benchmark has no case for it.
- **The mesh is the host's** (`TypeParams::host_relations`, `relation_added`, `relation_removed`), decided 2026-11-23. The host must tell the node of every change, a PRUNE it sends or receives included; nothing checks the two agree. `link_deficits` still reports floors for such a type.
- **Unsubscribing** is `SeacastNode::on_leave` (2026-11-23). It ends the link and the relations of the type; what the peer told of the type's groups (holdings, offers, standing WANTs) stays until the groups end.
- **The sampler's rules** (`seacast-bindings.md` §6) and **cell groups** are not implemented on this binding.
- **`ChunkLayout`** (the two-step level 1 of a stream reader) has no user left but its tests.

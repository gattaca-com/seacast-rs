# `seacast-rs`

A Rust implementation of **SEACAST**: chunked, erasure-coded diffusion of large objects (the execution payload, data columns, rows) between peers. It follows `seacast.md` and the rules that document carries over from `seacast-lite.md`, from [Csaba Kiraly](https://www.github.com/cskiraly)'s `informed-diffusion-spec`  [repository](https://github.com/cskiraly/informed-diffusion-spec).

The protocol logic is a single-threaded state machine with no I/O. A host supplies the transport, the clock, the buffers and the domain's checks.

## Where this differs from the specification

This implements `seacast.md` of v0.13.0-rc.1, with the rules it carries over from `seacast-lite.md`, the gossipsub binding of `seacast-bindings.md` (§4) for the payload, in `seacast-gossipsub`, and its Waggle binding (§3), in `seacast-waggle`. The specification's later move of its reasons to `seacast-rationale.md` and `seacast-lite-rationale.md` changes no rule and no section number. It differs from them as follows. `seacast.md` §0 binds the definitions and what each message means, and leaves a node's scheduling and its release of a group as source to the node (§4.7, §4.9, §4.11 to §4.13): an item below that is in those parts only, such as the gathered offers at `SOURCE_OFFERS = PUBLISH` or the length the window counts for a chunk, is a choice the specification permits.

- **The gossipsub binding is implemented for the payload, and without gossipsub's protobuf.** `seacast-gossipsub` has the control strings, the payload's chunk, group key and message id, and the hand-over of a received `RPC` in parts. A client's gossipsub reads and writes the `RPC` itself. The Waggle binding is in `seacast-waggle` (below). The libp2p stream, partial-messages and native QUIC bindings are not implemented.
- **The Waggle binding carries a chunk's attachment in `piecesMetadata`, and reads no cell.** `seacast-bindings.md` §3 makes a chunk's `piecesMetadata` its kind byte alone. Here the kind byte is followed by what the sender attaches to that chunk, as a type of `Layout::Attached` carries beside its frame on gossipsub: a host's aggregate puts its claim there for a peer not yet told it, and nothing after. The cell kind (`0x07`) is skipped as unknown. A bitmap is read up to the specification's 1 024 bytes, and a set bit past the core's `MAX_HAVE_BYTES` is a violation, where the specification ignores a WANT's index past a group's count. The object types on the wire are the specification's (`seacast-bindings.md` §1.2) through `WireTypes`, which maps a host's own numbering: a host whose aggregates are its type 1 sends them as 3. Each message is its own `ObjectPieces`. The binding leaves the streams to the host (`FrameOut::control`, `FrameOut::chunk`): a host may put a type's messages without pieces on a control topic of its own, the urgent lane of §3, or every message on the type's one topic, and every node of a network does the same. The strings and ids of cell groups are open in the specification, and the sampler's rules on gossipsub's wires (`seacast-bindings.md` §6) are not implemented: no chunk is admitted on a topic the host has not subscribed to.
- **A variant of the Waggle binding carries HAVE and WANT as the metadata of EIP-8529 (WOOF), which the specification does not have.** `seacast-woof` reads and writes a message that names an object as that EIP does: `objectID` is the host's (for an aggregate, the 48-byte `AggregateID`), `piecesMetadata` is empty or a `ProofChunkMetadata`, two vectors of 64 bits whose `have` is the node's HAVE and whose `request` is its WANT, and `pieces` is the host's (for an aggregate, the Snappy block of one `AggregatePiece`). The wire has no JOIN, GRAFT or PRUNE: a peer's stream of the topic, which opens with its `TopicSubscription`, is its JOIN and its GRAFT, and the stream's end is its leaving. The type's relations are therefore the host's (`RelationParams::host_relations`): the host calls `on_join` and `relation_added` when a peer's subscription is read and `on_leave` when its stream ends, and opens its own stream where the node writes its JOIN. Every peer on the topic is then in the type's one relation, and the floors, caps and colours of `seacast.md` §4.1 do not apply. An offer and a holding are both a `have`, and a `have` read is handed to the node as both; `claim_all` is written as every chunk, a `have` of every chunk reads as `complete`, and a WANT's `standing`, `hops` and `probe` are not carried. A group on this wire has at most 64 indices. The object ID, the piece, the chunking and its proof are the host's codec, and the host keeps what the wire needs and the node does not hold: the ID of a group, the `have` it told each peer (a peer rejects one that drops a chunk) and which peers hold the object's header. The header is what authenticates the group: the host hands it to its application at the group's first chunk and answers `Defer` until the application's word (`on_groups_authenticated`). The EIP's own dissemination rules (two peers pushed, one request a peer and aggregate) are not the binding's: the node's rules run over its messages.
- **A host may run several chunk topics in one node, a type each** (`TopicCatalogs`, `PayloadCodec::of`, `topic_join`, `topic_group`, `chunk_id_on`). A topic with `PayloadCatalog::joined` off keeps its id and is not run. The specification has one segmented topic, the payload's. The wire is unchanged: it names a group by its key alone. A chunk, an IHAVE and a subscription name their topic, which gives the type; an IWANT and an IDONTWANT entry name none, so the host sets on what the readers return the type of the group it has on record with the key, and an entry of no such group is not the node's. A key under two types is two groups. `RpcOut::ihave` is told the type, for the topic of the IHAVE it writes.
- **A topic may have a frame with no context, and an attachment beside it** (`Layout::Attached`, `PayloadCodec::with_layout`, `attach`, `split_attached`). The specification's `Chunk` begins with `slot | beacon_block_root`, which is the payload's. For a body that is no payload the frame is `Chunk` without those two fields, and its group key is `sha256(0x03 || group_id)`, the descriptor's alone, so a body is one group whenever it is sent. What the body's domain reads is the host's to define and travels as an attachment: `uint16 length | attachment` before the frame on the wire. It is not part of the chunk, so the chunk's id, the frame a node keeps and the frames it rebuilds are the same with or without it, and a host may send it with a chunk to one peer and leave it out to another. The payload's frame and ids are unchanged.
- **The settings of dissemination are a type's, and every type has its own heartbeat** (`TypeParams`). In the specification the push degrees, windows, lifetimes and limits of `seacast-lite.md` §8.3 are the node's, and only the relation's values and a few others are a type's (`seacast.md` §6.3). Here every setting that says how an object is pushed, offered, asked for, served and kept is its type's, so one node may run types that differ in all of them: `R` and `R_FAST`, `SOURCE_OFFERS`, `IWANT_WINDOW`, `RETRY_SLACK`, `PARK_TTL`, `OFFER_TTL`, `GROUP_TTL`, the tombstone's time, `HAVE_TTL`, `PUSH_TTL`, `GUARD_GRACE`, `FAN_IN`, `GOSSIP_RETRANSMISSION`, `D_LAZY`, `GOSSIP_FACTOR`, `MAX_IHAVE_MESSAGES`, `MAX_IHAVE_LENGTH`, `SERVE_BUDGET`, `MERGE_HOLDINGS`, `HEARTBEAT`, and the options below that are a type's. The node keeps what is its own (`NodeConfig`): its uplink and what is drawn from it, the congestion window, the order of its writes, the cards, and the bounds that size its tables. A type's heartbeat has the type's period. The host arms one timer: each `TimerEvent::Heartbeat` is a beat, the heartbeat of the types next due, and `SeacastNode::heartbeat_delay` gives the time from it to the next beat. A period is counted in beats, to the nanosecond, and is not read from the clock, so a beat the host delivers late delays what follows, as one heartbeat armed after another does. At a type's heartbeat its counts by peer start again (a peer's offers, the asks made of them, the ids it does not want and the chunks it is served are counted by type), its asks held back are retried, its holdings, pushes, named groups and gossip history grow one heartbeat older, its relations are kept up and its chunks are gossiped. What lives a time in seconds (a group, a tombstone, an offer, an ask's window, a park, a backoff) ends at the first beat past it, whichever type's beat that is. The gossip of a beat goes to one sample of `joined_peers()`, as wide as the widest of the gossiped types asks: a type's groups go to as many of the sample's first peers as that type asks, and the sends are paced in the shortest heartbeat of those types. An RPC counts toward a type's `MAX_IHAVE_MESSAGES` once for each run of that type's offers in it. With the same values for every type, which is the default, none of this differs from the specification's node.
- **A node may follow what its host tells of its links** (`TypeParams::set_link_adaptive`, `SeacastNode::set_link_slow`). The specification treats every link alike. A host that can tell that a peer is behind on what it is sent marks the link slow, and the node then does three things, each a choice of scheduling that leaves the meaning of the messages alone. It pushes a chunk to the peers on links not slow before any on a slow one, to up to `r_fast` of them and never fewer than `r` peers in all: an offer saves nothing on a link that keeps up. A source does the same with what it publishes, where the specification has a source push to `R` and never the fast class's degree (`seacast-lite.md` §5.1). Such a source also takes every link of the type as a candidate for its pushes, at any uplink, where the specification stripes only from `STRIPE_UPLINK` (card 13): the chunks are dealt over the links that keep up, and a slow link is pushed to only when those cannot fill `r`. It pushes a peer on a slow link no more of a coded group than a share of `N` (`slow_push_pct`, 100 by default, which is no bound), counting what that peer holds and has been pushed, and offers it the rest. It may bound the pushes to a peer on a link that keeps up in the same way (`fast_push_pct`, 100 by default, which is no bound): at 50 such a peer is pushed the `K` chunks it needs to decode, and the chunks past them go to the peers not yet full, so a node with one link that keeps up deals the rest of a group over its slow links and does not send all `N` down the one. It offers a peer on a slow link no more of a coded group than that peer lacks to a share of `N` (`slow_offer_pct`, 50 by default, which is `K` for a group with as much parity as data), counting what the peer holds and what it has been pushed, sent and offered, so the peer does not ask it for the whole coded set. And of a peer on a slow link it asks for no more chunks than it lacks to a share of `N` itself (`slow_ask_pct`, 50 by default), where the specification asks for every offered index it does not hold (`seacast-lite.md` §6.1): the rest it computes at level 2, and an index left out is asked for when one asked for does not come, at the heartbeat's retry. The group's threshold is in a chunk's header and in no offer: before the first chunk of a group the share is of what the peer offers. A group that is not coded, and a node that does not decode at `K`, ask as the specification does. Each of the three mechanisms can apply its rules independently. The default disables all three, and the host can enable them together with `set_link_adaptive`.
- **An incoming offer is also recorded in the peer's holdings (`peer_has`).** The specification records only holdings (`Have` with `offer = false`) in `peer_has` (`seacast.md` §4.3). Here a non-empty admitted offer merges its bits into `peer_has` as a holding without `claim_all` or `complete`, keeping any existing bits and flags, updating `holders`, releasing the send window and acknowledging origin copies. Outbound offers, pushes and write-time cancellation then omit indices the peer has already offered to us.
- **An offer may carry every index this node holds of the group** (`AvailabilityParams::full_offers`). The specification subtracts what the peer holds and was pushed from every offer (`seacast.md` §4.4). With `full_offers` enabled, `announce` and `with_owed` send every index this node holds (`Mine`) without subtracting the peer's holdings or pushes, and suppress the offer only when the peer is known to hold every index of the group (`complete` or all `0..N` in `peer_has`). With paced announcements, eligibility uses the chunks the node can serve and the offer contains all servable indices. Off by default; enabled in `TypeParams::woof` (disabled in `TypeParams::woof_pull_only`).
- **A type can pace announcements to joined peers** (`AvailabilityParams::announce_peers_per_tick` and `announce_interval`). Paced types replace immediate holdings, offers and heartbeat gossip with batches per group. The first batch runs on a timer due immediately and starts at a randomly chosen eligible peer for the group. Subsequent batches advance a cursor through the live links in peer ID order and wrap around. A peer is eligible when it appears to lack a servable chunk it is interested in and that was absent from the cumulative HAVE handed to its writer. A verified incoming chunk counts as a holding of its sender. New servable chunks can make previously selected peers eligible again without resetting the cursor or advancing the timer. A writer that misses its batch can be selected again. A nonpositive or nonfinite interval or zero cap disables pacing. This scheduling and peer cap are departures from the SEACAST specification and are enabled by both WOOF presets. Both presets can skip a peer that holds every local chunk of a partial aggregate. The WOOF draft reserves that exception for peers known to hold the full aggregate.
- **A host may bound how many peers are offered a chunk** (`AvailabilityParams::offer_peers`). The specification offers a forwarded chunk to every relation peer it is not pushed to (`seacast.md` §4.4), and a published group to every peer of its source pools (§4.7). With a bound, the node offers it to that many of them, a random sample when there are more. Heartbeat gossip and the offers of rebuilt chunks are not bounded. The default is no bound.
- **A host may bound what the node asks for on every link** (`PullParams::cap_asks`). The specification asks for every index offered that the node lacks (`seacast-lite.md` §6.1). With the option on, the bound a slow link has (`slow_ask_pct` of a coded group's `N`, counting what the node holds and has asked for) holds on every link, and also for a node that does not decode at `K` but whose interest any `K` chunks satisfy. An index left out is asked for at the heartbeat's retry when one asked for does not come. It is for a host whose peers hold different chunks of a group and answer every ask, where the asks past the need come back after the group is complete. Off by default.
- **Asks held back may be taken up as chunks arrive** (`PullParams::refill_asks`). The specification retries what a bound held back at the heartbeat. With the option on, each chunk that arrives also takes up one group of its type whose asks were held back, the chunk's own group before any other, once the chunk is held and its group's completion is checked. It is for a host that sets `ask_limit` or `max_asks_per_peer` low to pace its asks: the bound then follows the answers, and no ask waits a heartbeat for room that an answer has already freed. Off by default.
- **A type may stop its forwarders' pushes after a time** (`PushParams::push_phase`). The specification has a forwarder of an `EAGER` type push every chunk (`seacast.md` §4.4). With a phase set, a chunk is pushed as it is forwarded or rebuilt only within that many seconds of its group's first chunk, and offered after; at zero only the group's source pushes. The source is not bound by it. The default is no bound.
- **A type may bound the asks open of one peer for one group** (`PullParams::ask_limit`). The specification bounds a peer's asks over all groups (`seacast-lite.md` §8.2). With a limit, an index is asked of a peer only while fewer than that many of the group's are open there: an ask is open until its chunk comes from that peer, its window ends at a heartbeat, or it is made of another peer. A chunk that comes from another peer first leaves the place taken, since the peer asked still has the ask to serve; its copy, when it comes, frees the place and takes up the asks held back. An ask with no peer free waits as one over `max_asks_per_peer` does, and with `refill_asks` the next chunk of the group takes it up. A retry asks a peer with a place before one without. The default is no limit.
- **The rarest index may be asked for first** (`PullParams::rarest_asks`). The specification asks for an offer's indices in a random order (`seacast-lite.md` §6.1). With the option on, the indices the fewest peers announced come first, at an offer, when deferred `start_delay` offers wake up, and where a group's asks are taken up again, as far as the offer lists tell (`max_offers_per_ask`). Off by default.
- **A type may write each chunk to a peer at most once** (`TypeParams::send_once`). The specification serves an asked chunk even if it was already pushed to that peer. With `send_once` enabled, `filter_entry` drops any second write (pushed or served) whose index is already in `sent_to` for that peer and group. Off by default.
- **The WOOF preset uses a 250 ms relay push phase and 50 ms request delay.** The current EIP-8529 draft recommends zero for both timings. The preset uses host-managed relations (`host_relations = true`), two push targets (`r = 2`, `r_fast = 2`, `repair_budget = true`), projection fan-in of 1 (`fan_in = 1`), `send_once = true`, full-holding offers (`full_offers = true`), publish-time source offers (`SourceOffers::Publish`), announcements to at most six eligible peers per group every 50 ms, rarest-first asks with refill (`rarest_asks = true`, `refill_asks = true`), requests while authentication is pending (`request_before_authentication = true`), one outstanding request per peer and group (`ask_limit = 1`), and 100 ms of parking for a peer and group after a timeout (`park_ttl = 0.100`, `promise = ask_window`, each with the per-byte time added), `gossip_retransmission = 1`, and unbounded per-heartbeat offer and serve limits. Its base ask window is 500 ms plus 16 µs per byte of a chunk of the group (`ask_per_byte`), with the node's uplink scaling and retry slack still applied. The bytes are those of the largest frame the node holds of the group, which includes the host's framing of the chunk, and those of the type's largest chunk (`ask_bytes`) while it holds none: no message of the EIP gives a chunk's length before the chunk. A timer set before the first chunk came runs its full time. Push target selection uses the core's existing ordering. [EIP-8529 draft](https://raw.githubusercontent.com/ethereum/EIPs/refs/pull/12792/head/EIPS/eip-8529.md)
- **WOOF can run without pushes** (`TypeParams::woof_pull_only`). Source, relay and rebuilt pushes are disabled; the source offers its chunks at publish and serves requests. This preset sets both the relay push phase and the request delay to zero, and disables `full_offers`.
- **A group is asked for on an offer alone, unless its domain says otherwise** (`Domain::authenticable`, `PayloadHost::authenticable`). The specification asks for nothing of a group before it can be authenticated (`seacast.md` §4.2). Here the default answer is yes for every group: a node that holds no chunk of a group and is pushed none still asks for it, and the chunk that answers is authenticated as any other, or deferred until the domain's word. Without this a group whose every push misses a node stays unknown to it, since an offer carries nothing to authenticate. A domain that keeps the specification's rule implements the method, as the simulator's host does for the payload.
- **A type may push nothing** (`TypeParams::pull_only()`, `TypeParams::woof_pull_only()`, or clearing `PushParams::eager`). The specification has every node push eager types (`seacast.md` §4.4). A pull-only type pushes no chunk at publish, forward or rebuild, and offers each instead. Nothing tells its peers: they push to it as to any other.
- **The versions of the strings.** A holding and a WANT are written at version 4, an offer at version 1; the specification leaves open which version to write where every extra field has its default. A version 1 holding is read with `claim_all` and `complete` clear, where the specification reads them from a full bitmap. A version 1 `WantIndex` is read as a WANT with every extra field clear, which the specification leaves open.
- **The host keeps the mesh of a SEACAST topic.** With `RelationParams::host_relations` on, the node sends no GRAFT or PRUNE, ignores one received and runs no upkeep of relations: the client's gossipsub keeps the topic's mesh by its own rules and score, and tells the node of each change (`SeacastNode::relation_added`, `relation_removed`). The relation is then one colour, both ways. The floors, caps, colours and `MAX_RELATIONS` of `seacast.md` §4.1 do not apply to such a type; `relation_added` refuses only a peer that has not joined the type, or a relation the tables cannot keep.
- **A JOIN can be taken back** (`SeacastNode::on_leave`), which the specification has no message for: on gossipsub's wires a subscription is the JOIN, so an unsubscription ends the link for the type and its relations. Our own JOIN writes nothing on these wires: the host drops a `QueueEntry`'s `joins`, as its subscription has said it. What the peer told of the type's groups stays until they end.
- **A received `RPC` is handled in parts** (`SeacastNode::on_frame_part`, `seacast_gossipsub::Inbound`) where it holds more than one chunk or more than 16 of a message. The specification handles a frame's holdings after its asks, which the host keeps by putting the IDONTWANT entries last. An id asked twice in one frame is answered once only within a part; across parts the limit per id and peer (`gossip_retransmission`) holds.
- **An id a peer does not want is kept only for a group on record** (`SeacastNode::note_unwanted`), at most `max_unwanted_ids` per peer in a heartbeat of the group's type, and goes with its group. The specification keeps it with stock gossipsub's admission and lifetime.
- **A later chunk's block root is not shown to the domain.** The payload's group key binds the descriptor and the slot, not the block root (`seacast-lite.md` §1), and the node asks the domain once a group, with the first chunk's context. `seacast-lite.md` §3 looks up the installed block of every chunk. A host that must do so checks the root in its catalog's `check`.
- **Object types, their chunk layouts and what they belong to are the domain's.** The specification builds its object types into the protocol: the payload and the cell, their chunk layouts, and the block and slot they belong to. Here the core knows a chunk only by its type, group, index and an opaque frame. A type's chunk layout, its checks and how its groups are derived are its codec's (`TypeCodec`); what a group belongs to, whether it is authentic and when it ends are the domain's (`Domain`), and what the node takes part in is its policy's (`Policy`). This gives these differences:
  - **What a type sends with the first unsolicited chunk of a group on a link** is the type's: the node marks that write (`QueueEntry::first_of_group`, kept as a flag of the peer and group's pair record) and passes the mark to `TypeCodec::wire_size`, so the window counts it (`wire_size(p, entry)`). No type here sends anything with it. Where the pair record is gone, or the table is full, the next push is a first one again.
  - **The payload's formats are its codec's** (`seacast_gossipsub::PayloadCodec`), and are the specification's: the frame is the SSZ of `seacast-lite.md` §2's `Chunk` under design A, the group key `sha256(0x03 || group id || slot)`, the message id `group key || index || content id`, the content id the Altair message id over the topic and the frame. The node's id of the chunk is that id with the type and a zero group index, 59 bytes. The simulator's payload stays on the generic segmented codec below. `tests/prysm.rs` reads a coded group built by Prysm's code and rebuilds its frames byte for byte.
  - **The generic segmented codec** (`SegmentedCodec`) is not the specification's: its frame is `descriptor | context | proof | data`, its group key `sha256(0x03 || type || header id || context)` at index 0, and its id's content `sha256(leaf || descriptor || context || proof)`, `leaf` the digest of the data that level 1 checks the proof from, so the data is hashed once.
  - **Standalone types** are new: one chunk a group, no header and no proof, with the group's key `sha256(0x04 || type || frame)` and a level 1 that is that hash, index 0 and a length limit. The specification defines no type without a header.
  - **Level 1** is three steps where the specification has one `validate_chunk`: the codec's check of the chunk alone, the domain's answer on the group, then the proof. The domain is asked once a group and its answer is kept, so later chunks of an authentic group run only the codec's steps.
  - **The gate** is one call, `on_groups_authenticated`, where the specification has `on_block_installed` and `on_header_validated`.
  - **The live window** is a deadline the domain gives a group (`Domain::deadline`), a time on the host's clock, where the specification has the group's slot. A group and its deferred chunks go at the deadline at the latest, and its tombstone is kept until it. A group with no deadline has only the node's lifetimes: a deferred chunk goes `GROUP_TTL` after it arrived and a tombstone after `tombstone_ttl`.
  - **`FORWARD_LIMIT` is per period, not per slot.** The node has no slots. `SeacastNode::reset_period` starts a new period; a host with slots calls it at each slot boundary. The count is kept by `NodeId`, so connecting again does not reset it; the draft does not say. The counts are bounded by `max_peers`: with the table full, a request of a node without a count is not passed on. A host must therefore call `reset_period`.
  - **A stale tie is told by its sender's silence, not by a slot.** The draft drops a tie when the slot its sender's first copy named leaves the live window. Here a tie on a group with no state goes when its sender has not named the group for `group_ttl`.
  - **The scope of "one sample per peer" is the domain's.** The draft keys `sampled_from` by block. Here `Domain::sample_scope` maps a group to an opaque id, the group itself unless the domain says otherwise, and an entry lasts `group_ttl` from the ask.
  - **A peer of high custody is the policy's to tell** (`Policy::high_custody`): the base custody count is the domain's. The default knows only interest `ALL`.
- **The node opens no link: it reports what the floors are short of.** `keep_floor` and `keep_coverage` open links (§4.1). Here `SeacastNode::link_deficits` reports, per family, the links missing for the relation floor and for the floors `Policy::link_floors` states (repair, source, coverage), and the host opens them. A link counts once both JOINs are in and ours is queued, not from its opening, so the host subtracts the links it has opened and that are not joined yet. Which candidate to open, the draft's most families covered, is the host's.
- **Routing neighbours are not kept** (`ROUTE_FLOOR`, an option of the draft, off there). A routed request's step goes to a link with duty `FORWARD` drawn at random, as the specification does without them.
- **A custodian's alarm is not implemented** (`ALARM_WAIT`, with `ALARM_NEXT` and `ALARM_MAX`, an option of `seacast.md` §4.6 for networks without an honest supernode). A custodian that lacks a cell of a custody column sends no standing WANT for it to a row member.
- **The backoff after a PRUNE is kept only for a relation this node held or had asked for.** The specification records it for any PRUNE within `MAX_RELATIONS`; keeping it only for held or asked relations prevents a peer from filling `backoff` with unasked pairs.
- **At `SOURCE_OFFERS = PUBLISH` a source's offers are gathered, one a peer**, as `offer_at_publish` gathers a pull-only source's. The specification's `publish` sends one a chunk and peer; the bits offered are the same.
- **A claimant keeps at most `max_groups` probes while it decodes** (`probe_waiting`), the table shared by every asker. Full, a probe of a chunk not stored is dropped, as the draft did before it kept them, and the asker may judge an honest claimant.
- **Bitmaps are 1024 bits** (`BITMAP_WORDS` in `bitmap.rs`). `seacast-lite.md` allows 8192 indices in a plain group and a HAVE bitmap. 1024 chunks carry a 16 MiB body uncoded, which is past what consensus gossip lets one message be; a group or an index beyond it is refused. Every table, message and queue item that holds a bitmap grows with the constant, which is why it is not 8192.
- **A chunk whose compressed wire length is not set (`ChunkMsg::wire_len == 0`) counts its frame uncompressed in the window** (`chunk_wire_size`). `PayloadCodec::read_message` records the compressed length on receive, and a host that compresses a chunk once before sending may set `wire_len` so the window counts the compressed size. Gossipsub's protobuf around the message is not counted.
- **A connection's close acknowledges nothing.** The specification, in a rule added after v0.13.0-rc.1 (`764031b`, `seacast.md` §4.7), lets a node count a connection's close as the window's timeout of each copy still in flight on it, which acknowledges the chunk to its source. Here a close frees those copies' room in the window (`SendQueues::disconnect`) and acknowledges no chunk: only the window's own timeout does (`origin_acked`). The rule is a MAY.
- **A HAVE or WANT with a bitmap longer than the node's** (128 bytes) is ignored without penalty. The binding's bound is 1024 bytes.
- **Level 2 may run away from the node.** The specification's `decode_group` decodes in place. Here `RuntimeEnv::start_decode` hands the host the chunks to decode and `SeacastNode::on_decoded` takes the result, so the decode may run on another thread; the chunks are those held when the decode was started. `SeacastNode::decode_group` does both on the node's thread.
- **A duplicate may be settled by its head.** The specification's `on_chunk` takes a whole chunk. `SeacastNode::on_chunk_head` lets a host that checks the proof itself drop a copy before reading its body: a copy of a chunk held is answered with a holding, and a copy of a chunk that waits for the domain ties its sender. Neither copy is verified, so a peer can be tied to, or told of, a chunk it sent only the head of. The copy that answers a probe is always read.
- **A chunk rejected at level 1 is marked seen only if its group is on record.** The specification marks every rejected id seen (`seacast.md` §4.2). Here an id leaves `seen_ids` with its group's record, so the id of a group with none would stay for good: it is not kept, and a repeat is checked, and penalised, again.
- **A GRAFT or PRUNE may be dropped where the specification never loses one.** A peer's owed relation messages are a ring of `max_queue_entries_per_peer`, with a place besides for the JOIN of each type, so a JOIN is never dropped. A GRAFT or PRUNE that repeats the last one owed for its family and colour takes no place. One refused by a full ring is dropped: a GRAFT of ours is then taken back, and upkeep makes it again.
- **Without `Policy::repair_to`, a rebuilt chunk goes to the peers of the push relation, and to a peer outside it only if its interest is not `ALL`.** The specification gives `REPAIR_TO` no default.
- **A descriptor's `encoding` goes with either `version`, and an uncoded body is compressed.** As Prysm's `seacast-devnet` has it: a plain group (`version = 1`) may carry `encoding = 1`, and a coded one `encoding = 0`. `build_group` compresses a body past the coded size and cuts the compressed bytes at `UNIT`; only where they have more segments than a group holds does the body go as it is. So a group's body decompresses to at most `MAX_PLAIN_BODY`, coded or not. A coded group still has `count = 2k`; Prysm reads any count above `k` up to 256, and Keccak-256, which are refused here.
- **A body longer than `MAX_PLAIN_BODY` is not built** (`build_group` panics): 1024 segments of `UNIT`, the bitmap's bound. The specification's plain group has up to 8192 chunks.
- **What is owed of a group of one chunk may be dropped.** The specification's `owed` keeps every offer a full queue refused. Here a peer's owed offers of groups of one chunk are a ring of `max_owed_single_per_peer`, and its owed answers another: full, the oldest goes. What is owed of the other groups is one table for all peers of `max_owed_pairs` pairs of peer and group, an equal share of it a peer: what is owed of a new pair beyond its peer's share is dropped, so one peer cannot take the room of what is owed to another.
- **State a peer can create** has limits the specification leaves open or does not name: `max_pairs` and `max_wide_pairs` on (peer, group) records.
- **The asks open at one peer are bounded** by `max_asks_per_peer`, and the ask records of the node by `max_ask_peers`. The specification bounds only the asks made of a peer within a heartbeat (`MAX_IHAVE_LENGTH`). A retry asks an eligible announcer with room under its bound; with none it asks nobody, and its group is taken up again at the next heartbeat, as for an offer over the IHAVE limits, each group held once a heartbeat. A group's remaining tries end when it completes or is dropped, not at `OFFER_TTL`.

## Crates

| crate | what it is |
| --- | --- |
| `crates/seacast-core` | The state machine, `SeacastNode`: relations, chunk handling, push, pull, repair, the send window. No dependency but `fxhash`. |
| `crates/seacast-codec` | What a segmented object type needs: segmentation, Snappy, Reed-Solomon over GF(2^8) and, past 256 chunks, GF(2^16), SHA-256, the Merkle tree. |
| `crates/seacast-gossipsub` | The gossipsub binding: the control strings of IHAVE, IDONTWANT and IWANT (`is_seacast` tells them from a client's own entries), the payload's codec (its chunk, group key and message id; it reads a frame a host keeps cut at its data, `ChunkBytes::tail`) and catalog (`PayloadCatalog` over a `PayloadHost` that knows the blocks and over a codec, the payload's or a host's own built on it), a received `RPC` handed to the node in parts (`Inbound`) and a queue entry written to one (`write_entry`). No protobuf. |
| `crates/seacast-waggle` | The Waggle binding (`/waggle/1.0`): SEACAST's message encoding (`seacast-bindings.md` §1: a kind byte and the SSZ of JOIN, GRAFT, PRUNE, HAVE and WANT, with their bounds), Waggle's framing (a length-prefixed `TopicSubscription`, then `ObjectPieces`), the messages in `ObjectPieces` (§3), the object types on the wire (`WireTypes`), a chunk's 59-byte id, the messages read handed to the node in parts (`Inbound`, with GRAFT and PRUNE) and a queue entry written (`write_entry`). The host owns the streams and writes a chunk's `ObjectPieces` itself, into a buffer it sizes (`chunk_frame_len`, `write_chunk`). |
| `crates/seacast-woof` | The WOOF binding: HAVE and WANT as EIP-8529 has them, on a Waggle topic. A message names an object and carries a `ProofChunkMetadata` (`Metadata`: `have` and `request`, 64 bits each) and the host's pieces under the host's object ID (`decode`, `write_message`, `message_len`). The node's HAVE and WANT as bits and back: `have_bits`, `chunk_bits`, `bitmap`, `Metadata::messages`. There is no JOIN, GRAFT or PRUNE: a peer's stream of the topic is both, and the relations are the host's. The object ID, the piece and the chunking are the host's codec. |
| `crates/seacast-sim` | Everything specific to the domain: the type ids (payload, column, row), the payload type's catalog, and a discrete-event simulator that runs the five settings of `seacast.md` §6.2 and checks the protocol's invariants. |

## L0 architecture

```mermaid
flowchart TB
  Config["Host configuration"]
  Peers["Network peers"]
  subgraph Host["Host process"]
    Profiles["Per-type dissemination profiles"]
    CodecDomain["TypeCodec and Domain"]
    Catalog["ObjectCatalog"]
    Binding["Wire binding<br/>gossipsub or Waggle, including WOOF"]
    Node["SeacastNode<br/>Push, Availability, Pull, Retention"]
    Runtime["Host runtime"]
    Writer["Host writer"]

    Profiles -->|"Policy settings"| Catalog
    CodecDomain -->|"Chunk rules and group authority"| Catalog
    Catalog -->|"Rule lookups"| Node
    Binding -->|"Frame parts"| Node
    Node -->|"Polled queue entries"| Writer
    Writer -->|"Encode outbound frames"| Binding
    Node -->|"Timer and decode requests"| Runtime
    Runtime -->|"Events, results and live link updates"| Node
  end
  Config -->|"Select a preset"| Profiles
  Peers <-->|"Wire frames"| Binding
```

## The host's contract

`SeacastNode` never blocks, spawns nothing and holds no lock. Every entry point takes `&mut self`, so one thread owns a node and calls it from its own loop.

```mermaid
flowchart LR
  subgraph host["Host (one thread)"]
    T["transport"]
    TW["timer wheel"]
    V["proof checker"]
    D["decoder"]
    CS["domain: what a group belongs to"]
  end
  N["SeacastNode"]

  T -- "on_frame(peer, rpc)" --> N
  T -- "connect_peer / disconnect_peer" --> N
  TW -- "on_timer(event)" --> N
  V -- "on_validated(peer, chunk, verdict)" --> N
  D -- "on_decoded(group, object, rebuilt)" --> N
  CS -- "on_groups_authenticated(groups), end_group(group)" --> N

  N -. "schedule_after(delay, event)" .-> TW
  N -. "wake_writer(peer)" .-> T
  N -. "start_decode(group, job)" .-> D
  N -. "deliver(group, object), penalise(peer)" .-> CS
  T == "next_to_send(peer)" ==> N
  V == "pop_unverified()" ==> N
```

Solid arrows are calls into the node. Dotted arrows are `RuntimeEnv` callbacks: they only record what the host should do. The thick arrows are polled by the host. The node owns the send queues: `wake_writer` says a peer has something to write, and the host takes it with `next_to_send`.

A `PeerId` names a connection, not a node: the host may use it again once the connection has closed. Every peer id is below `CapacityConfig::max_peers`: the per-connection records are a slab indexed by peer id, and the node panics on an id out of range. Admission of a connection is therefore the host's. What the node gives out for a connection and takes back later carries a `GenerationPeerId`: the peer id with the count of its slot's connections in the high 32 bits. `pop_unverified` returns one, `on_validated` takes it, and `TimerEvent::Resample` holds one. The host passes it back unchanged and reads the peer with `peer_id()`. A verdict or a timer for a connection that has closed is dropped, though another connection has its peer id. The node takes the connection's `NodeId` from `Policy::node_id` at `connect_peer`, and the host allows one connection a node at a time. All state of a connection goes at `disconnect_peer`, except its parks, which are kept by `NodeId` until their end and return on the node's next connection. The count of routed requests passed on (`forwarded`) is by `NodeId` from the start.

Three steps may run on other threads, each as a request out and a result back in: the proof check (`pop_unverified`, `on_validated`), level 2 (`start_decode`, `on_decoded`) and the domain's word on a group (`Domain::authenticate` answers `Defer`, the host calls `on_groups_authenticated`). The node itself stays on one thread.

The traits a host implements, in `seacast_core::traits`:

| trait | role |
| --- | --- |
| `ChunkBuffer` | A handle to a chunk's bytes. The node stores, clones and compares handles and asks only `len()`. It never reads the bytes, so a handle may be a reference into a ring cache. |
| `RuntimeEnv` | Clock, timers, the writer's wake-up, the decode job, delivery, penalties. |
| `TypeCodec` | The networking mechanics of the object types: how a chunk's frame is laid out, its index count and threshold, the checks that need no outside knowledge, decode, projection onto groups. |
| `Domain` | What a group belongs to, whether that is authentic, and when its window closes. Asked once a group, with the id of the group's header and the chunk's context bytes. Called on the node's thread: a domain whose state lives elsewhere answers from a cache, and `Defer` on a miss. Also the scope within which no peer is asked for two samples (`sample_scope`). |
| `Policy` | What this node takes part in: its types, interest, duty and parameters (`TypeParams`), the link floors it keeps (`link_floors`), and which peers hold a family (`holds_family`) or are of high custody (`high_custody`). |
| `ObjectCatalog` | The three together: what the node is given. |
| `DeferredStore` | Reservations for chunks that wait for the domain's word on their group. |
| `RngSource` | Randomness. |

Two entry points are for a host that keeps links and has periods of its own:

- `SeacastNode::link_deficits(type, catalog, report)` reports each family in which the node has fewer links than a floor asks for, with the number missing. The host polls it, for example at its heartbeat, and opens the links. The floors are the relation floor (`F_LO` links per family with duty) and those of `Policy::link_floors`. `Policy::holds_family` says whether a peer's derived interest holds a family.
- `SeacastNode::reset_period()` starts a new period of the limits the specification counts per slot: at present the routed requests passed on per peer (`FORWARD_LIMIT`).

The host arms the heartbeat: it delivers `TimerEvent::Heartbeat` once, and again `SeacastNode::heartbeat_delay()` seconds after each. The node tells apart the types whose heartbeat a beat is. It arms paced announcement ticks through `RuntimeEnv::schedule_after`. The host delivers each `TimerEvent::AnnounceTick` unchanged, including those scheduled with zero delay. A host that withheld a group's HAVE after taking it from the node can call `send_have` for the peer to make it eligible again.

`NodeConfig::order_key` is a 32-byte secret the host draws at start. It orders the announcers beyond an ask's list by HMAC-SHA-256 (`seacast-lite.md` §6.1).

## Dissemination profiles

Select the profile per type through `Policy::params`. The host chooses a compatible wire binding and codec. Plain and coded thresholds come from each group's shape.

| Preset | Dissemination |
| --- | --- |
| `TypeParams::seacast()` | Default SEACAST |
| `TypeParams::pull_only()` | SEACAST with unsolicited sends disabled |
| `TypeParams::woof(chunk_bytes)` | WOOF with push fanout 2 (source, 250 ms relay push phase, rebuilt), a 50 ms request delay and six announcement peers per group every 50 ms |
| `TypeParams::woof_pull_only(chunk_bytes)` | WOOF with unsolicited chunk sends disabled, zero push phase and request delay, and the same announcement pacing |

Both pull-only profiles advertise chunks at publish and serve requests. The receiver's `Domain::authenticable` must allow it to ask on an offer alone if the first piece carries the header.

`TypeParams` groups settings under `relations`, `push`, `availability`, `pull`, `repair` and `retention`. For example, set `params.push.r` for source fanout and `params.pull.ask_limit` for outstanding requests. The heartbeat period, send-once rule and capacity inputs are per-type fields. Hosts moving from flat settings can use `params.set_link_adaptive(enabled)` for the former type-wide switch. Each mechanism can also set its own `link_adaptive` flag.

The host reports changes through `SeacastNode::set_link_slow`. Push reads the current flag when choosing recipients, Availability when trimming outbound offers, and Pull when admitting asks subject to the slow-link share. Status is kept per connection. Pull-only dissemination is selected per type through `TypeParams::pull_only()`, `TypeParams::woof_pull_only()`, or clearing `PushParams::eager`.

## An object's life

```mermaid
flowchart TB
  subgraph publisher["Publisher"]
    B1["body"] --> B2["Snappy compress"]
    B2 --> B3["cut into K data segments"]
    B3 --> B4["Reed-Solomon: K parity segments"]
    B4 --> B5["Merkle tree over the N = 2K chunks"]
    B5 --> B6["SegmentDescriptor: N, segment size, length, root"]
    B6 --> B7["publish: plan R targets per chunk, holding first, then chunks"]
  end

  subgraph relay["Every node on the way"]
    R1["chunk arrives"] --> R2["level 1: codec check, the domain, then the proof"]
    R2 --> R3["store, claim it (HAVE) to pushers and sender"]
    R3 --> R4["forward: push to a few, offer to the rest"]
    R3 --> R5{"K chunks?"}
    R5 -- "no" --> R6["pull what offers name and pushes did not bring"]
    R6 --> R1
    R5 -- "yes" --> R7["stop pulling, claim all N"]
    R7 --> R8["level 2: fill in missing chunks, check the root"]
    R8 --> R9["push rebuilt chunks to peers still short"]
    R8 --> R10["decompress, deliver the object"]
  end

  B7 --> R1
  R4 --> R1
  R9 --> R1
```

A group is one object's chunks. Its id is known before any chunk of it exists, so peers exchange bitmaps about it and ask for it from the start.

The node knows nothing of blocks, slots or headers. A chunk is its type, its group, its index and a frame of bytes the node never reads:

```text
group     type u8 | key 32 bytes | index u16
index     u32
frame     header | context | proof | data     laid out by the type's codec
```

The group's index tells apart the groups under one key, the columns of a block say; a payload group has index 0. Every length in the frame follows from the type and the header, so no field carries one. A type may have no header, no context or no proof. The context is what the domain reads (for the payload, a slot and a block root); the codec only knows its length. A group's key binds the three: for a segmented type it is `sha256(0x03 || type || header id || context)`, and the header id is what the domain commits to.

## Receiving a chunk

The host hands the node a frame as an `Rpc`, or, where a gossipsub `RPC` holds more than an `Rpc` does, in parts (`on_frame_part`, built by `seacast_gossipsub::Inbound`). `on_frame` handles an RPC's parts in a fixed order: joins, the chunk, offers, asks, grafts, prunes, holdings, then one combined response. A GRAFT's answer is not part of that response: it goes through `SendQueues::send_relation`, as every JOIN, GRAFT and PRUNE does, which owes it at a full queue and keeps the connection's relation messages in order. A message for an object type the peer has not joined on the link is ignored. An IDONTWANT entry that is no holding and has a chunk id's length goes to `note_unwanted`.

```mermaid
flowchart TB
  A["on_chunk(peer, chunk)"] --> A0{"index a bitmap can name?"}
  A0 -- "no" --> X0["drop"]
  A0 -- "yes" --> A1{"id seen, waiting for the domain, or being verified?"}
  A1 -- "yes, and it is the stored chunk" --> H0["HAVE to the sender"]
  A1 -- "yes, waiting for the domain" --> TIE["tie the sender to that group"]
  A1 -- "no" --> A2{"group expired?"}
  A2 -- "yes" --> X1["drop"]
  A2 -- "no" --> A3["level 1: codec check, then the domain (once a group), then the proof"]

  A3 -- "Reject" --> P1["mark seen, penalise the sender"]
  A3 -- "Defer: the domain cannot tell yet" --> DF["tie, reserve, hold until on_groups_authenticated"]
  A3 -- "Ignore: too old or too early" --> X1
  A3 -- "Pending" --> Q["queue for the host: pop_unverified()"]
  A3 -- "Accept" --> OV

  Q --> HV["host checks the proof off the chunk path"]
  HV --> OV["on_validated(peer, chunk, verdict)"]
  DF -. "the domain can tell" .-> A3

  OV --> F0["for each (group, index) the chunk fills"]
  F0 --> F1{"group open?"}
  F1 -- "no" --> F2["open it, within the open-group limit"]
  F1 -- "yes" --> F3
  F2 --> F3{"already held?"}
  F3 -- "yes" --> H1["HAVE to the sender"]
  F3 -- "no" --> F4["store the handle, set the bit in received and mine"]
  F4 --> F5["close promises and offers for that index"]
  F5 --> F6["serve peers with a standing request for it"]
  F6 --> F7["HAVE, the whole bitmap: to the suppression scope and the sender"]
  F7 --> FW["forward, if this node has duty for the group"]
  FW --> CC["check_completion"]
```

A deferred chunk resumes when the host calls `on_groups_authenticated` with its group: for the payload when its block is installed, for a cell group when its header is validated, which may be earlier. The domain is asked once a group; later chunks of an authentic group need only the codec's checks.

Nothing is stored, claimed or forwarded before level 1 passes. Level 1 has three parts, in the order of their cost. `TypeCodec::check` needs only the chunk: the group id is that of its type, header and context, the index is one the header has, the length is what the header says. `Domain::authenticate` says whether the context commits that header. `TypeCodec::check_proof` reads the data (a Merkle path, a KZG proof); it may answer `Pending`, and the host then checks it and reports through `on_validated`.

`forward` works per group the chunk fills: its candidates are the push relation's peers for the chunk's colour that do not hold it and want it. It pushes to `R_NODE` minus the known holders, chosen furthest-behind first, and offers the chunk to the rest.

## Pulling what did not arrive

An offer (a HAVE with `offer = true`) says "you may ask me for these". The node asks one peer at a time per chunk.

```mermaid
sequenceDiagram
  participant A as announcer
  participant N as this node
  participant B as another announcer

  A->>N: HAVE offer {group, bits}
  Note over N: keep bits it wants and lacks in the offer ledger
  Note over N: may_ask: no ask for that chunk in the last IWANT_WINDOW
  N->>A: WANT {group, bits}
  Note over N: when the WANT is written, a promise starts (PROMISE)
  alt chunk arrives in time
    A->>N: chunk
    Note over N: promise and offers for the chunk are closed
  else IWANT_WINDOW passes without it
    Note over N: retry_offer: an untried announcer, else the least recently tried
    N->>B: WANT {group, bits}
  else PROMISE passes without it
    Note over N: A is parked for the group (PARK_TTL)
  end
```

Asks for one offer leave as the bits of one WANT, so none is left behind however many indices it names. When every announcer of a chunk is parked, a last-resort timer asks one of them again, with a doubling wait. Offers wait for the domain to allow requests through `Domain::authenticable`. A type with `request_before_authentication`, including both WOOF presets, can also ask when `Domain::authentication_pending` reports that the group is awaiting a verdict. Hosts that admit groups from their chunks use this hook for an unknown group or a pending header. They leave ignored or rejected groups blocked. The domain still authenticates chunks as they arrive.

A sampler asks without an offer (`SeacastNode::sample`, `seacast.md` §4.9). Each index goes in a WANT of its own, and no peer is asked for two samples of one scope. The first ask goes to a link whose interest holds the index, else as a routed request (`hops = ROUTE_HOPS`) to a forwarding link. After `SAMPLE_RETRY` without the chunk the peer is parked and another is asked, peers of high custody last, each waiting `SAMPLE_RETRY2`, with at most `SAMPLE_OUTSTANDING` asks of a scope in flight; the rest are held. When nobody is left the host is told through `RuntimeEnv::unreachable`.

A node with duty that cannot serve a routed request passes it one step on, to a link that serves the index, at most `FORWARD_LIMIT` times per asking peer and period. Beyond the limit it is silent. The answer returns through the standing ask.

## Sending

The node queues what it sends (`SeacastNode::sends`, a `SendQueues`): the queue and window of `seacast.md` §4.11 and §4.12. A queued item is small: a chunk's key `(group, index)` or one control message. Each peer has a queue with two lanes: urgent (holdings, joins) and normal (chunks, offers, asks, relation control). `RuntimeEnv::wake_writer(peer)` tells the host that a peer has something to write; the host then calls `SeacastNode::next_to_send(peer)` until it gives nothing. The entry that goes on the wire is built when it is taken, so what is no longer to be sent is dropped then and an ask's promise starts then.

```mermaid
flowchart TB
  E["enqueue(peer, item)"] --> E1{"queue has room?"}
  E1 -- "no" --> E2["refused: an offer or an answer is owed instead"]
  E1 -- "yes" --> E3["urgent or normal lane; wake_writer(peer)"]

  S["next_to_send(peer)"] --> S0["requeue owed JOINs, GRAFTs and PRUNEs in order, then one owed answer, while there is room"]
  S0 --> S1{"urgent lane has items?"}
  S1 -- "yes" --> S2["take the run of control items at its head"]
  S1 -- "no" --> S3{"normal lane empty?"}
  S3 -- "yes" --> S4{"offers owed?"}
  S4 -- "yes" --> OW
  S4 -- "no" --> EM["Empty"]
  S3 -- "no" --> S5["choose: control at the head, else this node's own chunks, else the rarest chunk"]
  S5 --> S6{"a chunk?"}
  S6 -- "no" --> S2
  S6 -- "yes" --> S7["look the chunk up; gone means skip"]
  S7 --> S8{"room in the byte window?"}
  S8 -- "no" --> WT["Wait: the peer joins the line of writers"]
  S8 -- "yes" --> S9["filter"]
  S2 --> S9
  S9 --> S10["chunk: drop if the peer now holds it, or is projected to complete without it"]
  S10 --> S11["asks: drop bits now held, gated or tied; start a promise for the rest"]
  S11 --> S12["track the chunk's bytes as in flight; arm WINDOW_TIMEOUT"]
  S12 --> OW["attach owed offers while the entry has room"]
  OW --> SEND["Send(entry)"]

  REL["peer's HAVE covers the chunk, or WINDOW_TIMEOUT"] --> FR["bytes leave the window; the first waiting writer is woken"]
  FR -.-> S
```

`next_to_send` returns `Send(entry)`, `Wait` or `Empty`. An entry carries at most one chunk, whose frame is one buffer handle, plus control messages. An unsolicited chunk that is the first of its group written to the peer is marked (`QueueEntry::first_of_group`), so that its type may send more with it. The window is in bytes and node-wide; control takes no room in it. A writer whose transport write has not completed (`RuntimeEnv::is_writing`) keeps its place in the waiter line while writers behind it may take room; when a writer in line starts waiting on its transport, the host calls `SeacastNode::write_waits` to wake the next writer that can write. Because the chunk is chosen at the moment of sending, a host that polls keeps the late choice: while the window is full, items wait and the rarest goes first when room returns.

## Completion, decode and delivery

```mermaid
stateDiagram-v2
  [*] --> Collecting: first accepted chunk, or publish
  Collecting --> Decoding: interest satisfied and this node decodes at K
  Collecting --> Complete: interest satisfied, no decode duty
  Decoding --> Complete: decode_group, root matches
  Decoding --> Invalid: decode_group, group inconsistent
  Complete --> Complete: a later decode duty (reconsider) may rebuild for others
  Complete --> [*]: expiry
  Invalid --> [*]: expiry
```

At K chunks the node stops pulling and claims all N before decoding: a group that fails level 2 fails at every node, so the claim can only be wrong about a group everyone drops. `RuntimeEnv::start_decode(group, job)` then hands the host the decode: the shape, and the handles of the chunks held. The job borrows the node's scratch, so the host copies the handles out before it returns. The host runs `TypeCodec::decode` on them, on any thread, and passes the object and the rebuilt chunks to `SeacastNode::on_decoded`. `on_decoded` stores the rebuilt chunks, fills the other groups a chunk belongs to, pushes rebuilt chunks to peers still short, and delivers. A host that decodes on the node's thread calls `decode_group` instead, which does all of it.

`SegmentedCodec` in `seacast-codec` is the `TypeCodec` of a segmented type: its trait `check_proof` answers `Pending`, and `SegmentedCodec::check_proof` is the Merkle check the host runs. `PayloadCatalog` in `seacast-sim` is the payload object type for a node: a `SegmentedCodec`, a `Domain` that asks its `PayloadHost`, and the node's policy. `crates/seacast-sim/tests/payload.rs` runs real groups through a node with it, with a host that plays the consensus side.

A host that keeps chunks in a slot store uses the codec's slice-level functions, which decode a group where its chunks already lie:

```mermaid
flowchart LR
  subgraph store["Group store: one slot per chunk, slot i at offset i x segment_size"]
    direction LR
    D0["data 0"] --- D1["data 1"] --- D2["..."] --- DK["data K-1"]
    P0["parity 0"] --- P1["..."] --- PK["parity K-1"]
  end
  RX["chunk i arrives"] -- "written once" --> store
  store -- "sent from its slot" --> TX["pushes and answers"]
  store --> CIP["complete_in_place: missing slots computed, root checked"]
  CIP -. "written into their own slots" .-> store
  DK -- "body_into: the data slots end to end are the compressed stream" --> OUT["body buffer, reserved at the declared length"]
```

The code is systematic, so the K data slots are the Snappy stream itself. If every data chunk arrived, no Reed-Solomon runs. Otherwise only the missing slots are computed. Hashing follows the same rule: level 1 has already proved the leaf digest of every chunk that arrived, the host keeps it (32 bytes a chunk), and level 2 hashes only the chunks it computed before it rebuilds the tree's upper nodes and compares the root. The node's own decode does the same: the reader's `identify` (`ChunkLayout`, `SegmentedCodec`) leaves the data's leaf digest in the chunk's `memo`, a field of `ChunkMsg` the node carries and does not read, `SegmentedCodec::check_proof` checks the proof from it, and `decode_and_reencode` takes it for the K chunks it decodes from. A chunk's bytes therefore move twice: from the network into its slot, and from the slots into the decompressed body.

| function (`seacast-codec`) | what it does |
| --- | --- |
| `SegmentedCodec` | the `TypeCodec` of a segmented type, over the functions below |
| `build_group` | body to descriptor and shards, at the publisher |
| `group_id`, `group_key` | a descriptor's id, which the domain commits; a group from its type, that id and its context |
| `split_frame`, `build_frame`, `build_chunks` | a segmented chunk's frame taken apart and put together; a group's chunks as a publisher hands them to the node |
| `check_frame`, `check_frame_proof`, `frame_leaf_hash` | level 1 for one chunk: descriptor, group id, index and length; then the Merkle proof. `frame_leaf_hash` is the proof check that returns the leaf digest it proved |
| `chunk_id` | a chunk's id: its group, its index and 20 bytes of a content digest that binds its whole frame |
| `ChunkLayout` | a type's frame layout, and level 1 in the two steps a stream reader takes: `check_head` on the bytes before the proof, `check_body` on the whole frame from the digest `identity` gave; `identify` sets a chunk's id and `memo` |
| `frame_identity`, `frame_content`, `check_frame_leaf` | a segmented chunk's id content and data leaf, hashing the data once; the proof checked from that leaf |
| `standalone_group`, `check_standalone` | a type with one chunk a group and no header or proof: its group id is the hash of its frame |
| `complete_in_place` | level 2 on a slot store: fill in what is missing, hash it, check the root with the digests level 1 proved for the rest, return the tree for proofs |
| `body_len`, `body_into` | the object's length, and its bytes written into a caller's buffer |
| `decode_and_reencode_with` | level 2 for any frame layout whose data is the frame's tail: the payload's codec uses it |

`build_group` and `decode_and_reencode` are the versions for hosts that keep each chunk in memory of its own (`Vec<u8>`, `Arc<[u8]>`).

## A group's lifetime

A group's state lives `GROUP_TTL` after its last chunk or its completion. The domain may give a group a deadline (`Domain::deadline`, asked with `authenticate` on the group's first chunk): the time its window closes, a slot boundary say. The group then goes at the deadline if that is sooner, and the host may end any group at once with `end_group`. When a group goes, one record is removed, with the pull state that named the group, and a tombstone keeps the group from being taken up again: until its deadline, or for `tombstone_ttl` if it has none. A deferred chunk goes at its group's deadline, or `GROUP_TTL` after it arrived. From the deadline on the domain answers `Ignore` for the group, as it does for one that is too early. A group known only from offers has no deadline until its first chunk.

## State

| kept per | where | holds |
| --- | --- | --- |
| group | `groups: Groups`, one `Group` record | type, header, state, the received, rebuilt and held bitmaps, interest, timestamps, probe and repair sampling |
| chunk | `chunks`, `known_id` | the handle and id |
| chunk | `holders`, `pull.standing`, `pull.asked_parked` | who holds it, who asked for it ahead of its arrival, who was asked for it while parked: a bitmask of peers each |
| group | `claims` | the peers that claim it whole, a bitmask |
| chunk, and peer and group | `probe_waiting`, `probe_waiting_of` | as a claimant still decoding, the askers whose probe waits for the chunk, a bitmask; the index each asker's probe of the group names |
| ask | `pull.offers`, `pull.asked_at` | announcers in order, when it was last asked |
| ask and peer | `pull.tried`, `pull.promises` | when the peer was asked, its running promise: one flat map each, with a bitmask of peers an ask, bounded by `max_ask_peers` in all and `max_asks_per_peer` a peer |
| peer and group | `pairs: Pairs`, one record a pair | what the peer holds, what was pushed and sent to it, whether a chunk of the group was pushed to it yet (`first_of_group`), its offers, its park; bitmaps of 128 bits in the record, wider ones in a pool |
| peer | `slots: PeerSlab<Peer>`, one record a connection, indexed by peer id | the connection's `NodeId`, the JOINs received and sent by type, the relation counts by type, the counts per peer of the limits; reset when the connection closes |
| peer | `sends.queue: PeerSlab<PeerQueue>`, indexed by peer id | the two lanes, the offers, answers and relation messages owed |
| type, family and colour | `push_in`, `push_out`: `Relations` | the peers of each direction of the push relation, a bitmask of `max_peers` bits a key |
| type | `linked` | the peers linked for the type (both JOINs in, ours queued), a bitmask |
| group | inside `pairs` | the peers with offers of the group and those with a holding of it, a bitmask each |
| peer and group | `named`, `pull.wanted_groups`, `tied` | the groups a peer has named in HAVEs and offers, and in WANTs, the chunks tied to a root |
| node | `pull.forwarded` | the routed requests passed on for it this period |
| node and group | `pull.kept_parks` | the parks of a node without a connection, until their end |
| sample scope | `sampled_from`, `samples_in_flight`, `held_samples` | the peers asked for a sample, the asks in flight, the asks held back |

All tables are sized once, in `SeacastNode::new`, from `CapacityConfig`, and nothing allocates afterwards; a test in `crates/seacast-core/src/lib.rs` counts allocations to check it. Maps are fixed-capacity `FxHashMap`s.

`max_stored_chunks` sizes both the stored-chunk and known-ID tables and defaults to 16,384 entries in each. The node returns `ChunkTableFull` when either table refuses a new chunk. Publication checks room before admitting the group. A refused incoming chunk stays eligible for retry. Frame control messages still run; `on_frame_part` returns the next-part offer flag alongside the chunk result. A decode can deliver its object and report a capacity error for a rebuilt chunk that could not be retained.

A full table refuses a new key instead of failing, and state a peer can make the node keep is admitted against a limit first:

- groups without a header that a peer names: `max_pending_groups` per peer in HAVEs and offers, each place until the group has a header, or about `GROUP_TTL` after the peer last named it, and as many again in WANTs, each WANT place for `GROUP_TTL` from the group's first naming;
- groups that are only named and groups that are open: `max_groups` each, counted apart, so naming groups cannot stop real ones from opening;
- relations on one link: `MAX_RELATIONS` (`RelationParams::max_relations`) pairs of family and colour per type, in any state: relations, GRAFTs not yet answered, backoffs not run out, GRAFTs and PRUNEs owed;
- answers to one peer: `SERVE_BUDGET` (`PullParams::max_served_per_heartbeat`) a heartbeat of the type, besides answers on our own offers and to a claim's probe;
- ties to groups the domain cannot tell of yet: `max_pending_groups` per peer;
- routed sample requests passed on: `FORWARD_LIMIT` per asking peer and period.

## Building and running

```bash
cargo test                                         # unit, limit and simulation tests
just fmt                                           # rustfmt, on the pinned nightly
just clippy                                        # clippy, warnings denied
cargo run --release -p seacast-sim                 # the five settings of seacast.md §6.2
cargo run --release -p seacast-codec --example bench   # timings of the codec's hot paths
```

`just clippy` does not lint the test and example targets: lint those with `cargo clippy --no-deps --all-targets -- -D warnings -A clippy::collapsible_if`.

The codec picks its SHA-256 and GF(2^8) kernels once, at first use, from the instructions the CPU reports: SHA-NI or the ARMv8 SHA2 instructions, a 16-lane AVX-512 SHA-256 for Merkle leaves with SHA-NI, or the ARMv8 instructions, on four leaves at a time for those that do not fill its batch, and GFNI with AVX-512, AVX2 or NEON for Reed-Solomon, each beside a portable arm. A build needs no `target-cpu` flag, and one binary runs on every CPU of its architecture. A kernel is compiled with the instructions it tests for and the rest of the code for the baseline of the target.

Parity is computed two ways, with the same bytes. The general one multiplies the data by the generator matrix: K products a parity byte. When K is a power of two the points `0..2K` are closed under XOR, and an additive FFT (Lin, Chung and Han) gives all K parity chunks in K log K products a byte column. `rs_parity_rows` takes it for a `(K, 2K)` code with such a K when enough parity rows are asked for; every other K, and a few missing rows, stay on the matrix. Recovery of missing data chunks is always by matrix; its coefficients are Lagrange basis values in closed form, so nothing is inverted. On the GFNI and NEON arms the matrix path computes up to eight output chunks in one pass over the inputs. On the arms other than GFNI it first copies each strip of the inputs side by side, since chunks kept end to end in one buffer evict each other from the cache.

## Layout of `seacast-core`

| module | contents |
| --- | --- |
| `node.rs` | `SeacastNode`: its tables, peer lifecycle, `on_frame`, `on_timer`, admission |
| `relations.rs` | joins and the coloured push relation: `on_join`, `on_graft`, `on_prune`, `maintain_relations`, `link_deficits` |
| `groups.rs` | chunk arrival, validation routing, deferral and ties, publish, completion, decode and group retirement |
| `push.rs` | unsolicited source and relay sends, target selection and push accounting |
| `availability.rs` | holdings, offers, gossip history and pacing, write-time offer filtering |
| `pull.rs` | offers, asks, promises, parking, serving |
| `repair.rs` | holdings from peers, claims and the probe, repair pushes, sampler pulls |
| `gossip.rs` | heartbeat scheduling and maintenance order |
| `retention.rs` | lifetime decisions, expiry selection and tombstone lifetimes |
| `window.rs` | `enqueue` and the filter applied to an entry as it is taken to be written |
| `queue.rs` | `SendQueues`: the per-peer queue and the byte window; `next_to_send` |
| `state.rs` | `Peer`, `Relations`, `Group`, `Groups`, `Pairs`, `PeerQueue`, `AskPeers`, `GossipHistory` |
| `message.rs`, `types.rs`, `traits.rs` | messages, parameters, the host's traits |
| `bitmap.rs`, `collections.rs` | the bitmap, the fixed-capacity collections, `PeerSlab` and `PeerSets` |

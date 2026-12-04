//! SEACAST's messages in Waggle's `ObjectPieces` (`seacast-bindings.md` §3):
//! - `objectID`: the message's `GroupId`, 35 bytes, or [`NO_GROUP`] for JOIN,
//!   GRAFT and PRUNE;
//! - `piecesMetadata`: the encoded message, or for a chunk its kind byte and,
//!   for a type whose chunks carry one, the attachment its sender adds (an
//!   aggregate's claim);
//! - `pieces`: a chunk's frame, compressed; empty otherwise.

use seacast_codec::{sha256, snappy};
use seacast_core::{
    ChunkId, ChunkMsg, Graft, GroupId, Have, Join, Prune, QueueEntry, Rpc, TypeId, Want,
};

use crate::{
    message::{
        ControlMessage, GROUP_BYTES, KIND_CHUNK, MAX_CONTROL, Violation, decode_control,
        encode_graft, encode_have, encode_join, encode_prune, encode_want, read_group, write_group,
    },
    wire::{ObjectPieces, object_pieces_len, write_object_pieces},
};

/// `objectID` of a message that names no group.
pub const NO_GROUP: [u8; 1] = [0x00];

/// The longest framed control message.
pub const MAX_CONTROL_FRAME: usize = object_pieces_len(GROUP_BYTES, MAX_CONTROL, 0);

/// The most object types numbered apart from the wire.
const MAX_MAPPED: usize = 8;

/// The object types as the wire numbers them, where the host numbers them
/// otherwise: a host keeps its own indices and the wire carries the
/// specification's (`seacast-bindings.md` §1.2). A type not mapped is its own
/// number on the wire, unless another type takes that number.
#[derive(Debug, Clone, Copy, Default)]
pub struct WireTypes {
    pairs: [(u8, u8); MAX_MAPPED],
    len: usize,
}

impl WireTypes {
    /// Every type is its own number on the wire.
    pub const fn identity() -> Self {
        Self { pairs: [(0, 0); MAX_MAPPED], len: 0 }
    }

    /// The host's type `host` is `wire` on the wire.
    pub const fn with(mut self, host: TypeId, wire: u8) -> Self {
        assert!(self.len < MAX_MAPPED);
        self.pairs[self.len] = (host.0, wire);
        self.len += 1;
        self
    }

    pub fn to_wire(&self, t: TypeId) -> u8 {
        let pairs = &self.pairs[..self.len];
        pairs.iter().find(|&&(host, _)| host == t.0).map_or(t.0, |&(_, wire)| wire)
    }

    /// `None`: a number no type of the host's has on the wire, whose messages
    /// the host does not run (§1.1).
    pub fn from_wire(&self, wire: u8) -> Option<TypeId> {
        let pairs = &self.pairs[..self.len];
        if let Some(&(host, _)) = pairs.iter().find(|&&(_, w)| w == wire) {
            return Some(TypeId(host));
        }
        // A host type mapped elsewhere has no number of its own on the wire.
        (!pairs.iter().any(|&(host, _)| host == wire)).then_some(TypeId(wire))
    }
}

/// A message read from an `ObjectPieces`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Message<'a> {
    Control(ControlMessage),
    /// A chunk of `group`: `attachment` is what its sender added after the
    /// kind byte (an aggregate's claim, or nothing), `body` its frame
    /// compressed, for the host's codec.
    Chunk {
        group: GroupId,
        attachment: &'a [u8],
        body: &'a [u8],
    },
    /// An unknown kind, or a type the host does not run: skipped without
    /// penalty (§1.1).
    Skipped,
}

/// Reads one `ObjectPieces`. A HAVE or WANT whose body names another group
/// than its `objectID` is a violation.
pub fn decode<'a>(pieces: ObjectPieces<'a>, types: &WireTypes) -> Result<Message<'a>, Violation> {
    let (&kind, rest) = pieces.metadata.split_first().ok_or(Violation)?;
    if kind == KIND_CHUNK {
        if pieces.object_id.len() != GROUP_BYTES || pieces.pieces.is_empty() {
            return Err(Violation);
        }
        let (wire, mut group) = read_group(pieces.object_id).ok_or(Violation)?;
        let Some(t) = types.from_wire(wire) else {
            return Ok(Message::Skipped);
        };
        group.type_id = t;
        return Ok(Message::Chunk { group, attachment: rest, body: pieces.pieces });
    }
    // An unknown kind is skipped whatever it carries (§1.1), a cell chunk among
    // them.
    let Some(mut control) = decode_control(kind, rest)? else {
        return Ok(Message::Skipped);
    };
    if !pieces.pieces.is_empty() {
        return Err(Violation);
    }
    let (wire, t) = match &mut control {
        ControlMessage::Join(Join { object_type, .. }) |
        ControlMessage::Graft(Graft { object_type, .. }) |
        ControlMessage::Prune(Prune { object_type, .. }) => {
            if pieces.object_id != NO_GROUP {
                return Err(Violation);
            }
            (object_type.0, object_type)
        }
        ControlMessage::Have(Have { group, .. }) | ControlMessage::Want(Want { group, .. }) => {
            if pieces.object_id != &rest[..GROUP_BYTES] {
                return Err(Violation);
            }
            (group.type_id.0, &mut group.type_id)
        }
    };
    let Some(host) = types.from_wire(wire) else {
        return Ok(Message::Skipped);
    };
    *t = host;
    Ok(Message::Control(control))
}

impl ControlMessage {
    /// The object type the message is of, as the host numbers it.
    pub fn object_type(&self) -> TypeId {
        match self {
            ControlMessage::Join(j) => j.object_type,
            ControlMessage::Graft(g) => g.object_type,
            ControlMessage::Prune(p) => p.object_type,
            ControlMessage::Have(h) => h.group.type_id,
            ControlMessage::Want(w) => w.group.type_id,
        }
    }
}

/// Writes the framed `ObjectPieces` of a control message and returns its
/// length.
fn encode_control(
    control: &ControlMessage,
    types: &WireTypes,
    out: &mut [u8; MAX_CONTROL_FRAME],
) -> usize {
    let mut msg = [0u8; MAX_CONTROL];
    let mut group = [0u8; GROUP_BYTES];
    let (len, object_id): (usize, &[u8]) = match control {
        ControlMessage::Join(j) => {
            (encode_join(j, types.to_wire(j.object_type), &mut msg), &NO_GROUP)
        }
        ControlMessage::Graft(g) => {
            (encode_graft(g, types.to_wire(g.object_type), &mut msg), &NO_GROUP)
        }
        ControlMessage::Prune(p) => {
            (encode_prune(p, types.to_wire(p.object_type), &mut msg), &NO_GROUP)
        }
        ControlMessage::Have(h) => {
            let wire = types.to_wire(h.group.type_id);
            write_group(&h.group, wire, &mut group);
            (encode_have(h, wire, &mut msg), &group)
        }
        ControlMessage::Want(w) => {
            let wire = types.to_wire(w.group.type_id);
            write_group(&w.group, wire, &mut group);
            (encode_want(w, wire, &mut msg), &group)
        }
    };
    write_object_pieces(object_id, &[&msg[..len]], &[], out)
}

/// The bytes of a chunk's framed `ObjectPieces`, its length prefix included.
pub const fn chunk_frame_len(attachment: usize, compressed: usize) -> usize {
    object_pieces_len(GROUP_BYTES, 1 + attachment, compressed)
}

/// Writes a chunk's framed `ObjectPieces` at the start of `out` and returns
/// its length, which is `chunk_frame_len`'s: `attachment` after the kind
/// byte, `compressed` its frame compressed with snappy. Panics if `out` is
/// shorter.
pub fn write_chunk(
    group: &GroupId,
    types: &WireTypes,
    attachment: &[u8],
    compressed: &[u8],
    out: &mut [u8],
) -> usize {
    let mut object_id = [0u8; GROUP_BYTES];
    write_group(group, types.to_wire(group.type_id), &mut object_id);
    write_object_pieces(&object_id, &[&[KIND_CHUNK], attachment], compressed, out)
}

/// The length a chunk's body decompresses to, checked against `max` before
/// any byte is decompressed (§1.3).
pub fn chunk_body_len(compressed: &[u8], max: usize) -> Result<usize, Violation> {
    snappy::decompressed_len(compressed).filter(|&len| len <= max).ok_or(Violation)
}

/// A chunk's id on a binding without topics (`seacast-bindings.md` §1.2):
/// its group as the wire numbers it, its index (LE), and the first 20 bytes
/// of SHA-256 over its decompressed body.
pub fn chunk_id(group: &GroupId, types: &WireTypes, index: u32, body: &[u8]) -> ChunkId {
    let mut id = [0u8; 59];
    write_group(group, types.to_wire(group.type_id), &mut id[..GROUP_BYTES]);
    id[GROUP_BYTES..GROUP_BYTES + 4].copy_from_slice(&index.to_le_bytes());
    id[GROUP_BYTES + 4..].copy_from_slice(&sha256(body)[..20]);
    id
}

/// One peer's messages as read, handed to the node in parts: a part holds one
/// chunk and a fixed count of each message (`Rpc`), and `sink` is
/// `SeacastNode::on_frame_part(peer, rpc, offered, ..)`.
pub struct Inbound<B> {
    part: Rpc<B>,
    offered: bool,
}

impl<B> Default for Inbound<B> {
    fn default() -> Self {
        Self { part: Rpc::default(), offered: false }
    }
}

impl<B> Inbound<B> {
    pub fn new() -> Self {
        Self::default()
    }

    fn flush(&mut self, sink: &mut impl FnMut(Rpc<B>, bool) -> bool) {
        if !self.part.is_empty() {
            self.offered = sink(std::mem::take(&mut self.part), self.offered);
        }
    }

    /// A control message read with [`decode`].
    pub fn control(
        &mut self,
        control: ControlMessage,
        sink: &mut impl FnMut(Rpc<B>, bool) -> bool,
    ) {
        let full = match &control {
            ControlMessage::Join(_) => self.part.joins.is_full(),
            ControlMessage::Graft(_) => self.part.grafts.is_full(),
            ControlMessage::Prune(_) => self.part.prunes.is_full(),
            ControlMessage::Have(_) => self.part.haves.is_full(),
            ControlMessage::Want(_) => self.part.wants.is_full(),
        };
        if full {
            self.flush(sink);
        }
        let _ = match control {
            ControlMessage::Join(j) => self.part.joins.push(j),
            ControlMessage::Graft(g) => self.part.grafts.push(g),
            ControlMessage::Prune(p) => self.part.prunes.push(p),
            ControlMessage::Have(h) => self.part.haves.push(h),
            ControlMessage::Want(w) => self.part.wants.push(w),
        };
    }

    /// A chunk, read by the host's codec from a [`Message::Chunk`].
    pub fn chunk(&mut self, chunk: ChunkMsg<B>, sink: &mut impl FnMut(Rpc<B>, bool) -> bool) {
        if self.part.chunk.is_some() {
            self.flush(sink);
        }
        self.part.chunk = Some(chunk);
    }

    /// The end of what was read.
    pub fn finish(mut self, sink: &mut impl FnMut(Rpc<B>, bool) -> bool) {
        self.flush(sink);
    }
}

/// Where a `QueueEntry` is written: the host's streams to one peer, one per
/// object type.
pub trait FrameOut<B> {
    /// The framed `ObjectPieces` of `message`, for its object type's stream.
    fn control(&mut self, message: &ControlMessage, frame: &[u8]);
    /// A chunk: the host writes its `ObjectPieces` with [`write_chunk`], as
    /// it holds the frame and any attachment.
    fn chunk(&mut self, chunk: &ChunkMsg<B>);
}

/// Writes what `SeacastNode::next_to_send` gave, each message its own
/// `ObjectPieces`: JOINs, GRAFTs and PRUNEs, the chunk, then the HAVEs and
/// WANTs.
pub fn write_entry<B>(entry: &QueueEntry<B>, types: &WireTypes, out: &mut impl FrameOut<B>) {
    let mut frame = [0u8; MAX_CONTROL_FRAME];
    let joins = entry.joins.iter().map(|j| ControlMessage::Join(*j));
    let grafts = entry.grafts.iter().map(|g| ControlMessage::Graft(*g));
    let prunes = entry.prunes.iter().map(|p| ControlMessage::Prune(*p));
    for message in joins.chain(grafts).chain(prunes) {
        let len = encode_control(&message, types, &mut frame);
        out.control(&message, &frame[..len]);
    }
    if let Some(chunk) = &entry.chunk {
        out.chunk(chunk);
    }
    let haves = entry.haves.iter().map(|h| ControlMessage::Have(*h));
    let wants = entry.wants.iter().map(|w| ControlMessage::Want(*w));
    for message in haves.chain(wants) {
        let len = encode_control(&message, types, &mut frame);
        out.control(&message, &frame[..len]);
    }
}

#[cfg(test)]
mod tests {
    use seacast_core::{Bitmap, Direction};

    use super::*;
    use crate::wire::{decode_object_pieces, encode_object_pieces, split_frame};

    const AGGREGATES: TypeId = TypeId(1);

    fn types() -> WireTypes {
        WireTypes::identity().with(AGGREGATES, 3)
    }

    fn read<'a>(frame: &'a [u8], types: &WireTypes) -> Result<Message<'a>, Violation> {
        let (msg, _) = split_frame(frame, 1 << 20).unwrap().unwrap();
        decode(decode_object_pieces(msg).unwrap(), types)
    }

    /// The host's type 1 is 3 on the wire, and the wire's 1 is no type of the
    /// host's.
    #[test]
    fn types_map_both_ways() {
        let t = types();
        assert_eq!(t.to_wire(AGGREGATES), 3);
        assert_eq!(t.to_wire(TypeId(0)), 0);
        assert_eq!(t.from_wire(3), Some(AGGREGATES));
        assert_eq!(t.from_wire(0), Some(TypeId(0)));
        assert_eq!(t.from_wire(1), None);
    }

    /// Each control message round-trips, with the right `objectID`.
    #[test]
    fn control_messages_round_trip() {
        let group = GroupId::new(AGGREGATES, [9; 32], 0);
        let cases = [
            ControlMessage::Join(Join { object_type: AGGREGATES, colours: 1, ..Join::default() }),
            ControlMessage::Graft(Graft {
                object_type: AGGREGATES,
                family: 0,
                colour: 0,
                direction: Direction::Both,
                answer: false,
            }),
            ControlMessage::Prune(Prune { object_type: TypeId(0), ..Prune::default() }),
            ControlMessage::Have(Have::holding(group, Bitmap::from_indices([2, 5]), false, true)),
            ControlMessage::Want(Want::direct(group, Bitmap::singleton(4))),
        ];
        for control in cases {
            let mut out = [0u8; MAX_CONTROL_FRAME];
            let len = encode_control(&control, &types(), &mut out);
            let (msg, used) = split_frame(&out[..len], 1 << 20).unwrap().unwrap();
            assert_eq!(used, len);
            let pieces = decode_object_pieces(msg).unwrap();
            let named = matches!(control, ControlMessage::Have(_) | ControlMessage::Want(_));
            assert_eq!(pieces.object_id.len(), if named { GROUP_BYTES } else { 1 });
            if named {
                assert_eq!(pieces.object_id[0], 3);
            }
            assert_eq!(decode(pieces, &types()), Ok(Message::Control(control)));
        }
    }

    /// A chunk's attachment rides after its kind byte; the body is opaque.
    #[test]
    fn a_chunk_carries_its_attachment() {
        let group = GroupId::new(AGGREGATES, [4; 32], 0);
        let mut out = [0u8; 64];
        let len = write_chunk(&group, &types(), b"claim", &[1, 2, 3], &mut out);
        assert_eq!(len, chunk_frame_len(5, 3));
        assert_eq!(
            read(&out[..len], &types()),
            Ok(Message::Chunk { group, attachment: b"claim", body: &[1, 2, 3] })
        );
        let len = write_chunk(&group, &types(), &[], &[1], &mut out);
        assert_eq!(len, chunk_frame_len(0, 1));
        assert!(matches!(read(&out[..len], &types()), Ok(Message::Chunk { attachment: &[], .. })));
    }

    /// A type the host does not run, and an unknown kind with or without
    /// pieces, are skipped; a HAVE whose `objectID` names another group, and
    /// pieces on a control message, are violations.
    #[test]
    fn skipped_and_violations() {
        let mut out = Vec::new();
        encode_object_pieces(&[1; GROUP_BYTES], &[KIND_CHUNK], &[1], &mut out);
        assert_eq!(read(&out, &types()), Ok(Message::Skipped));
        out.clear();
        encode_object_pieces(&NO_GROUP, &[0x09, 1, 2], &[], &mut out);
        assert_eq!(read(&out, &types()), Ok(Message::Skipped));
        out.clear();
        encode_object_pieces(&[1; GROUP_BYTES], &[0x07, 1, 2], &[3, 4], &mut out);
        assert_eq!(read(&out, &types()), Ok(Message::Skipped));

        let have = Have::offer(GroupId::new(TypeId(0), [1; 32], 0), Bitmap::singleton(0));
        let mut msg = [0u8; MAX_CONTROL];
        let len = encode_have(&have, 0, &mut msg);
        out.clear();
        encode_object_pieces(&[0; GROUP_BYTES], &msg[..len], &[], &mut out);
        assert_eq!(read(&out, &types()), Err(Violation));
        out.clear();
        let mut id = [0u8; GROUP_BYTES];
        write_group(&have.group, 0, &mut id);
        encode_object_pieces(&id, &msg[..len], &[1], &mut out);
        assert_eq!(read(&out, &types()), Err(Violation));
    }

    /// 59 bytes: the group with its wire type, the index, 20 bytes of the
    /// body's hash.
    #[test]
    fn chunk_id_layout() {
        let group = GroupId::new(AGGREGATES, [6; 32], 0x0201);
        let id = chunk_id(&group, &types(), 7, b"body");
        assert_eq!(id[0], 3);
        assert_eq!(&id[1..33], &[6; 32]);
        assert_eq!(&id[33..35], &[0x01, 0x02]);
        assert_eq!(&id[35..39], &7u32.to_le_bytes());
        assert_eq!(&id[39..], &sha256(b"body")[..20]);
    }

    struct Frames(Vec<Vec<u8>>, usize);

    impl FrameOut<Vec<u8>> for Frames {
        fn control(&mut self, _: &ControlMessage, frame: &[u8]) {
            self.0.push(frame.to_vec());
        }
        fn chunk(&mut self, _: &ChunkMsg<Vec<u8>>) {
            self.1 = self.0.len();
        }
    }

    /// An entry is its JOINs, the chunk, then its HAVEs and WANTs; read back,
    /// the messages fill a part of the node's.
    #[test]
    fn an_entry_written_and_read() {
        let group = GroupId::new(TypeId(0), [2; 32], 0);
        let mut entry = QueueEntry::<Vec<u8>>::from_have(Have::offer(group, Bitmap::singleton(1)));
        let _ = entry.joins.push(Join::default());
        let _ = entry.wants.push(Want::direct(group, Bitmap::singleton(2)));
        entry.chunk = Some(ChunkMsg {
            group,
            index: 0,
            frame: vec![],
            cached_id: [0; 59],
            memo: [0; 32],
            wire_len: 0,
        });
        let mut frames = Frames(Vec::new(), 0);
        write_entry(&entry, &types(), &mut frames);
        assert_eq!((frames.0.len(), frames.1), (3, 1));

        let mut parts = Vec::new();
        let mut sink = |rpc: Rpc<Vec<u8>>, _| {
            parts.push(rpc);
            false
        };
        let mut inbound = Inbound::new();
        for frame in &frames.0 {
            let Ok(Message::Control(c)) = read(frame, &types()) else { panic!() };
            inbound.control(c, &mut sink);
        }
        inbound.finish(&mut sink);
        assert_eq!(parts.len(), 1);
        assert_eq!((parts[0].joins.len(), parts[0].haves.len(), parts[0].wants.len()), (1, 1, 1));
    }
}

//! # `seacast-woof`
//!
//! The WOOF binding: the Waggle binding (`seacast-waggle`) with the HAVE and
//! the WANT of EIP-8529, which disseminates an object in up to 64 pieces on a
//! Waggle topic. A message about an object has the host's `objectID` and:
//! - `piecesMetadata`: a `ProofChunkMetadata`, two `Bitvector[64]`. `have` is
//!   the node's HAVE, an offer and a holding alike, and `request` its WANT;
//! - `pieces`: a chunk, as the host's codec writes it.
//!
//! The wire has no JOIN, GRAFT or PRUNE: a peer's stream of the topic, which
//! opens with its `TopicSubscription`, is its JOIN and its GRAFT, and the
//! stream's end is its leaving. The type's relations are then the host's
//! (`RelationParams::host_relations`): when a peer's subscription is read the
//! host calls `on_join` and `relation_added`, when its stream ends
//! `on_leave`, and where the node writes its own JOIN the host opens its
//! stream. A HAVE's flags and a WANT's `standing`, `hops` and `probe` are
//! not carried.
//!
//! The `objectID`, the chunk in `pieces` and what travels with it are the
//! host's: this crate reads none of them. The host keeps, by peer and object,
//! the union of the `have` it wrote, and writes that with every
//! `ProofChunkMetadata`: a peer rejects a `have` without a chunk an earlier
//! one had, and a `request` of a chunk it was told.

use seacast_core::{Bitmap, GroupId, Have, MAX_HAVE_BYTES, Want};
use seacast_waggle::{
    ControlMessage, ObjectPieces, Violation, object_pieces_len, write_object_pieces,
};

/// The indices a `ProofChunkMetadata` has room for.
pub const TOTAL_PROOF_CHUNKS: usize = 64;
/// `ProofChunkMetadata`: two `Bitvector[TOTAL_PROOF_CHUNKS]`.
pub const METADATA_BYTES: usize = 2 * TOTAL_PROOF_CHUNKS / 8;

/// `ProofChunkMetadata`: bit `i` of each field is chunk `i`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Metadata {
    /// The chunks the sender holds, verified.
    pub have: u64,
    /// The chunks the sender asks the receiver for.
    pub request: u64,
}

impl Metadata {
    pub fn to_bytes(&self) -> [u8; METADATA_BYTES] {
        let mut out = [0u8; METADATA_BYTES];
        out[..8].copy_from_slice(&self.have.to_le_bytes());
        out[8..].copy_from_slice(&self.request.to_le_bytes());
        out
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Violation> {
        let bytes: &[u8; METADATA_BYTES] = bytes.try_into().map_err(|_| Violation)?;
        let (have, request) = bytes.split_at(8);
        Ok(Self {
            have: u64::from_le_bytes(have.try_into().map_err(|_| Violation)?),
            request: u64::from_le_bytes(request.try_into().map_err(|_| Violation)?),
        })
    }

    /// The node's messages a `ProofChunkMetadata` read stands for, of
    /// `group`: `have` is an offer and a holding, as its sender holds the
    /// chunks verified and serves them, and `request` a WANT answered from
    /// what is held now. An empty field stands for nothing.
    pub fn messages(&self, group: GroupId) -> [Option<ControlMessage>; 3] {
        let have = bitmap(self.have);
        let held = self.have != 0;
        let complete = self.have == u64::MAX;
        [
            held.then(|| ControlMessage::Have(Have::offer(group, have))),
            held.then(|| ControlMessage::Have(Have::holding(group, have, false, complete))),
            (self.request != 0)
                .then(|| ControlMessage::Want(Want::direct(group, bitmap(self.request)))),
        ]
    }
}

/// `bits` as a `Bitvector[TOTAL_PROOF_CHUNKS]`; every index is every chunk.
/// `None`: it names an index the vector has no room for.
pub fn chunk_bits(bits: &Bitmap) -> Option<u64> {
    if bits.is_unbounded() {
        return Some(u64::MAX);
    }
    let mut bytes = [0u8; MAX_HAVE_BYTES];
    let len = bits.encode_to_slice(&mut bytes);
    let low: [u8; 8] = bytes[..8].try_into().ok()?;
    (len <= 8).then_some(u64::from_le_bytes(low))
}

/// What a HAVE of the node's adds to the `have` told to its peer, an offer or
/// a holding alike: the node offers what it holds. `None` as `chunk_bits`.
pub fn have_bits(have: &Have) -> Option<u64> {
    chunk_bits(&have.bits)
}

/// A `Bitvector[TOTAL_PROOF_CHUNKS]` as the node's bitmap.
pub fn bitmap(bits: u64) -> Bitmap {
    // Eight bytes are within the core's bitmap.
    Bitmap::from_wire_bytes(&bits.to_le_bytes()).unwrap_or(Bitmap::EMPTY)
}

/// A message read from an `ObjectPieces`, about the object `object_id`,
/// which the host reads: its `ProofChunkMetadata` and its `pieces`, either of
/// which may be unset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Message<'a> {
    pub object_id: &'a [u8],
    pub metadata: Option<Metadata>,
    pub pieces: &'a [u8],
}

/// Reads one `ObjectPieces`. An empty field reads as one left unset, and a
/// message that names no object is a violation.
pub fn decode<'a>(pieces: ObjectPieces<'a>) -> Result<Message<'a>, Violation> {
    if pieces.object_id.is_empty() {
        return Err(Violation);
    }
    let metadata = match pieces.metadata {
        [] => None,
        bytes => Some(Metadata::from_bytes(bytes)?),
    };
    Ok(Message { object_id: pieces.object_id, metadata, pieces: pieces.pieces })
}

/// The bytes of a framed message about an object, its length prefix included:
/// an `objectID` of `object_id` bytes, with or without a `ProofChunkMetadata`,
/// and `pieces` bytes of pieces.
pub const fn message_len(object_id: usize, metadata: bool, pieces: usize) -> usize {
    object_pieces_len(object_id, if metadata { METADATA_BYTES } else { 0 }, pieces)
}

/// Writes a framed message about the object `object_id` at the start of `out`
/// and returns its length, which is `message_len`'s. Panics if `out` is
/// shorter.
pub fn write_message(
    object_id: &[u8],
    metadata: Option<&Metadata>,
    pieces: &[u8],
    out: &mut [u8],
) -> usize {
    let bytes = metadata.map(Metadata::to_bytes);
    let bytes: &[u8] = bytes.as_ref().map_or(&[], |b| b);
    write_object_pieces(object_id, &[bytes], pieces, out)
}

#[cfg(test)]
mod tests {
    use seacast_core::{Rpc, TypeId};
    use seacast_waggle::{Inbound, decode_object_pieces, encode_object_pieces, split_frame};

    use super::*;

    const AGGREGATES: TypeId = TypeId(1);
    const ID: [u8; 48] = [7; 48];

    fn group() -> GroupId {
        GroupId::new(AGGREGATES, [3; 32], 0)
    }

    fn read(frame: &[u8]) -> Result<Message<'_>, Violation> {
        let (msg, used) = split_frame(frame, 1 << 20)?.ok_or(Violation)?;
        assert_eq!(used, frame.len());
        decode(decode_object_pieces(msg)?)
    }

    /// A `Bitvector[64]` has chunk `i` at bit `i % 8` of byte `i / 8`.
    #[test]
    fn a_metadata_to_the_byte() {
        let meta = Metadata { have: 1 | 1 << 9, request: 1 << 63 };
        let bytes = meta.to_bytes();
        assert_eq!(bytes, [1, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x80]);
        assert_eq!(Metadata::from_bytes(&bytes), Ok(meta));
        assert_eq!(Metadata::from_bytes(&bytes[..15]), Err(Violation));
    }

    /// A message with a `ProofChunkMetadata`, with pieces, with both and with
    /// neither reads back, and has the length said.
    #[test]
    fn messages_round_trip() {
        let meta = Metadata { have: 0b101, request: 0b010 };
        let mut out = [0u8; 256];
        for (metadata, pieces) in
            [(Some(meta), &[][..]), (None, &[1, 2, 3][..]), (Some(meta), &[9][..]), (None, &[][..])]
        {
            let len = write_message(&ID, metadata.as_ref(), pieces, &mut out);
            assert_eq!(len, message_len(ID.len(), metadata.is_some(), pieces.len()));
            assert_eq!(read(&out[..len]), Ok(Message { object_id: &ID, metadata, pieces }));
        }
    }

    /// The framed bytes: the length, `objectID` in field 2, then
    /// `piecesMetadata` in field 3.
    #[test]
    fn a_message_to_the_byte() {
        let meta = Metadata { have: 1, request: 2 };
        let mut out = [0u8; 69];
        assert_eq!(write_message(&ID, Some(&meta), &[], &mut out), 69);
        let mut expected = vec![68, 0x12, 48];
        expected.extend_from_slice(&ID);
        expected.extend_from_slice(&[0x1a, 16, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&out[..], &expected[..]);
    }

    /// A message that names no object is a violation: the wire has no JOIN,
    /// GRAFT or PRUNE. So is a `piecesMetadata` of another length.
    #[test]
    fn a_message_names_an_object() {
        let mut frame = Vec::new();
        encode_object_pieces(&[], &[0; METADATA_BYTES], &[], &mut frame);
        assert_eq!(read(&frame), Err(Violation));

        frame.clear();
        encode_object_pieces(&ID, &[0; METADATA_BYTES + 1], &[], &mut frame);
        assert_eq!(read(&frame), Err(Violation));
    }

    /// The node's bitmaps as `Bitvector[64]`: an index past the last has
    /// none.
    #[test]
    fn bitmaps_map_both_ways() {
        let bits = Bitmap::from_indices([0, 9, 63]);
        assert_eq!(chunk_bits(&bits), Some(1 | 1 << 9 | 1 << 63));
        assert_eq!(bitmap(1 | 1 << 9 | 1 << 63), bits);
        assert_eq!(chunk_bits(&Bitmap::EMPTY), Some(0));
        assert_eq!(chunk_bits(&Bitmap::singleton(64)), None);
        assert_eq!(chunk_bits(&Bitmap::EVERY_INDEX), Some(u64::MAX));
        assert_eq!(have_bits(&Have::offer(group(), bits)), Some(1 | 1 << 9 | 1 << 63));
    }

    /// A `have` is an offer and a holding, complete with every chunk; a
    /// `request` is a WANT; read into a part of the node's.
    #[test]
    fn a_metadata_is_the_nodes_messages() {
        let meta = Metadata { have: 0b11, request: 0b100 };
        let [offer, holding, want] = meta.messages(group());
        assert_eq!(offer, Some(ControlMessage::Have(Have::offer(group(), bitmap(0b11)))));
        assert_eq!(
            holding,
            Some(ControlMessage::Have(Have::holding(group(), bitmap(0b11), false, false)))
        );
        assert_eq!(want, Some(ControlMessage::Want(Want::direct(group(), Bitmap::singleton(2)))));
        assert_eq!(Metadata::default().messages(group()), [None, None, None]);
        let [_, holding, _] = Metadata { have: u64::MAX, request: 0 }.messages(group());
        assert!(matches!(holding, Some(ControlMessage::Have(Have { complete: true, .. }))));

        let mut parts = Vec::new();
        let mut sink = |rpc: Rpc<Vec<u8>>, _| {
            parts.push(rpc);
            false
        };
        let mut inbound = Inbound::new();
        for message in meta.messages(group()).into_iter().flatten() {
            inbound.control(message, &mut sink);
        }
        inbound.finish(&mut sink);
        assert_eq!(parts.len(), 1);
        assert_eq!((parts[0].haves.len(), parts[0].wants.len()), (2, 1));
    }
}

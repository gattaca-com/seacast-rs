//! SEACAST's message encoding (`seacast-bindings.md` §1): an encoded message
//! is `kind || body`, the body the message's SSZ. The control kinds are here;
//! a chunk's body is the frame its type's codec reads, compressed (§1.3).

use seacast_core::{
    Bitmap, Direction, Duty, Graft, GroupId, Have, InterestKind, Join, MAX_HAVE_BYTES, Prune,
    TypeId, Want,
};

pub const KIND_JOIN: u8 = 0x01;
pub const KIND_GRAFT: u8 = 0x02;
pub const KIND_PRUNE: u8 = 0x03;
pub const KIND_HAVE: u8 = 0x04;
pub const KIND_WANT: u8 = 0x05;
/// The payload's chunk (`seacast-lite.md` §2 `Chunk`), compressed.
pub const KIND_CHUNK: u8 = 0x06;

/// `GroupId`: type, key, index (LE).
pub const GROUP_BYTES: usize = 1 + 32 + 2;
const JOIN_BYTES: usize = 17;
const GRAFT_BYTES: usize = 7;
const PRUNE_BYTES: usize = 6;
/// The fixed part of `HaveMsg`: group, flags, the offset of `bits`.
const HAVE_FIXED: usize = GROUP_BYTES + 1 + 4;
/// The fixed part of `WantMsg`: group, flags, hops, the offset of `bits`.
const WANT_FIXED: usize = GROUP_BYTES + 1 + 1 + 4;
/// A bitmap's bound on the wire (`seacast-bindings.md` §1.2): 8 192 indices.
/// The core holds `MAX_HAVE_BYTES` of it; the rest must be zero.
const WIRE_BITMAP_BYTES: usize = 1024;
/// The longest encoded control message read: a WANT with a full bitmap.
pub const MAX_CONTROL: usize = 1 + WANT_FIXED + WIRE_BITMAP_BYTES;

const HAVE_OFFER: u8 = 1 << 0;
const HAVE_CLAIM_ALL: u8 = 1 << 1;
const HAVE_COMPLETE: u8 = 1 << 2;
const WANT_STANDING: u8 = 1 << 0;
const WANT_PROBE: u8 = 1 << 1;

/// A message that does not decode, or is over its kind's bound: penalised,
/// and the stream closed (§1.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Violation;

/// A control message read, its object type as the host numbers it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlMessage {
    Join(Join),
    Graft(Graft),
    Prune(Prune),
    Have(Have),
    Want(Want),
}

pub(crate) fn write_group(group: &GroupId, wire_type: u8, out: &mut [u8]) {
    out[0] = wire_type;
    out[1..33].copy_from_slice(&group.key);
    out[33..35].copy_from_slice(&group.index.to_le_bytes());
}

/// The group in `bytes` and its wire type.
pub(crate) fn read_group(bytes: &[u8]) -> Option<(u8, GroupId)> {
    let bytes: &[u8; GROUP_BYTES] = bytes.get(..GROUP_BYTES)?.try_into().ok()?;
    let key = bytes[1..33].try_into().ok()?;
    let index = u16::from_le_bytes([bytes[33], bytes[34]]);
    Some((bytes[0], GroupId::new(TypeId(bytes[0]), key, index)))
}

fn interest_byte(i: InterestKind) -> u8 {
    match i {
        InterestKind::All => 0,
        InterestKind::Derived => 1,
        InterestKind::Declared => 2,
    }
}

fn duty_byte(d: Duty) -> u8 {
    match d {
        Duty::None => 0,
        Duty::Forward => 1,
    }
}

fn direction_byte(d: Direction) -> u8 {
    match d {
        Direction::Out => 0,
        Direction::In => 1,
        Direction::Both => 2,
    }
}

fn interest(b: u8) -> Result<InterestKind, Violation> {
    match b {
        0 => Ok(InterestKind::All),
        1 => Ok(InterestKind::Derived),
        2 => Ok(InterestKind::Declared),
        _ => Err(Violation),
    }
}

fn duty(b: u8) -> Result<Duty, Violation> {
    match b {
        0 => Ok(Duty::None),
        1 => Ok(Duty::Forward),
        _ => Err(Violation),
    }
}

fn direction(b: u8) -> Result<Direction, Violation> {
    match b {
        0 => Ok(Direction::Out),
        1 => Ok(Direction::In),
        2 => Ok(Direction::Both),
        _ => Err(Violation),
    }
}

/// Writes `kind || JoinMsg` into `out` and returns its length.
pub fn encode_join(join: &Join, wire_type: u8, out: &mut [u8; MAX_CONTROL]) -> usize {
    out[0] = KIND_JOIN;
    out[1] = wire_type;
    out[2..6].copy_from_slice(&join.fork_digest);
    out[6] = interest_byte(join.interest);
    out[7..15].copy_from_slice(&join.custody_count.to_le_bytes());
    out[15] = duty_byte(join.duty);
    out[16..18].copy_from_slice(&join.colours.to_le_bytes());
    1 + JOIN_BYTES
}

/// Writes `kind || GraftMsg` into `out` and returns its length.
pub fn encode_graft(graft: &Graft, wire_type: u8, out: &mut [u8; MAX_CONTROL]) -> usize {
    out[0] = KIND_GRAFT;
    out[1] = wire_type;
    out[2..4].copy_from_slice(&graft.family.to_le_bytes());
    out[4..6].copy_from_slice(&graft.colour.to_le_bytes());
    out[6] = direction_byte(graft.direction);
    out[7] = graft.answer as u8;
    1 + GRAFT_BYTES
}

/// Writes `kind || PruneMsg` into `out` and returns its length.
pub fn encode_prune(prune: &Prune, wire_type: u8, out: &mut [u8; MAX_CONTROL]) -> usize {
    out[0] = KIND_PRUNE;
    out[1] = wire_type;
    out[2..4].copy_from_slice(&prune.family.to_le_bytes());
    out[4..6].copy_from_slice(&prune.colour.to_le_bytes());
    out[6] = direction_byte(prune.direction);
    1 + PRUNE_BYTES
}

/// Writes `kind || HaveMsg` into `out` and returns its length.
pub fn encode_have(have: &Have, wire_type: u8, out: &mut [u8; MAX_CONTROL]) -> usize {
    out[0] = KIND_HAVE;
    write_group(&have.group, wire_type, &mut out[1..1 + GROUP_BYTES]);
    out[1 + GROUP_BYTES] = (have.offer as u8 * HAVE_OFFER) |
        (have.claim_all as u8 * HAVE_CLAIM_ALL) |
        (have.complete as u8 * HAVE_COMPLETE);
    out[2 + GROUP_BYTES..1 + HAVE_FIXED].copy_from_slice(&(HAVE_FIXED as u32).to_le_bytes());
    1 + HAVE_FIXED + write_bits(&have.bits, &mut out[1 + HAVE_FIXED..])
}

/// Writes `kind || WantMsg` into `out` and returns its length.
pub fn encode_want(want: &Want, wire_type: u8, out: &mut [u8; MAX_CONTROL]) -> usize {
    out[0] = KIND_WANT;
    write_group(&want.group, wire_type, &mut out[1..1 + GROUP_BYTES]);
    out[1 + GROUP_BYTES] = (want.standing as u8 * WANT_STANDING) | (want.probe as u8 * WANT_PROBE);
    out[2 + GROUP_BYTES] = want.hops;
    out[3 + GROUP_BYTES..1 + WANT_FIXED].copy_from_slice(&(WANT_FIXED as u32).to_le_bytes());
    1 + WANT_FIXED + write_bits(&want.bits, &mut out[1 + WANT_FIXED..])
}

fn write_bits(bits: &Bitmap, out: &mut [u8]) -> usize {
    let mut bytes = [0u8; MAX_HAVE_BYTES];
    let len = bits.encode_to_slice(&mut bytes);
    out[..len].copy_from_slice(&bytes[..len]);
    len
}

/// The bitmap after a fixed part of `fixed` bytes, whose last four are its
/// offset. Bits past those the core holds name no index of any group the node
/// runs: set, they are a violation.
fn read_bits(body: &[u8], fixed: usize) -> Result<Bitmap, Violation> {
    if body.len() < fixed || body.len() > fixed + WIRE_BITMAP_BYTES {
        return Err(Violation);
    }
    let offset = u32::from_le_bytes(body[fixed - 4..fixed].try_into().map_err(|_| Violation)?);
    if offset as usize != fixed {
        return Err(Violation);
    }
    let bits = &body[fixed..];
    let (held, past) = bits.split_at(bits.len().min(MAX_HAVE_BYTES));
    if past.iter().any(|&b| b != 0) {
        return Err(Violation);
    }
    Bitmap::from_wire_bytes(held).ok_or(Violation)
}

/// Reads a control message of `kind` from `body`. `Ok(None)`: a kind that is
/// not a control message's. The object type is the wire's, for the caller to
/// map.
pub fn decode_control(kind: u8, body: &[u8]) -> Result<Option<ControlMessage>, Violation> {
    let fixed = |len: usize| if body.len() == len { Ok(()) } else { Err(Violation) };
    let u16_at = |at: usize| u16::from_le_bytes([body[at], body[at + 1]]);
    Ok(Some(match kind {
        KIND_JOIN => {
            fixed(JOIN_BYTES)?;
            ControlMessage::Join(Join {
                object_type: TypeId(body[0]),
                fork_digest: body[1..5].try_into().map_err(|_| Violation)?,
                interest: interest(body[5])?,
                custody_count: u64::from_le_bytes(body[6..14].try_into().map_err(|_| Violation)?),
                duty: duty(body[14])?,
                colours: u16_at(15),
            })
        }
        KIND_GRAFT => {
            fixed(GRAFT_BYTES)?;
            let answer = match body[6] {
                0 => false,
                1 => true,
                _ => return Err(Violation),
            };
            ControlMessage::Graft(Graft {
                object_type: TypeId(body[0]),
                family: u16_at(1),
                colour: u16_at(3),
                direction: direction(body[5])?,
                answer,
            })
        }
        KIND_PRUNE => {
            fixed(PRUNE_BYTES)?;
            ControlMessage::Prune(Prune {
                object_type: TypeId(body[0]),
                family: u16_at(1),
                colour: u16_at(3),
                direction: direction(body[5])?,
            })
        }
        KIND_HAVE => {
            let bits = read_bits(body, HAVE_FIXED)?;
            let (_, group) = read_group(body).ok_or(Violation)?;
            let flags = body[GROUP_BYTES];
            ControlMessage::Have(Have {
                group,
                bits,
                offer: flags & HAVE_OFFER != 0,
                claim_all: flags & HAVE_CLAIM_ALL != 0,
                complete: flags & HAVE_COMPLETE != 0,
            })
        }
        KIND_WANT => {
            let bits = read_bits(body, WANT_FIXED)?;
            let (_, group) = read_group(body).ok_or(Violation)?;
            let flags = body[GROUP_BYTES];
            ControlMessage::Want(Want {
                group,
                bits,
                standing: flags & WANT_STANDING != 0,
                hops: body[GROUP_BYTES + 1],
                probe: flags & WANT_PROBE != 0,
                track_promise: false,
            })
        }
        _ => return Ok(None),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn group() -> GroupId {
        GroupId::new(TypeId(0), [7; 32], 0x0102)
    }

    /// The bodies' sizes are §1.4's: 17, 7 and 6 fixed; a HAVE and a WANT are
    /// read up to 1 064 and 1 065, and written up to the core's bitmap.
    #[test]
    fn bodies_have_the_bounds_of_the_specification() {
        let mut out = [0u8; MAX_CONTROL];
        assert_eq!(encode_join(&Join::default(), 0, &mut out), 1 + 17);
        assert_eq!(encode_graft(&Graft::default(), 0, &mut out), 1 + 7);
        assert_eq!(encode_prune(&Prune::default(), 0, &mut out), 1 + 6);
        let full = Bitmap::all_bits(MAX_HAVE_BYTES as u32 * 8);
        let have = Have::holding(group(), full, false, false);
        assert_eq!(encode_have(&have, 0, &mut out), 1 + HAVE_FIXED + MAX_HAVE_BYTES);
        assert_eq!(
            encode_want(&Want::direct(group(), full), 0, &mut out),
            1 + WANT_FIXED + MAX_HAVE_BYTES
        );
        assert_eq!((HAVE_FIXED + WIRE_BITMAP_BYTES, MAX_CONTROL), (1064, 1 + 1065));

        // A spec-sized bitmap is read; a bit past what the core holds is a violation.
        let mut body = vec![0u8; WANT_FIXED + WIRE_BITMAP_BYTES];
        body[WANT_FIXED - 4..WANT_FIXED].copy_from_slice(&(WANT_FIXED as u32).to_le_bytes());
        body[WANT_FIXED] = 1;
        assert!(matches!(decode_control(KIND_WANT, &body), Ok(Some(ControlMessage::Want(_)))));
        *body.last_mut().unwrap() = 1;
        assert_eq!(decode_control(KIND_WANT, &body), Err(Violation));
    }

    /// A HAVE to the byte: group, flags, offset 40, the bitmap trimmed.
    #[test]
    fn a_have_to_the_byte() {
        let mut out = [0u8; MAX_CONTROL];
        let have = Have { claim_all: true, ..Have::offer(group(), Bitmap::from_indices([0, 9])) };
        let len = encode_have(&have, 0, &mut out);
        let mut expected = vec![KIND_HAVE, 0];
        expected.extend_from_slice(&[7; 32]);
        expected.extend_from_slice(&[0x02, 0x01, 0b011, 40, 0, 0, 0, 0b1, 0b10]);
        assert_eq!(&out[..len], &expected[..]);
    }

    #[test]
    fn control_messages_read_back() {
        let mut out = [0u8; MAX_CONTROL];
        let join = Join {
            object_type: TypeId(3),
            fork_digest: [1, 2, 3, 4],
            interest: InterestKind::Declared,
            custody_count: 9,
            duty: Duty::None,
            colours: 5,
        };
        let graft = Graft {
            object_type: TypeId(3),
            family: 2,
            colour: 4,
            direction: Direction::Both,
            answer: true,
        };
        let prune =
            Prune { object_type: TypeId(3), family: 2, colour: 4, direction: Direction::In };
        let have = Have::holding(group(), Bitmap::from_indices([1, 100]), true, true);
        let want = Want { hops: 2, probe: true, ..Want::standing(group(), Bitmap::singleton(3)) };
        let cases = [
            ControlMessage::Join(join),
            ControlMessage::Graft(graft),
            ControlMessage::Prune(prune),
            ControlMessage::Have(have),
            ControlMessage::Want(want),
        ];
        for control in cases {
            let len = match control {
                ControlMessage::Join(j) => encode_join(&j, 3, &mut out),
                ControlMessage::Graft(g) => encode_graft(&g, 3, &mut out),
                ControlMessage::Prune(p) => encode_prune(&p, 3, &mut out),
                ControlMessage::Have(h) => encode_have(&h, 0, &mut out),
                ControlMessage::Want(w) => encode_want(&w, 0, &mut out),
            };
            assert_eq!(decode_control(out[0], &out[1..len]), Ok(Some(control)));
        }
    }

    /// A body over or under its bound, a wrong offset, and an enum out of its
    /// list are violations. An unknown kind is not a control message.
    #[test]
    fn malformed_bodies_are_violations() {
        let mut out = [0u8; MAX_CONTROL];
        let len = encode_join(&Join::default(), 0, &mut out);
        assert_eq!(decode_control(KIND_JOIN, &out[1..len - 1]), Err(Violation));
        out[6] = 3;
        assert_eq!(decode_control(KIND_JOIN, &out[1..len]), Err(Violation));
        let len = encode_have(&Have::offer(group(), Bitmap::singleton(0)), 0, &mut out);
        out[1 + GROUP_BYTES + 1] = 41;
        assert_eq!(decode_control(KIND_HAVE, &out[1..len]), Err(Violation));
        let len = encode_graft(&Graft::default(), 0, &mut out);
        out[7] = 2;
        assert_eq!(decode_control(KIND_GRAFT, &out[1..len]), Err(Violation));
        assert_eq!(decode_control(0x09, &[]), Ok(None));
    }
}

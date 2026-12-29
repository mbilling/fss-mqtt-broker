//! The carry of a group's keys onto its present set, and the record that says it was
//! made (ADR 0094 D4, task T8).
//!
//! A group whose set changed has a chain: the earlier sets, whose acknowledged writes a
//! takeover still has to read. The holder carries the group forward: it lists every key
//! the members of those sets hold, takes each over, and so re-commits what they
//! acknowledged at its own epoch, on a write quorum of the present set. Then it writes a
//! record under one key of the group, naming its epoch. The record is what allows the
//! chain to be sealed, and what lets this holder, coming back at the same epoch, read
//! its own copy and no earlier set.

#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the carry that writes and reads the record comes in the next commits of this step"
    )
)]

use super::floor_key;
use crate::lease::Epoch;
use crate::lease_raft::GroupId;
use crate::placement::NUM_GROUPS;

/// The prefix of the key a group's carry record is written under.
const CARRIED_PREFIX: &str = "c/";

/// The key the record of `group`'s carry is written under: `c/` and the number of the
/// group's floor key ([`floor_key`]), so that it hashes into the group and is a key
/// like any other of it: recovered, replicated and handed over with the rest. Part of
/// the stored format.
pub(crate) fn carried_key(group: GroupId) -> &'static str {
    static KEYS: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
    let keys = KEYS.get_or_init(|| {
        let number = |group| &floor_key(group)[2..];
        let key = |group| format!("{CARRIED_PREFIX}{}", number(group));
        (0..NUM_GROUPS).map(key).collect()
    });
    &keys[usize::try_from(group % NUM_GROUPS).unwrap_or(0)]
}

/// The body of a carry record: the epoch of the log that carried, eight bytes, the
/// highest first. It says what was done before it was written, so it is true whether
/// or not the write that carries it reaches a quorum. A later holder re-commits the
/// record under its own tag and leaves the body as it is.
pub(crate) fn encode_carried(epoch: Epoch) -> Vec<u8> {
    epoch.to_be_bytes().to_vec()
}

/// The epoch a carry record names. What a later release adds after the eight bytes is
/// not read; a body shorter than eight bytes names none.
pub(crate) fn decode_carried(body: &[u8]) -> Option<Epoch> {
    body.first_chunk().map(|epoch| Epoch::from_be_bytes(*epoch))
}

#[cfg(test)]
mod tests {
    use super::{carried_key, decode_carried, encode_carried};

    /// The record's body is the epoch in eight bytes, the highest first. A body that
    /// is too short names no epoch, and what follows the eight bytes is not read: a
    /// later release can add to it.
    #[test]
    fn the_carried_record_is_eight_bytes_big_endian() {
        let body = encode_carried(0x0102_0304_0506_0708);
        assert_eq!(body, [1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(decode_carried(&body), Some(0x0102_0304_0506_0708));
        assert_eq!(decode_carried(&body[..7]), None);
        let longer = [&body[..], &[9, 9]].concat();
        assert_eq!(decode_carried(&longer), Some(0x0102_0304_0506_0708));
        assert_eq!(
            carried_key(3),
            carried_key(3 + crate::placement::NUM_GROUPS)
        );
    }
}

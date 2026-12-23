#![no_main]
//! Fuzz target: opening a gossip datagram must never panic — pre-auth.
//!
//! `SwimAuth::open` is the first thing a node does with a raw UDP datagram from anyone
//! who can reach the gossip port: the length check and the constant-time HMAC gate,
//! then, in the signed postures (v2, and v3 with a sequence), the certificate-reference
//! and signature parsing and the certificate cache. It must reject any bytes with a
//! bounded error, never panic or hang.
//!
//! Two senders reach it. One without the shared key fails the HMAC, so only the length
//! check and the gate run. One with the key (a leaked key, or a member gone bad: what
//! signed gossip exists to contain, ADR 0022) passes the gate with any body, and the
//! parsers run. Mutated bytes almost never keep a valid HMAC, and this target used to
//! open them on an unsigned node, which refuses v2 and v3 whatever their tag, so the
//! signed postures' parsers never ran. Now it seals its input itself:
//!
//! - input byte 0: its low seven bits pick the receiving node's posture (`% 3`: v1,
//!   signed, sequenced), and bit 7 set means the datagrams are sealed with the key;
//! - the rest is datagrams, each `[len u16 BE][bytes]`, opened in order on the same
//!   node, so a fingerprint in a later one can hit a certificate an earlier one put in
//!   the cache. A sealed datagram's first byte is its version, the rest its body.
//!
//! The verifier is a stand-in that accepts a signature starting with a zero byte, so
//! both the accept path (the cache) and the reject path run. It does no X.509: what is
//! fuzzed here is `swim_auth`'s own parsing, not the certificate verifier.

use std::sync::Arc;

use libfuzzer_sys::fuzz_target;
use mqtt_cluster::swim_auth::{
    GossipSign, GossipVerify, OpenReject, SwimAuth, VerifiedIdentity, KEY_LEN,
};

const KEY: [u8; KEY_LEN] = [0x5A; KEY_LEN];

/// The signed postures need a signer; opening never uses it.
struct NoSigner;

impl GossipSign for NoSigner {
    fn cert_der(&self) -> &[u8] {
        &[]
    }
    fn sign(&self, _payload: &[u8]) -> Vec<u8> {
        Vec::new()
    }
}

/// Accepts a signature whose first byte is zero; rejects any other.
struct StandInVerifier;

impl GossipVerify for StandInVerifier {
    fn verify(
        &self,
        cert_der: &[u8],
        _payload: &[u8],
        sig: &[u8],
    ) -> Result<VerifiedIdentity, OpenReject> {
        if sig.first() == Some(&0) {
            Ok(VerifiedIdentity {
                cn: format!("node-{}", cert_der.len()),
                failure_domain: None,
            })
        } else {
            Err(OpenReject::Auth)
        }
    }
}

fuzz_target!(|data: &[u8]| {
    let Some((&mode, mut rest)) = data.split_first() else {
        return;
    };
    let signed = || SwimAuth::new(&KEY).with_signing(Arc::new(NoSigner), Arc::new(StandInVerifier));
    let node = match (mode & 0x7F) % 3 {
        0 => SwimAuth::new(&KEY),
        1 => signed(),
        _ => signed().with_sequencing(),
    };
    let sealed = mode & 0x80 != 0;
    // v1, so `seal` frames the body as it is: `[1][HMAC(key, body)][body]`.
    let sealer = SwimAuth::new(&KEY);
    while !rest.is_empty() {
        let datagram = if rest.len() < 2 {
            std::mem::take(&mut rest)
        } else {
            let len = usize::from(u16::from_be_bytes([rest[0], rest[1]])).min(rest.len() - 2);
            let (datagram, tail) = rest[2..].split_at(len);
            rest = tail;
            datagram
        };
        if sealed {
            let Some((&version, body)) = datagram.split_first() else {
                continue;
            };
            // The tag covers the body only, so the version byte can be set after sealing.
            let mut framed = sealer.seal(body, false);
            framed[0] = version;
            let _ = node.open(&framed);
        } else {
            let _ = node.open(datagram);
        }
    }
});

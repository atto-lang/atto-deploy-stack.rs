//! Canonical bounded wire frames for a single-slot quorum. Decoding validates
//! syntax only; callers MUST use membership verification before admission.
use crate::phase_one::{Promise, SignedPrepare, SignedPromise, SignedAccept, SignedReceipt};
use crate::quorum_acceptor::Accepted;

pub const MAX_FRAME: usize = 173;
const MAGIC: &[u8; 4] = b"ATQ1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Frame {
    Prepare(SignedPrepare),
    Promise(SignedPromise),
    Accept(SignedAccept),
    Receipt(SignedReceipt),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecodeError { Length, Header, Kind, Flag, Ballot, Identity, Authentication }

fn ballot_ok(b: u64) -> bool { b >> 16 != 0 && b as u16 != 0 }

impl Frame {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(MAX_FRAME);
        out.extend_from_slice(MAGIC);
        match self {
            Self::Prepare(p) => {
                out.push(1);
                out.extend_from_slice(&p.domain);
                out.extend_from_slice(&p.roster);
                out.extend_from_slice(&p.ballot.to_be_bytes());
                out.extend_from_slice(&p.signature);
            }
            Self::Promise(p) => {
                out.push(2);
                out.extend_from_slice(&p.promise.domain);
                out.extend_from_slice(&p.promise.member);
                out.extend_from_slice(&p.promise.ballot.to_be_bytes());
                match p.promise.accepted {
                    None => out.push(0),
                    Some(a) => {
                        out.push(1);
                        out.extend_from_slice(&a.ballot.to_be_bytes());
                        out.extend_from_slice(&a.value);
                    }
                }
                out.extend_from_slice(&p.signature);
            }
            Self::Accept(p) => {
                out.push(3);
                out.extend_from_slice(&p.domain);
                out.extend_from_slice(&p.roster);
                out.extend_from_slice(&p.ballot.to_be_bytes());
                out.extend_from_slice(&p.value);
                out.extend_from_slice(&p.signature);
            }
            Self::Receipt(p) => {
                out.push(4);
                out.extend_from_slice(&p.domain);
                out.extend_from_slice(&p.roster);
                out.extend_from_slice(&p.member);
                out.extend_from_slice(&p.ballot.to_be_bytes());
                out.extend_from_slice(&p.value);
                out.extend_from_slice(&p.signature);
            }
        }
        out
    }

    /// Parse and authenticate with the pinned membership, before any dispatch.
    /// A verified response still requires the corresponding quorum validator.
    pub fn decode_authenticated(bytes: &[u8], membership: &crate::phase_one::Membership) -> Result<Self, DecodeError> {
        let frame = Self::decode(bytes)?;
        let ok = match &frame {
            Self::Prepare(p) => membership.verify_prepare(p),
            Self::Promise(p) => membership.verify_promise(p),
            Self::Accept(p) => membership.verify_accept(p),
            Self::Receipt(p) => membership.verify_receipt(p),
        };
        if !ok { return Err(DecodeError::Authentication); }
        Ok(frame)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        if bytes.len() < 5 || bytes.len() > MAX_FRAME { return Err(DecodeError::Length); }
        if &bytes[..4] != MAGIC { return Err(DecodeError::Header); }
        let kind = bytes[4];
        let mut r = Reader(&bytes[5..]);
        let domain = r.take::<16>()?;
        if domain == [0;16] { return Err(DecodeError::Identity); }
        let frame = match kind {
            1 => Self::Prepare(SignedPrepare {
                domain, roster: r.take()?, ballot: r.ballot()?, signature: r.take()?,
            }),
            2 => {
                let member = r.member()?;
                let ballot = r.ballot()?;
                let accepted = match r.take::<1>()?[0] {
                    0 => None,
                    1 => {
                        let prior = r.ballot()?;
                        if prior > ballot { return Err(DecodeError::Ballot); }
                        Some(Accepted { ballot: prior, value: r.take()? })
                    }
                    _ => return Err(DecodeError::Flag),
                };
                Self::Promise(SignedPromise {
                    promise: Promise { domain, member, ballot, accepted }, signature: r.take()?,
                })
            }
            3 => Self::Accept(SignedAccept {
                domain, roster: r.take()?, ballot: r.ballot()?, value: r.take()?, signature: r.take()?,
            }),
            4 => Self::Receipt(SignedReceipt {
                domain, roster: r.take()?, member: r.member()?, ballot: r.ballot()?,
                value: r.take()?, signature: r.take()?,
            }),
            _ => return Err(DecodeError::Kind),
        };
        if !r.0.is_empty() { return Err(DecodeError::Length); }
        Ok(frame)
    }
}

struct Reader<'a>(&'a [u8]);
impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        let (head, tail) = self.0.split_at_checked(N).ok_or(DecodeError::Length)?;
        self.0 = tail;
        head.try_into().map_err(|_| DecodeError::Length)
    }
    fn ballot(&mut self) -> Result<u64, DecodeError> {
        let b = u64::from_be_bytes(self.take()?);
        if !ballot_ok(b) { return Err(DecodeError::Ballot); }
        Ok(b)
    }
    fn member(&mut self) -> Result<[u8;16], DecodeError> {
        let id = self.take()?;
        if id == [0;16] { return Err(DecodeError::Identity); }
        Ok(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn authenticated_decode_rejects_tampered_frame() {
        use crate::phase_one::{test_membership, test_proposer_key};
        let m = test_membership([9;16], &[1,2,3]);
        let request = m.sign_prepare(65537, &test_proposer_key(1)).unwrap();
        let frame = Frame::Prepare(request);
        let bytes = frame.encode();
        assert_eq!(Frame::decode_authenticated(&bytes, &m), Ok(frame));
        let mut bad = bytes;
        bad[124] ^= 1;
        assert!(Frame::decode(&bad).is_ok());
        assert_eq!(Frame::decode_authenticated(&bad, &m), Err(DecodeError::Authentication));
    }

    #[test]
    fn canonical_lengths_and_truncation() {
        let domain = [9;16];
        let roster = [7;32];
        let ballot = u64::MAX;
        let signature = [3;64];
        let member = [1;16];
        let value = [8;32];
        let frames = [
            Frame::Prepare(SignedPrepare { domain, roster, ballot, signature }),
            Frame::Promise(SignedPromise { promise: Promise { domain, member, ballot, accepted: None }, signature }),
            Frame::Promise(SignedPromise { promise: Promise { domain, member, ballot, accepted: Some(Accepted { ballot: 65537, value }) }, signature }),
            Frame::Accept(SignedAccept { domain, roster, ballot, value, signature }),
            Frame::Receipt(SignedReceipt { domain, roster, member, ballot, value, signature }),
        ];
        for (frame, len) in frames.into_iter().zip([125,110,150,157,173]) {
            let mut bytes = frame.encode();
            assert_eq!(bytes.len(), len);
            assert_eq!(Frame::decode(&bytes), Ok(frame));
            for n in 0..bytes.len() { assert!(Frame::decode(&bytes[..n]).is_err()); }
            bytes.push(0);
            assert!(Frame::decode(&bytes).is_err());
        }
    }
}

//! Private-storage adapter for the independently qualified logical journal.
//! Local enrollment is trusted; certificates do not authorize actor mutations.
use crate::durable_acceptor::private_path;
use anyhow::{Result, anyhow};
use signed_quorum_reference::decision_journal::Journal;
pub use signed_quorum_reference::decision_journal::Publication;
use signed_quorum_reference::{AcceptVote, Certificate, Roster, Value};
use std::path::Path;

pub struct SignedDecision {
    journal: Journal,
}
impl SignedDecision {
    pub fn provision(
        path: &Path,
        domain: [u8; 16],
        members: &[([u8; 16], [u8; 32])],
    ) -> Result<Self> {
        let roster = Roster::new(domain, members).map_err(|e| anyhow!("invalid roster: {e:?}"))?;
        private_path(path, false)?;
        let journal =
            Journal::provision(path, roster).map_err(|e| anyhow!("decision provision: {e}"))?;
        private_path(path, true)?;
        Ok(Self { journal })
    }
    pub fn open(path: &Path, domain: [u8; 16], members: &[([u8; 16], [u8; 32])]) -> Result<Self> {
        let roster = Roster::new(domain, members).map_err(|e| anyhow!("invalid roster: {e:?}"))?;
        private_path(path, true)?;
        let journal = Journal::open(path, roster).map_err(|e| anyhow!("decision recovery: {e}"))?;
        Ok(Self { journal })
    }
    pub fn recover(&mut self) -> Result<Option<Certificate>> {
        self.journal
            .recover()
            .map_err(|e| anyhow!("decision recovery: {e}"))
    }
    pub fn publish(
        &mut self,
        ballot: u64,
        value: Value,
        votes: &[AcceptVote],
    ) -> Result<Publication> {
        self.journal
            .publish(ballot, value, votes)
            .map_err(|e| anyhow!("decision publication: {e}"))
    }
}
#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};
    use std::os::unix::fs::{PermissionsExt, symlink};
    #[test]
    fn exact_signed_decision_and_private_recovery() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let p = dir.path().join("decision.sqlite");
        let keys = [1u8, 2, 3].map(|i| SigningKey::from_bytes(&[i; 32]));
        let members: Vec<_> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| ([(i + 1) as u8; 16], k.verifying_key().to_bytes()))
            .collect();
        let roster = Roster::new([9; 16], &members).unwrap();
        let ballot = u64::MAX;
        let value = [4; 32];
        let votes: Vec<_> = (0..2)
            .map(|i| {
                let signer = [(i + 1) as u8; 16];
                AcceptVote {
                    signer,
                    ballot,
                    value,
                    signature: keys[i]
                        .sign(&roster.accept_message(signer, ballot, value))
                        .to_bytes(),
                }
            })
            .collect();
        assert!(SignedDecision::open(&p, [9; 16], &members).is_err());
        let mut j = SignedDecision::provision(&p, [9; 16], &members).unwrap();
        let Publication::New(cert) = j.publish(ballot, value, &votes).unwrap() else {
            panic!("new decision")
        };
        drop(j);
        assert!(SignedDecision::open(&p, [8; 16], &members).is_err());
        let mut j = SignedDecision::open(&p, [9; 16], &members).unwrap();
        assert_eq!(j.recover().unwrap(), Some(cert));
        assert_eq!(
            j.publish(ballot, value, &votes).unwrap(),
            Publication::Replay(cert)
        );
        drop(j);
        let alias = dir.path().join("alias.sqlite");
        symlink(&p, &alias).unwrap();
        assert!(SignedDecision::open(&alias, [9; 16], &members).is_err());
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(SignedDecision::open(&p, [9; 16], &members).is_err());
    }
}

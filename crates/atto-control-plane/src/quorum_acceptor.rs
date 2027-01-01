//! Pure single-slot acceptor transitions, not a networked consensus service.
//! A caller must serialize transitions and durably commit the returned state
//! before sending any acknowledgment. Never acknowledge a stale snapshot.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Accepted {
    pub ballot: u64,
    pub value: [u8; 32],
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Acceptor {
    promised: u64,
    accepted: Option<Accepted>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reject {
    ZeroBallot,
    StaleBallot,
    ConflictingValue,
    InvalidSnapshot,
}

impl Acceptor {
    pub fn restore(promised: u64, accepted: Option<Accepted>) -> Result<Self, Reject> {
        if accepted.is_some_and(|a| a.ballot == 0 || a.ballot > promised) {
            return Err(Reject::InvalidSnapshot);
        }
        Ok(Self { promised, accepted })
    }

    pub fn promised(self) -> u64 {
        self.promised
    }

    pub fn accepted(self) -> Option<Accepted> {
        self.accepted
    }

    /// Return next durable state; only its committed accepted value may be reported.
    pub fn prepare(self, ballot: u64) -> Result<Self, Reject> {
        self.check(ballot)?;

        Ok(Self {
            promised: ballot,
            ..self
        })
    }

    /// A single globally unique ballot must never accept two different values.
    pub fn accept(self, ballot: u64, value: [u8; 32]) -> Result<Self, Reject> {
        self.check(ballot)?;

        if self
            .accepted
            .is_some_and(|a| a.ballot == ballot && a.value != value)
        {
            return Err(Reject::ConflictingValue);
        }
        Ok(Self {
            promised: ballot,
            accepted: Some(Accepted { ballot, value }),
        })
    }

    fn check(self, ballot: u64) -> Result<(), Reject> {
        if ballot == 0 {
            Err(Reject::ZeroBallot)
        } else if ballot < self.promised {
            Err(Reject::StaleBallot)
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn promise_rejects_old_accept_and_prepare_after_restore() {
        let a = Acceptor::default().prepare(2).unwrap();
        let a = Acceptor::restore(a.promised(), a.accepted()).unwrap();
        assert_eq!(a.accept(1, [1; 32]), Err(Reject::StaleBallot));
        assert_eq!(a.prepare(1), Err(Reject::StaleBallot));
        assert_eq!(a.accepted(), None);
    }

    #[test]
    fn accepted_value_survives_prepare_and_replay() {
        let a = Acceptor::default().accept(1, [1; 32]).unwrap();
        assert_eq!(a.accept(1, [1; 32]), Ok(a));
        assert_eq!(a.accept(1, [2; 32]), Err(Reject::ConflictingValue));
        let b = a.prepare(2).unwrap();
        assert_eq!(b.accepted(), a.accepted());
        assert_eq!(b.accept(1, [1; 32]), Err(Reject::StaleBallot));
        assert_eq!(b.accept(2, [1; 32]).unwrap().promised(), 2);
    }

    #[test]
    fn reject_malformed_snapshot_and_zero_ballot() {
        let a = Acceptor::default();
        assert_eq!(a.prepare(0), Err(Reject::ZeroBallot));
        assert_eq!(a.accept(0, [0; 32]), Err(Reject::ZeroBallot));
        for ballot in [0, 2] {
            assert_eq!(
                Acceptor::restore(
                    1,
                    Some(Accepted {
                        ballot,
                        value: [1; 32]
                    })
                ),
                Err(Reject::InvalidSnapshot)
            );
        }
    }

    #[test]
    fn maximum_ballot_never_wraps() {
        let a = Acceptor::default().prepare(u64::MAX).unwrap();
        assert_eq!(a.prepare(1), Err(Reject::StaleBallot));
        assert_eq!(a.prepare(u64::MAX), Ok(a));
    }
}

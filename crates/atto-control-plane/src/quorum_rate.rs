//! Shared process-local pre-authentication request budgets. A peer entry is
//! retained until fully replenished, even after disconnect; a full table
//! rejects new peers instead of evicting depleted budgets.
use std::{collections::{BTreeMap, BTreeSet}, net::IpAddr, sync::{Arc, Mutex}, time::{Duration, Instant}};

const SCALE: u128 = 1_000_000_000;
pub const MAX_PEERS: usize = 4096;
pub const MAX_RATE: u32 = 1_000_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RateError { Configuration, Global, Peer, TableFull, Unavailable }

#[derive(Clone, Copy)]
pub struct Budget { burst: u32, per_second: u32 }
impl Budget {
    pub fn new(burst: u32, per_second: u32) -> Result<Self, RateError> {
        if burst == 0 || burst > MAX_RATE || per_second == 0 || per_second > MAX_RATE {
            return Err(RateError::Configuration);
        }
        Ok(Self { burst, per_second })
    }
    fn capacity(self) -> u128 { u128::from(self.burst) * SCALE }
}
#[derive(Clone, Copy)]
struct Bucket { credit: u128, last: Instant }
impl Bucket {
    fn full(budget: Budget, now: Instant) -> Self {
        Self { credit: budget.capacity(), last: now }
    }
    fn replenish(&mut self, budget: Budget, now: Instant) {
        if let Some(elapsed) = now.checked_duration_since(self.last) {
            self.credit = self.credit.saturating_add(
                elapsed.as_nanos().saturating_mul(u128::from(budget.per_second))
            ).min(budget.capacity());
            self.last = now;
        }
    }
}
#[derive(Clone, Copy)]
struct PeerEntry { bucket: Bucket, full_at: Instant }
struct State {
    global: Bucket,
    peers: BTreeMap<IpAddr, PeerEntry>,
    expiry: BTreeSet<(Instant, IpAddr)>,
}
fn full_at(bucket: Bucket, budget: Budget) -> Option<Instant> {
    let debt = budget.capacity() - bucket.credit;
    let nanos = debt.div_ceil(u128::from(budget.per_second));
    bucket.last.checked_add(Duration::from_nanos(u64::try_from(nanos).ok()?))
}
struct Inner { global: Budget, peer: Budget, max_peers: usize, state: Mutex<State> }

/// Clones share accounting. Use a single instance across all admitted sockets.
/// This bounds attempted frames, including malformed or unauthenticated ones.
#[derive(Clone)]
pub struct RequestGate(Arc<Inner>);
impl RequestGate {
    pub fn new(global: Budget, peer: Budget, max_peers: usize) -> Result<Self, RateError> {
        if max_peers == 0 || max_peers > MAX_PEERS { return Err(RateError::Configuration); }
        Ok(Self(Arc::new(Inner {
            global, peer, max_peers,
            state: Mutex::new(State { global: Bucket::full(global, Instant::now()), peers: BTreeMap::new(), expiry: BTreeSet::new() }),
        })))
    }
    pub(crate) fn charge(&self, ip: IpAddr) -> Result<(), RateError> {
        let mut state = self.0.state.lock().map_err(|_| RateError::Unavailable)?;
        // Sample after acquiring the lock; no stale timestamp can regress a bucket.
        let now = Instant::now();
        self.charge_locked(&mut state, ip, now)
    }
    fn charge_locked(&self, state: &mut State, ip: IpAddr, now: Instant) -> Result<(), RateError> {
        let ip = match ip { IpAddr::V6(v) => v.to_ipv4_mapped().map_or(ip, IpAddr::V4), _ => ip };
        if now < state.global.last { return Err(RateError::Global); }
        state.global.replenish(self.0.global, now);
        if state.global.credit < SCALE { return Err(RateError::Global); }
        let previous = state.peers.get(&ip).copied();
        let mut peer = previous.map_or_else(|| Bucket::full(self.0.peer, now), |p| p.bucket);
        peer.replenish(self.0.peer, now);
        if peer.credit < SCALE { return Err(RateError::Peer); }
        if now < peer.last { return Err(RateError::Unavailable); }
        peer.credit -= SCALE;
        let deadline = full_at(peer, self.0.peer).ok_or(RateError::Unavailable)?;

        // At most one indexed expiry is examined on table pressure. No scan,
        // stale heap records, or eviction of a partially replenished bucket.
        let evict = if previous.is_none() && state.peers.len() >= self.0.max_peers {
            let &(when, victim) = state.expiry.first().ok_or(RateError::Unavailable)?;
            if when > now { return Err(RateError::TableFull); }
            let entry = state.peers.get(&victim).ok_or(RateError::Unavailable)?;
            if entry.full_at != when { return Err(RateError::Unavailable); }
            Some((when, victim))
        } else { None };

        if let Some(prior) = previous {
            if !state.expiry.remove(&(prior.full_at, ip)) { return Err(RateError::Unavailable); }
        }
        if let Some((when, victim)) = evict {
            state.expiry.remove(&(when, victim));
            state.peers.remove(&victim);
        }
        state.peers.insert(ip, PeerEntry { bucket: peer, full_at: deadline });
        state.expiry.insert((deadline, ip));
        state.global.credit -= SCALE;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn ip(n: u8) -> IpAddr { std::net::Ipv4Addr::new(192,0,2,n).into() }
    #[test]
    fn reconnect_alias_and_full_table_cannot_reset_debt() {
        let gate = RequestGate::new(Budget::new(8,1).unwrap(), Budget::new(1,1).unwrap(), 1).unwrap();
        let mut s = gate.0.state.lock().unwrap();
        let t = s.global.last;
        assert_eq!(gate.charge_locked(&mut s, ip(1), t), Ok(()));
        let mapped = "::ffff:192.0.2.1".parse().unwrap();
        assert_eq!(gate.charge_locked(&mut s, mapped, t), Err(RateError::Peer));
        assert_eq!(gate.charge_locked(&mut s, ip(2), t), Err(RateError::TableFull));
        assert_eq!(gate.charge_locked(&mut s, ip(2), t + Duration::from_millis(999)), Err(RateError::TableFull));
        assert_eq!(gate.charge_locked(&mut s, ip(2), t + Duration::from_secs(1)), Ok(()));
        assert_eq!(s.peers.len(), 1);
    }
    #[test]
    fn index_stays_bounded_and_evicts_only_full_entries() {
        let gate = RequestGate::new(Budget::new(100,100).unwrap(), Budget::new(2,1).unwrap(), 2).unwrap();
        let mut s = gate.0.state.lock().unwrap();
        let t = s.global.last;
        assert!(gate.charge_locked(&mut s, ip(1), t).is_ok());
        assert!(gate.charge_locked(&mut s, ip(1), t).is_ok());
        assert!(gate.charge_locked(&mut s, ip(2), t).is_ok());
        assert_eq!(gate.charge_locked(&mut s, ip(3), t + Duration::from_millis(999)), Err(RateError::TableFull));
        assert!(gate.charge_locked(&mut s, ip(3), t + Duration::from_secs(1)).is_ok());
        assert!(s.peers.contains_key(&ip(1)));
        assert!(!s.peers.contains_key(&ip(2)));
        assert_eq!(s.expiry.len(), s.peers.len());
        for (&id, entry) in &s.peers {
            assert!(s.expiry.contains(&(entry.full_at, id)));
        }
    }
    #[test]
    fn atomic_debit_fractional_refill_and_regression() {
        let gate = RequestGate::new(Budget::new(1,2).unwrap(), Budget::new(1,2).unwrap(), 2).unwrap();
        let mut s = gate.0.state.lock().unwrap();
        let t = s.global.last;
        assert!(gate.charge_locked(&mut s, ip(1), t).is_ok());
        assert_eq!(gate.charge_locked(&mut s, ip(2), t + Duration::from_millis(250)), Err(RateError::Global));
        assert_eq!(s.peers.len(), 1);
        assert_eq!(s.global.credit, SCALE / 2);
        assert_eq!(gate.charge_locked(&mut s, ip(2), t), Err(RateError::Global));
        assert!(gate.charge_locked(&mut s, ip(2), t + Duration::from_millis(500)).is_ok());
        assert_eq!(s.global.credit, 0);
    }
}

//! Fail-fast connection admission. Peer identity is the kernel-observed IP,
//! not an authenticated member. This is a resource bound, not authorization.
use crate::{phase_one::Membership, quorum_stream::{self, StreamError}, quorum_wire::Frame};
use std::{collections::BTreeMap, net::IpAddr, sync::{Arc, Mutex}, time::Duration};
use tokio::net::TcpStream;

pub const MAX_CONNECTIONS: usize = 65_535;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionError { Configuration, GlobalLimit, PeerLimit, Unavailable, PeerAddress }

#[derive(Clone)]
pub struct ConnectionGate(Arc<Inner>);
struct Inner {
    global: usize,
    per_ip: usize,
    state: Mutex<State>,
}
#[derive(Default)]
struct State {
    active: usize,
    peers: BTreeMap<IpAddr, usize>,
}

fn canonical(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
        _ => ip,
    }
}

impl ConnectionGate {
    pub fn new(global: usize, per_ip: usize) -> Result<Self, AdmissionError> {
        if global == 0 || global > MAX_CONNECTIONS || per_ip == 0 || per_ip > global {
            return Err(AdmissionError::Configuration);
        }
        Ok(Self(Arc::new(Inner { global, per_ip, state: Mutex::new(State::default()) })))
    }

    fn acquire(&self, peer: IpAddr) -> Result<Permit, AdmissionError> {
        let peer = canonical(peer);
        let mut state = self.0.state.lock().map_err(|_| AdmissionError::Unavailable)?;
        if state.active >= self.0.global { return Err(AdmissionError::GlobalLimit); }
        if state.peers.get(&peer).copied().unwrap_or(0) >= self.0.per_ip {
            return Err(AdmissionError::PeerLimit);
        }
        *state.peers.entry(peer).or_default() += 1;
        state.active += 1;
        Ok(Permit { inner: self.0.clone(), peer })
    }

    /// Use one shared gate per listener or process, before spawning tasks.
    /// Rejected sockets are dropped immediately; no waiting queue.
    pub fn admit(&self, stream: TcpStream) -> Result<AdmittedStream, AdmissionError> {
        let ip = stream.peer_addr().map_err(|_| AdmissionError::PeerAddress)?.ip();
        let permit = self.acquire(ip)?;
        Ok(AdmittedStream { stream, permit })
    }
}

struct Permit {
    inner: Arc<Inner>,
    peer: IpAddr,
}
impl Drop for Permit {
    fn drop(&mut self) {
        // A poisoned gate remains closed to new admission.
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = state.peers.get_mut(&self.peer) {
            if *count > 0 {
                *count -= 1;
                if *count == 0 { state.peers.remove(&self.peer); }
                state.active -= 1;
            }
        }
    }
}

/// Non-cloneable owned socket and its quota permit. No raw stream extraction.
/// The permit bounds admitted work; kernel socket lifetime and pending accepts
/// are separate resource limits, including during cancellation.
pub struct AdmittedStream {
    stream: TcpStream,
    permit: Permit,
}
#[derive(Debug)]
pub enum LimitedReceiveError { Rate(crate::quorum_rate::RateError), Stream(StreamError) }

impl AdmittedStream {
    /// Charge an attempted frame before reading any untrusted bytes.
    /// Rate rejection consumes the owned socket and releases its permit.
    pub async fn receive_limited(self, gate: &crate::quorum_rate::RequestGate, membership: &Membership, deadline: Duration) -> Result<(Self, Frame), LimitedReceiveError> {
        gate.charge(self.permit.peer).map_err(LimitedReceiveError::Rate)?;
        self.receive(membership, deadline).await.map_err(LimitedReceiveError::Stream)
    }

    pub async fn receive(self, membership: &Membership, deadline: Duration) -> Result<(Self, Frame), StreamError> {
        let Self { stream, permit } = self;
        let (stream, frame) = quorum_stream::receive(stream, membership, deadline).await?;
        Ok((Self { stream, permit }, frame))
    }
    pub async fn send(self, membership: &Membership, frame: &Frame, deadline: Duration) -> Result<Self, StreamError> {
        let Self { stream, permit } = self;
        let stream = quorum_stream::send(stream, membership, frame, deadline).await?;
        Ok(Self { stream, permit })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{net::{Ipv4Addr, Ipv6Addr}, sync::Barrier, thread};
    fn ip(n: u8) -> IpAddr { IpAddr::V4(Ipv4Addr::new(192,0,2,n)) }

    #[test]
    fn limits_normalization_and_release() {
        let gate = ConnectionGate::new(2, 1).unwrap();
        let a = gate.acquire(ip(1)).unwrap();
        let mapped = IpAddr::V6(Ipv6Addr::from([0,0,0,0,0,0,0,0,0,0,255,255,192,0,2,1]));
        assert!(matches!(gate.acquire(mapped), Err(AdmissionError::PeerLimit)));
        let b = gate.acquire(ip(2)).unwrap();
        assert!(matches!(gate.acquire(ip(3)), Err(AdmissionError::GlobalLimit)));
        drop(a);
        let c = gate.acquire(mapped).unwrap();
        drop((b,c));
        let state = gate.0.state.lock().unwrap();
        assert_eq!(state.active, 0);
        assert!(state.peers.is_empty());
    }

    #[test]
    fn concurrent_admission_never_exceeds_capacity() {
        let gate = ConnectionGate::new(3, 3).unwrap();
        let ready = Arc::new(Barrier::new(16));
        let done = Arc::new(Barrier::new(16));
        let threads: Vec<_> = (0..16).map(|_| {
            let (gate, ready, done) = (gate.clone(), ready.clone(), done.clone());
            thread::spawn(move || {
                ready.wait();
                let permit = gate.acquire(ip(1)).ok();
                done.wait();
                permit.is_some()
            })
        }).collect();
        assert_eq!(threads.into_iter().map(|t| t.join().unwrap()).filter(|x| *x).count(), 3);
        assert_eq!(gate.0.state.lock().unwrap().active, 0);
    }

    #[tokio::test]
    async fn invalid_limited_frame_releases_connection() {
        use crate::quorum_rate::{Budget, RequestGate};
        use tokio::{net::TcpListener, io::AsyncWriteExt};
        let connections = ConnectionGate::new(1,1).unwrap();
        // One token, refill at one per second. Use a direct invalid frame so
        // no network delay is needed to consume the first token.
        let rate = RequestGate::new(Budget::new(1,1).unwrap(), Budget::new(1,1).unwrap(), 1).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let server = connections.admit(listener.accept().await.unwrap().0).unwrap();
        client.write_all(&0u16.to_be_bytes()).await.unwrap();
        let m = crate::phase_one::test_membership([9;16], &[1,2,3]);
        assert!(matches!(server.receive_limited(&rate, &m, Duration::from_secs(2)).await,
            Err(LimitedReceiveError::Stream(StreamError::Length))));
        assert_eq!(connections.0.state.lock().unwrap().active, 0);
        // Deterministic budget debt is covered by quorum_rate unit tests.
        // This integration check only asserts immediate release and reuse.
        let _second = TcpStream::connect(addr).await.unwrap();
        let server = connections.admit(listener.accept().await.unwrap().0).unwrap();
        drop(server);
        assert_eq!(connections.0.state.lock().unwrap().active, 0);
    }

    #[tokio::test]
    async fn cancelled_receive_releases_connection_slot() {
        use tokio::net::TcpListener;
        let gate = ConnectionGate::new(1,1).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _client = TcpStream::connect(addr).await.unwrap();
        let admitted = gate.admit(listener.accept().await.unwrap().0).unwrap();
        let m = crate::phase_one::test_membership([9;16], &[1,2,3]);
        let result = tokio::time::timeout(Duration::from_millis(10),
            admitted.receive(&m, Duration::from_secs(2))).await;
        assert!(result.is_err());
        assert_eq!(gate.0.state.lock().unwrap().active, 0);
        let _client = TcpStream::connect(addr).await.unwrap();
        assert!(gate.admit(listener.accept().await.unwrap().0).is_ok());
    }
}

"""Independent connection quota reference; not Rust execution."""
import ipaddress, threading, concurrent.futures, socket, itertools

class Gate:
    def __init__(self, global_limit, peer_limit):
        assert 0 < peer_limit <= global_limit <= 65535
        self.global_limit, self.peer_limit = global_limit, peer_limit
        self.active, self.peers, self.lock = 0, {}, threading.Lock()
    def acquire(self, ip):
        ip = ipaddress.ip_address(ip)
        if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped:
            ip = ip.ipv4_mapped
        with self.lock:
            if self.active >= self.global_limit or self.peers.get(ip, 0) >= self.peer_limit:
                return None
            self.active += 1
            self.peers[ip] = self.peers.get(ip, 0) + 1
            return Permit(self, ip)

class Permit:
    def __init__(self, gate, ip):
        self.gate, self.ip = gate, ip
    def close(self):
        gate = self.gate
        with gate.lock:
            if self.gate is None:
                return
            gate.active -= 1
            gate.peers[self.ip] -= 1
            if not gate.peers[self.ip]:
                del gate.peers[self.ip]
            self.gate = None

def main():
    races = 0
    for g, p in [(1,1),(3,1),(3,2),(3,3),(8,4),(8,8)]:
        for same in [True, False]:
            for _ in range(8):
                gate = Gate(g,p)
                start, hold = threading.Barrier(16), threading.Barrier(16)
                def worker(i):
                    start.wait()
                    permit = gate.acquire('192.0.2.1' if same else f'192.0.2.{i+1}')
                    hold.wait()
                    if permit is not None:
                        permit.close()
                    return permit is not None
                with concurrent.futures.ThreadPoolExecutor(16) as pool:
                    assert sum(pool.map(worker, range(16))) == (min(g,p) if same else g)
                assert gate.active == 0 and gate.peers == {}
                races += 1
    gate = Gate(2,1)
    a = gate.acquire('192.0.2.1')
    assert a and gate.acquire('::ffff:192.0.2.1') is None
    b = gate.acquire('192.0.2.2')
    assert b and gate.acquire('192.0.2.3') is None
    a.close(); a = gate.acquire('::ffff:192.0.2.1'); assert a
    a.close(); b.close()
    for i in range(1, 4097):
        permit = gate.acquire(ipaddress.IPv4Address(0xc6120000+i))
        assert permit and len(gate.peers)==1
        permit.close(); assert not gate.peers
    # Kernel-observed peer IP, real loopback TCP connections.
    with socket.socket() as listener:
        listener.bind(('127.0.0.1',0)); listener.listen(4)
        with socket.create_connection(listener.getsockname()) as c1, socket.create_connection(listener.getsockname()) as c2:
            s1, p1 = listener.accept(); s2, p2 = listener.accept()
            try:
                a = gate.acquire(p1[0]); assert a
                assert gate.acquire(p2[0]) is None
                s1.close(); a.close()
                b = gate.acquire(p2[0]); assert b
                s2.close(); b.close()
            finally:
                s1.close(); s2.close()
    assert gate.active == 0 and not gate.peers
    print(dict(concurrent_batches=races, concurrent_attempts=races*16, churn=4096, mapped_alias=True, loopback_quota=True))
if __name__ == '__main__': main()

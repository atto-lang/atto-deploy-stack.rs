# Atto application ingress on 50 bare-metal workers

One IPv4 VIP, two directly connected eBGP routers sharing a peer ASN,
one MetalLB speaker and one application pod per selected worker.
ECMP assigns connections. The application still needs to locate the actor
owner and forward messages through its runtime. Never expose the supervisor
or operator console through this Service.

## Before rollout

* Use a dedicated MetalLB installation (schema target v0.15.2) with BGP enabled.
  Inventory existing peers, advertisements and pools first. A catch-all
  advertisement can also export to newly created peers. Do not apply to a
  shared installation without reviewing all route exports and name collisions.
* Reserve a free routed VIP outside DHCP, node, pod and Service ranges.
  Configure both routers to accept only this VIP /32 from the selected
  workers, with ECMP width of at least 50 on each router. Verify upstream
  routing to both routers. A lower hardware limit can leave workers idle.
  Expect 100 established sessions at full capacity.
* Preselect workers using the node label atto.dev/edge=true. Check taints,
  available resources, speaker coverage and external load balancer exclusions.
  Begin on two staging nodes with a separate staging VIP. Increase the
  labeled group gradually after health and route checks.
* Provide an existing dedicated namespace and TLS Secret atto-edge-tls.
  The supplied non-root application image must read tls.crt and tls.key
  in /etc/atto/tls, serve HTTPS on 8443 and return 200 on /readyz only
  while able to serve traffic. Restrict this path to application health.
  Handle SIGTERM and drain within 60 seconds. Size requests for the workload.
  Check firewall rules including any automatically allocated NodePorts.
  This profile assumes a trusted peering network.

## Render and inspect

Set the shell variables below from site inventory. IMAGE must include
registry, repository and SHA-256 digest. Python 3.9+ uses only the standard
library. The renderer and placement check do not write to the cluster.

```sh
set -eu
python3 -m unittest -v
python3 edge.py render "$NS" "$IMAGE" "$VIP" "$ROUTER_A" "$ROUTER_B" \
  "$WORKER_ASN" "$ROUTER_ASN" > edge.json
kubectl --context "$CTX" get nodes -l atto.dev/edge=true -o wide
kubectl --context "$CTX" apply --dry-run=server -f edge.json
```

Review the rendered List before applying. Server dry-run checks admission
but cannot prove reachability or simulate interactions among new resources.

```sh
kubectl --context "$CTX" apply -f edge.json
kubectl --context "$CTX" -n "$NS" rollout status daemonset/atto-edge --timeout=10m
kubectl --context "$CTX" -n "$NS" get service atto-edge -o wide
python3 edge.py check "$CTX" "$NS" --expected 50
```

Use --expected 2 for the staging pair. The check compares distinct ready,
non-terminating endpoint node names with labeled workers across EndpointSlices.
Multiple endpoints on one node count once. Verify the allocated VIP separately.

## Staging acceptance and rollback

1. Inspect both routers' forwarding tables for the /32 and the expected
   distinct next hops. Check MetalLB events for rejected configuration.
2. From multiple external clients open fresh TLS connections with the real
   hostname and verify distribution in per-node application metrics.
   Long-lived connections may produce uneven request counts.
3. Mark one application unready in staging. Verify its route disappears on
   both routers and new requests reach surviving nodes. Restore readiness
   and confirm the route returns. Test loss of each router separately.
   Record convergence times and connection resets. Retry mutations only
   with application-level idempotency.
4. For removal, move traffic away and drain. Delete the Service first,
   confirm /32 withdrawal on both routers, then remove this installation's
   remaining objects. Keep existing Secrets and worker labels intact.

```sh
kubectl --context "$CTX" -n "$NS" delete service atto-edge
# After confirming withdrawal, using the original dedicated installation manifest
kubectl --context "$CTX" delete --ignore-not-found -f edge.json
```

## Check both forwarding tables

For the directly connected IPv4 profile where each worker's InternalIP is
its BGP next hop, export the installed forwarding entry from each router.
Normalize each to a separate JSON file like this two-worker example.
Use the actual observation time in Unix seconds for captured_at.

```json
{"router":"192.0.2.201","prefix":"192.0.2.200/32","captured_at":1797000000,
 "next_hops":["192.0.2.1","192.0.2.2"]}
```

```sh
python3 audit.py "$CTX" "$NS" "$VIP" "$ROUTER_A" "$ROUTER_B" a.json b.json --expected 50
```

The audit reads Kubernetes and compares the supplied snapshots with ready
workers, Service identity, VIP, port and IPv4 EndpointSlices. It rejects
snapshots older than 60 seconds or dated in the future. Use synchronized
clocks. The reports must come from a trusted operator or collector. This
tool cannot authenticate their contents, query the routers or establish
that packets actually flow. Recheck after convergence.

## Local forwarding experiment

Run python3 -m unittest -v with Python 3.9+ and OpenSSL 1.1.1+ on PATH.
The forwarding test creates a temporary certificate, 50 loopback TLS
listeners in one process and a fixed keyed receiver in another process.
It tests cross-ingress retries, conflicting payloads, stale epochs,
misdirected keys and exhausted hop budgets. See the proposed
[Atto Theater routing contract](https://github.com/atto-lang/atto-spec/pull/853).
This Python fixture uses server-authenticated TLS, a synthetic protocol and
volatile state. It provides no runtime adapter, durable deduplication,
client authorization, owner election, BGP or HTTP qualification.

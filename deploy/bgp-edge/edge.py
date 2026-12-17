"""Render isolated Atto application ingress or check its live endpoint placement."""
import argparse
import ipaddress
import json
import re
import subprocess

APP = "atto-edge"
LABEL = {"app.kubernetes.io/name": APP}
WORKERS = {"atto.dev/edge": "true"}
METAL = "metallb-system"


def render(namespace, image, vip, routers, local_asn, peer_asn):
    if not re.fullmatch(r"[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?", namespace):
        raise ValueError("invalid namespace")
    if namespace == METAL or namespace.startswith("kube-"):
        raise ValueError("use a dedicated application namespace")
    if not re.fullmatch(r"[a-z0-9][a-z0-9.:-]*/[a-z0-9._/-]+@sha256:[0-9a-f]{64}", image):
        raise ValueError("supply a registry/repository@sha256 digest")
    addresses = [ipaddress.IPv4Address(x) for x in [vip, *routers]]
    if len(routers) != 2 or len(set(addresses)) != 3 or any(
        a.is_multicast or a.is_unspecified or a.is_loopback or a.is_link_local
        or a.is_reserved for a in addresses
    ):
        raise ValueError("need a distinct IPv4 VIP and two unicast peers")
    if local_asn == peer_asn or not all(1 <= x <= 4294967294 and x not in
                                       (23456, 65535) for x in (local_asn, peer_asn)):
        raise ValueError("invalid eBGP ASNs")

    def resource(kind, spec, name=APP, version="metallb.io/v1beta1", ns=METAL):
        return dict(apiVersion=version, kind=kind, spec=spec,
                    metadata=dict(name=name, namespace=ns, labels=LABEL))

    container = dict(
        name="server", image=image, ports=[dict(name="https", containerPort=8443)],
        readinessProbe=dict(httpGet=dict(scheme="HTTPS", path="/readyz", port="https"),
                            periodSeconds=3, timeoutSeconds=2, failureThreshold=2),
        securityContext=dict(allowPrivilegeEscalation=False, capabilities=dict(drop=["ALL"])),
        resources=dict(requests=dict(cpu="250m", memory="256Mi")),
        volumeMounts=[dict(name="tls", mountPath="/etc/atto/tls", readOnly=True)])
    pod = dict(nodeSelector=WORKERS, automountServiceAccountToken=False,
               securityContext=dict(runAsNonRoot=True, seccompProfile=dict(type="RuntimeDefault")),
               terminationGracePeriodSeconds=60, containers=[container],
               volumes=[dict(name="tls", secret=dict(secretName="atto-edge-tls"))])
    workload = resource("DaemonSet", dict(
        selector=dict(matchLabels=LABEL), minReadySeconds=10,
        updateStrategy=dict(type="RollingUpdate", rollingUpdate=dict(maxUnavailable=1)),
        template=dict(metadata=dict(labels=LABEL), spec=pod)), APP, "apps/v1", namespace)
    nodes = [dict(matchLabels=WORKERS)]
    peers = [resource("BGPPeer", dict(myASN=local_asn, peerASN=peer_asn,
                                      peerAddress=ip, nodeSelectors=nodes),
                      APP + "-" + suffix, "metallb.io/v1beta2")
             for ip, suffix in zip(routers, "ab")]
    pool = resource("IPAddressPool", dict(
        addresses=[vip + "/32"], autoAssign=False,
        serviceAllocation=dict(namespaces=[namespace], serviceSelectors=[dict(matchLabels=LABEL)])))
    advert = resource("BGPAdvertisement", dict(ipAddressPools=[APP], nodeSelectors=nodes,
                                               peers=[p["metadata"]["name"] for p in peers]))
    service = resource("Service", dict(type="LoadBalancer", externalTrafficPolicy="Local",
                                       selector=LABEL, ports=[dict(name="https", port=443,
                                                                  targetPort="https")]),
                       APP, "v1", namespace)
    service["metadata"]["annotations"] = {"metallb.io/address-pool": APP}
    return dict(apiVersion="v1", kind="List", items=[workload, pool, *peers, advert, service])


def check(nodes, slices, expected):
    workers = {n["metadata"]["name"] for n in nodes["items"]}
    ready = {e.get("nodeName") for s in slices["items"] for e in s["endpoints"]
             if e.get("conditions", {}).get("ready") is True
             and not e["conditions"].get("terminating")}
    if expected < 1 or len(workers) != expected or ready != workers:
        raise ValueError(f"expected {expected}, selected {len(workers)}, "
                         f"missing {workers-ready}, unexpected {ready-workers}")
    print(f"{expected} workers with ready local endpoints")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("render")
    for name in ("namespace", "image", "vip"):
        build.add_argument(name)
    build.add_argument("routers", nargs=2)
    build.add_argument("local_asn", type=int)
    build.add_argument("peer_asn", type=int)
    verify = commands.add_parser("check")
    verify.add_argument("context")
    verify.add_argument("namespace")
    verify.add_argument("--expected", type=int, default=50)
    args = vars(parser.parse_args())
    try:
        if args.pop("command") == "render":
            print(json.dumps(render(**args), indent=2))
        else:
            def get(resource_type, selector):
                return json.loads(subprocess.check_output([
                    "kubectl", "--context", args["context"], "-n", args["namespace"],
                    "get", resource_type, "-l", selector, "-o", "json"]))
            check(get("nodes", "atto.dev/edge=true"),
                  get("endpointslices.discovery.k8s.io", "kubernetes.io/service-name=" + APP),
                  args["expected"])
    except ValueError as error:
        parser.error(str(error))

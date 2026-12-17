"""Compare a dedicated IPv4 edge Service with two normalized forwarding tables."""
import argparse
import ipaddress
import json
import subprocess
import time

from edge import APP, LABEL, check


def require(ok, message):
    if not ok:
        raise ValueError(message)


def audit(nodes, service, slices, reports, vip, routers, expected, now):
    ipaddress.IPv4Address(vip)
    require(len(routers) == 2 and len(set(routers + [vip])) == 3, "need two distinct peers")
    for router in routers:
        ipaddress.IPv4Address(router)
    spec = service["spec"]
    require(spec["type"] == "LoadBalancer" and spec["externalTrafficPolicy"] == "Local"
            and spec["selector"] == LABEL, "unexpected Service routing")
    require(any(p["port"] == 443 and p["targetPort"] == "https" and p["protocol"] == "TCP"
                for p in spec["ports"]), "missing HTTPS Service port")
    ingress = service["status"]["loadBalancer"]["ingress"]
    require([i.get("ip") for i in ingress] == [vip], "wrong VIP")
    uid = service["metadata"]["uid"]
    current = []
    for s in slices["items"]:
        if s["addressType"] != "IPv4":
            continue
        require(any(ref["kind"] == "Service" and ref["uid"] == uid
                    for ref in s["metadata"]["ownerReferences"]), "stale EndpointSlice")
        require(any(p["name"] == "https" and p["port"] == 8443 and p["protocol"] == "TCP"
                    for p in s["ports"]), "wrong endpoint port")
        current.append(s)

    paths = set()
    for node in nodes["items"]:
        meta = node["metadata"]
        require(not meta.get("deletionTimestamp") and
                "node.kubernetes.io/exclude-from-external-load-balancers" not in meta["labels"]
                and any(c["type"] == "Ready" and c["status"] == "True"
                        for c in node["status"]["conditions"]), "ineligible " + meta["name"])
        ips = [a["address"] for a in node["status"]["addresses"]
               if a["type"] == "InternalIP" and ipaddress.ip_address(a["address"]).version == 4]
        require(len(ips) == 1 and ips[0] not in paths and ips[0] not in routers + [vip],
                "ambiguous IPv4 next hop")
        paths.add(ips[0])
    require(len(paths) == expected, "wrong worker count")
    require(len(reports) == 2 and {r["router"] for r in reports} == set(routers),
            "missing or duplicate router")
    for report in reports:
        require(report["prefix"] == vip + "/32", "wrong route prefix")
        require(0 <= now - report["captured_at"] <= 60, "expired or future report")
        hops = report["next_hops"]
        require(isinstance(hops, list) and len(hops) == expected and set(hops) == paths,
                "forwarding mismatch on " + report["router"])
    check(nodes, {"items": current}, expected)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("context", "namespace", "vip"):
        parser.add_argument(name)
    parser.add_argument("routers", nargs=2)
    parser.add_argument("reports", nargs=2, type=argparse.FileType("r"))
    parser.add_argument("--expected", type=int, default=50)
    args = parser.parse_args()

    def read(*resources):
        return json.loads(subprocess.check_output([
            "kubectl", "--context=" + args.context, "--namespace=" + args.namespace,
            "--request-timeout=10s", "get", *resources, "-o", "json"], timeout=15))

    try:
        audit(read("nodes", "-l", "atto.dev/edge=true"), read("service", APP),
              read("endpointslices.discovery.k8s.io", "-l", "kubernetes.io/service-name=" + APP),
              [json.load(f) for f in args.reports], args.vip, args.routers, args.expected, time.time())
    except (ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError) as error:
        parser.error(str(error))
    print("Both supplied forwarding snapshots match the selected workers and VIP")

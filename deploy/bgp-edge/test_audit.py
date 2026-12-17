import unittest

import audit
import edge


class Paths(unittest.TestCase):
    def setUp(self):
        self.vip = "192.0.2.200"
        self.routers = ["192.0.2.201", "192.0.2.202"]
        self.svc = edge.render("atto", "registry.test/app@sha256:" + "a"*64, self.vip,
                               self.routers, 64512, 64513)["items"][-1]
        self.svc["metadata"]["uid"] = "live"
        self.svc["spec"]["ports"][0]["protocol"] = "TCP"
        self.svc["status"] = dict(loadBalancer=dict(ingress=[dict(ip=self.vip)]))
        hops = [f"192.0.2.{n+1}" for n in range(50)]
        self.nodes = dict(items=[dict(metadata=dict(name=str(i), labels=edge.WORKERS),
            status=dict(conditions=[dict(type="Ready", status="True")],
                        addresses=[dict(type="InternalIP", address=ip)])) for i, ip in enumerate(hops)])
        self.slice = dict(metadata=dict(ownerReferences=[dict(kind="Service", uid="live")]),
                          addressType="IPv4", ports=[dict(name="https", port=8443, protocol="TCP")],
                          endpoints=[dict(nodeName=str(i), conditions=dict(ready=True)) for i in range(50)])
        self.reports = [dict(router=r, prefix=self.vip+"/32", captured_at=100, next_hops=hops.copy())
                        for r in self.routers]

    def verify(self):
        audit.audit(self.nodes, self.svc, dict(items=[self.slice]), self.reports,
                    self.vip, self.routers, 50, 110)

    def test_full(self):
        self.verify()

    def test_each_path_required(self):
        for report in self.reports:
            for i in range(50):
                ip = report["next_hops"].pop(i)
                with self.assertRaises(ValueError):
                    self.verify()
                report["next_hops"].insert(i, ip)

    def test_drift(self):
        for obj, key, bad in [
            (self.reports[0], "router", self.routers[1]),
            (self.reports[0], "captured_at", 0),
            (self.reports[1], "captured_at", 111),
            (self.reports[1], "prefix", "192.0.2.0/24"),
            (self.reports[0], "next_hops", ["192.0.2.1"]*50),
            (self.svc["spec"], "externalTrafficPolicy", "Cluster"),
            (self.svc["metadata"], "uid", "replaced"),
            (self.slice, "addressType", "IPv6"),
            (self.slice["ports"][0], "port", 8080),
            (self.nodes["items"][0]["status"], "conditions", []),
        ]:
            with self.subTest(key=key):
                old = obj[key]
                obj[key] = bad
                with self.assertRaises(ValueError):
                    self.verify()
                obj[key] = old

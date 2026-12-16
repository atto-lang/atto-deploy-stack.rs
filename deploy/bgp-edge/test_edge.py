import unittest

import edge


class Edge(unittest.TestCase):
    def setUp(self):
        self.args = dict(namespace="atto", image="registry.example.org/app@sha256:" + "a"*64,
                         vip="192.0.2.100", routers=["192.0.2.1", "192.0.2.2"],
                         local_asn=64512, peer_asn=64513)
        self.nodes = {"items": [{"metadata": {"name": str(i)}} for i in range(50)]}
        self.ends = [{"nodeName": str(i), "conditions": {"ready": True}} for i in range(50)]
        self.slices = {"items": [{"endpoints": self.ends[:25]}, {"endpoints": self.ends[25:]}]}

    def test_links(self):
        ds, pool, a, b, adv, svc = edge.render(**self.args)["items"]
        template = ds["spec"]["template"]
        self.assertEqual(template["metadata"]["labels"], svc["spec"]["selector"])
        self.assertEqual(svc["spec"]["externalTrafficPolicy"], "Local")
        self.assertEqual(pool["spec"]["addresses"], ["192.0.2.100/32"])
        self.assertFalse(pool["spec"]["autoAssign"])
        self.assertEqual(adv["spec"]["ipAddressPools"], [pool["metadata"]["name"]])
        self.assertEqual(adv["spec"]["peers"], [p["metadata"]["name"] for p in (a, b)])
        for item in (a, b, adv):
            self.assertEqual(item["spec"]["nodeSelectors"],
                             [{"matchLabels": template["spec"]["nodeSelector"]}])

    def test_bad_inputs(self):
        for changes in [dict(routers=["192.0.2.1"]*2), dict(local_asn=64513),
                        dict(peer_asn=0), dict(vip="192.0.2.2"), dict(vip="::1"),
                        dict(image="app:latest"), dict(namespace="kube-system")]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                edge.render(**{**self.args, **changes})

    def test_ready(self):
        edge.check(self.nodes, self.slices, 50)

    def test_missing_unready_terminating_and_duplicate(self):
        for conditions in [{}, {"ready": False}, {"ready": True, "terminating": True}]:
            self.ends[0]["conditions"] = conditions
            with self.assertRaises(ValueError):
                edge.check(self.nodes, self.slices, 50)
        self.ends[0].update(nodeName="1", conditions={"ready": True})
        with self.assertRaises(ValueError):
            edge.check(self.nodes, self.slices, 50)

    def test_extra_endpoint(self):
        self.slices["items"][0]["endpoints"].append(dict(nodeName="other", conditions={"ready": True}))
        with self.assertRaises(ValueError):
            edge.check(self.nodes, self.slices, 50)

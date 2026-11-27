import unittest
import collector

FLOW_LOG = [
    {"log": "ebusd: received unknown 0376b5120613000ef70600 / 0200ff", "time": 500, "severity": 2},
    {"log": "ebusd: received unknown 0376b5120613000efa0600 / 0200ff", "time": 900, "severity": 2},
    {"log": "ebusd: received unknown 7108b5110107 / 0a003d00c0003900000000", "time": 950, "severity": 2},
]


def _noop_state(entity):
    return None


class TestFlow(unittest.TestCase):
    def setUp(self):
        self.conn = collector.init_db(":memory:")
        collector.ingest_log(self.conn, FLOW_LOG, now_ts=1000)

    def test_decode(self):
        self.assertEqual(collector.decode_flow("13000efa0600"),
                         {"flow_lph": 1786, "pressure_bar": 1.4, "state": 0,
                          "flags": 0, "defrost": False})
        d = collector.decode_flow("130412bd0500")
        self.assertEqual((d["flow_lph"], d["pressure_bar"], d["defrost"]),
                         (1469, 1.8, True))
        self.assertEqual(collector.decode_flow("130013000006")["flow_lph"], 0)
        self.assertIsNone(collector.decode_flow("0f00"))
        self.assertIsNone(collector.decode_flow(""))

    def test_latest_is_newest_in_poll(self):
        f = collector.latest_flow(self.conn, now=1010)
        self.assertEqual(f["flow_lph"], 1786)
        self.assertEqual(f["age_s"], 10)

    def test_defrost_frame_is_latest_and_in_history(self):
        collector.ingest_log(self.conn, [
            {"log": "ebusd: received unknown 0376b512061304120a0700 / 0200ff",
             "time": 1500, "severity": 2}], now_ts=1060)
        f = collector.latest_flow(self.conn, now=1065)
        self.assertEqual((f["flow_lph"], f["defrost"]), (1802, True))
        st, body = collector.api_response(self.conn, "/flow/history?from=0&to=2000")
        self.assertEqual([r["defrost"] for r in body], [False, False, True])

    def test_latest_none_when_stale(self):
        self.assertIsNone(collector.latest_flow(self.conn, now=5000))

    def test_api_flow(self):
        st, body = collector.api_response(self.conn, "/flow", now=1010)
        self.assertEqual((st, body["ok"], body["flow_lph"], body["pressure_bar"]),
                         (200, True, 1786, 1.4))
        st, body = collector.api_response(self.conn, "/flow", now=5000)
        self.assertEqual((st, body), (200, {"ok": False}))

    def test_api_history_oldest_first(self):
        st, body = collector.api_response(self.conn, "/flow/history?from=0&to=2000")
        self.assertEqual([r["flow_lph"] for r in body], [1783, 1786])

    def test_publish(self):
        sent = []
        cfg = {"ha_entities": [], "flow_entity": "sensor.x"}
        post = lambda e, s, a: sent.append((e, s, a))
        collector.poll_once(self.conn, cfg, list, _noop_state, 1010, post)
        self.assertEqual(sent[0][:2], ("sensor.x", 1786))
        self.assertEqual(sent[0][2]["unit_of_measurement"], "L/h")
        collector.poll_once(self.conn, cfg, list, _noop_state, 9000, post)
        self.assertEqual(sent[1][1], "unavailable")

    def test_no_publish_without_entity(self):
        sent = []
        cfg = {"ha_entities": [], "flow_entity": ""}
        collector.poll_once(self.conn, cfg, list, _noop_state, 1010,
                            lambda *a: sent.append(a))
        self.assertEqual(sent, [])


if __name__ == "__main__":
    unittest.main()

import unittest
import collector

# Real telegrams from the capture (VWZ AI screens browsed 2026-11-21), plus a
# made-up hot water mode read in the same shape.
REG_LOG = [
    {"log": "ebusd: received unknown 7608b51a040579341e / 0a790225c4ff9cffe2ff05", "time": 100},
    {"log": "ebusd: received unknown 7608b51a040505341f / 0a05022d8403c80084030a", "time": 110},
    {"log": "ebusd: received unknown 7608b51a0405f13221 / 0af10825faffffff000000", "time": 120},
    {"log": "ebusd: received unknown 7608b51a04050d3223 / 0a0d083542000000000000", "time": 130},
    {"log": "ebusd: received unknown 7608b51a040520323c / 0a20080e83050000000000", "time": 140},
    {"log": "ebusd: received unknown 7608b51a04040a0b / 0a00000000000000000000", "time": 150},
    {"log": "ebusd: received unknown 0376b5120613000efa0600 / 0200ff", "time": 160},
]
REG_LOG_LATER = [
    {"log": "ebusd: received unknown 7608b51a040521323c / 0a21080e6c070000000000", "time": 900},
    {"log": "ebusd: received unknown 7608b51a0405aa341e / 0aaa0225ceff9cffe2ff05", "time": 910},
    {"log": "ebusd: received unknown 7608b51a0405bb3444 / 0abb022201000000020001", "time": 920},
]


class TestRegisters(unittest.TestCase):
    def setUp(self):
        self.conn = collector.init_db(":memory:")
        collector.ingest_log(self.conn, REG_LOG, now_ts=1000)

    def test_decode_setting(self):
        d = collector.decode_register("0579341e", "790225c4ff9cffe2ff05")
        self.assertEqual((d["reg"], d["kind"], d["value"], d["min"], d["max"], d["step"]),
                         ("341e", "setting", -60, -100, -30, 5))
        self.assertEqual((d["name"], d["inferred"]), ("CompressorStartHeating", True))

    def test_decode_live(self):
        d = collector.decode_register("05f13221", "f10825faffffff000000")
        self.assertEqual((d["kind"], d["name"], d["value"]), ("live", "EnergyIntegral", -6))
        d = collector.decode_register("050d3223", "0d083542000000000000")
        self.assertEqual((d["raw"], d["value"], d["unit"]), (66, 6.6, "kW"))

    def test_decode_rejects(self):
        self.assertIsNone(collector.decode_register("040a0b", "00000000"))
        self.assertIsNone(collector.decode_register("0579341e", "780225c4ff9cffe2ff05"))  # echo mismatch
        self.assertIsNone(collector.decode_register("0579341e", "79"))
        self.assertIsNone(collector.decode_register("0579341e", ""))

    def test_unknown_register_keeps_raw(self):
        d = collector.decode_register("0511337f", "1102130500000009000001")
        self.assertEqual((d["name"], d["value"], d["inferred"]), (None, 5, False))

    def test_api_registers(self):
        st, body = collector.api_response(self.conn, "/registers")
        self.assertEqual(st, 200)
        self.assertEqual([r["reg"] for r in body], ["3221", "3223", "323c", "341e", "341f"])
        flow = body[2]
        self.assertEqual((flow["value"], flow["reads"], flow["wall_ts"]), (1411, 1, 1000))
        self.assertNotIn("previous", flow)

    def test_latest_wins_and_previous(self):
        collector.ingest_log(self.conn, REG_LOG_LATER, now_ts=2000)
        regs = {r["reg"]: r for r in collector.latest_registers(self.conn)}
        self.assertEqual((regs["323c"]["value"], regs["323c"]["reads"]), (1900, 2))
        self.assertEqual((regs["323c"]["first_ts"], regs["323c"]["wall_ts"]), (1000, 2000))
        self.assertEqual((regs["341e"]["value"], regs["341e"]["previous"]), (-50, -60))
        self.assertEqual(regs["341e"]["changed_after_ts"], 1000)

    def test_api_register_history(self):
        collector.ingest_log(self.conn, REG_LOG_LATER, now_ts=2000)
        st, body = collector.api_response(self.conn, "/registers/323C")
        self.assertEqual([r["value"] for r in body], [1900, 1411])
        st, body = collector.api_response(self.conn, "/registers/323c?limit=1")
        self.assertEqual(len(body), 1)

    def test_hwc_mode_publish(self):
        sent = []
        cfg = {"ha_entities": [], "flow_entity": "", "hwc_mode_entity": "sensor.m"}
        post = lambda e, s, a: sent.append((e, s, a))
        collector.poll_once(self.conn, cfg, list, lambda e: None, 1010, post)
        self.assertEqual(sent[0][:2], ("sensor.m", "unknown"))
        collector.ingest_log(self.conn, REG_LOG_LATER, now_ts=2000)
        collector.poll_once(self.conn, cfg, list, lambda e: None, 2010, post)
        self.assertEqual(sent[1][:2], ("sensor.m", "normal"))
        self.assertEqual(sent[1][2]["last_read"], "1970-01-01T00:33:20Z")

    def test_no_publish_without_entity(self):
        sent = []
        cfg = {"ha_entities": [], "flow_entity": "", "hwc_mode_entity": ""}
        collector.poll_once(self.conn, cfg, list, lambda e: None, 1010, lambda *a: sent.append(a))
        self.assertEqual(sent, [])


if __name__ == "__main__":
    unittest.main()

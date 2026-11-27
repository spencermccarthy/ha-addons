#!/usr/bin/env python3
"""ebus_capture — poll the C6 /log + HA context into SQLite, expose a read API."""
import json, os, re, sqlite3, time, urllib.request, urllib.error, urllib.parse
from http.server import BaseHTTPRequestHandler, HTTPServer

_UNKNOWN_RE = re.compile(r"received unknown ([0-9a-fA-F]+)\s*/\s*([0-9a-fA-F]*)")


def load_config():
    ents = [e for e in os.environ.get("HA_ENTITIES", "").split(",") if ":" in e]
    return {
        "ebus_host": os.environ.get("EBUS_HOST", "172.16.12.216"),
        "poll_secs": int(os.environ.get("POLL_SECS", "60")),
        "api_port": int(os.environ.get("API_PORT", "9099")),
        "ha_entities": [tuple(e.split(":", 1)) for e in ents],
        "db_path": os.environ.get("EBUS_DB", "/data/telegrams.sqlite"),
        "flow_entity": _opt(os.environ.get("FLOW_ENTITY", "")),
        "hwc_mode_entity": _opt(os.environ.get("HWC_MODE_ENTITY", "")),
    }


def _opt(v):
    v = (v or "").strip()
    return "" if v.lower() in ("", "null", "none") else v


def init_db(path):
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("""CREATE TABLE IF NOT EXISTS telegram (
        wall_ts INTEGER, device_time INTEGER, key TEXT,
        qq TEXT, zz TEXT, pb TEXT, sb TEXT, mdata TEXT, payload TEXT,
        UNIQUE(device_time, key, payload))""")
    conn.execute("CREATE INDEX IF NOT EXISTS ix_telegram_key ON telegram(key, wall_ts)")
    conn.execute("CREATE INDEX IF NOT EXISTS ix_telegram_wall ON telegram(wall_ts)")
    conn.execute("""CREATE TABLE IF NOT EXISTS ha_context (
        wall_ts INTEGER PRIMARY KEY, outsidetemp REAL, flowtemp REAL,
        returntemp REAL, roomtemp REAL, compressor_rps REAL,
        power_kw REAL, statuscode TEXT)""")
    conn.commit()
    return conn


def parse_unknown_line(text):
    m = _UNKNOWN_RE.search(text)
    if not m:
        return None
    master, slave = m.group(1).lower(), m.group(2).lower()
    if len(master) < 10:
        return None
    qq, zz, pb, sb = master[0:2], master[2:4], master[4:6], master[6:8]
    nn = int(master[8:10], 16)
    mdata = master[10:10 + nn * 2]
    payload = slave[2:] if len(slave) >= 2 else ""
    return {"qq": qq, "zz": zz, "pb": pb, "sb": sb, "nn": nn,
            "mdata": mdata, "payload": payload, "key": f"{zz}{pb}{sb}:{mdata}"}


def ingest_log(conn, entries, now_ts):
    n = 0
    for e in entries:
        r = parse_unknown_line(e.get("log", ""))
        if not r:
            continue
        cur = conn.execute(
            "INSERT OR IGNORE INTO telegram"
            "(wall_ts,device_time,key,qq,zz,pb,sb,mdata,payload)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            (now_ts, e.get("time", 0), r["key"], r["qq"], r["zz"],
             r["pb"], r["sb"], r["mdata"], r["payload"]))
        n += cur.rowcount
    conn.commit()
    return n


# Building-circuit flow: hmu -> VWZ AI (76) b512, master data 13 00 PP LL HH xx.
# PP = water pressure in 0.1 bar, HHLL = flow in l/h, xx = state byte (0/3/5/6,
# meaning not established). Same decode as john30/ebusd-configuration issue 689.
# Checked 2026-11-27 against
# the VWZ AI Live Monitor (panel 1783 l/h, bus 1786) and hmu FlowPressure.
# The byte after 13 is 00 normally and 04 during defrost (seen on HMU SW0902,
# 2026-11: 1,195 frames in 49 episodes, all lining up with deicing).
_FLOW_LO, _FLOW_HI = "76b512:13", "76b512:14"


def decode_flow(mdata):
    if not mdata or len(mdata) < 10 or not mdata.startswith("13"):
        return None
    try:
        flags = int(mdata[2:4], 16)
        pressure = int(mdata[4:6], 16)
        flow = int(mdata[8:10] + mdata[6:8], 16)
        state = int(mdata[10:12], 16) if len(mdata) >= 12 else None
    except ValueError:
        return None
    return {"flow_lph": flow, "pressure_bar": pressure / 10, "state": state,
            "flags": flags, "defrost": bool(flags & 0x04)}


def _flow_rows(conn, frm, to, limit, newest_first):
    # "+key" keeps SQLite on the wall_ts index: the key range alone spans
    # every flow telegram ever captured.
    order = "DESC" if newest_first else "ASC"
    cur = conn.execute(
        "SELECT wall_ts, device_time, mdata FROM telegram"
        " WHERE wall_ts BETWEEN ? AND ? AND +key >= ? AND +key < ?"
        f" ORDER BY wall_ts {order}, device_time {order} LIMIT ?",
        (frm, to, _FLOW_LO, _FLOW_HI, limit))
    out = []
    for wall_ts, device_time, mdata in cur.fetchall():
        d = decode_flow(mdata)
        if d:
            d.update(wall_ts=wall_ts, device_time=device_time)
            out.append(d)
    return out


def latest_flow(conn, now, max_age=300):
    rows = _flow_rows(conn, now - max_age, now, 1, True)
    if not rows:
        return None
    rows[0]["age_s"] = now - rows[0]["wall_ts"]
    return rows[0]


def publish_flow(flow, entity, post_state):
    """Push the latest flow to HA as a sensor state (unavailable when stale)."""
    attrs = {"unit_of_measurement": "L/h", "state_class": "measurement",
             "icon": "mdi:waves-arrow-right",
             "friendly_name": "Heat pump building circuit flow",
             "source": "ebus_capture 76 b512 13"}
    if flow is None:
        post_state(entity, "unavailable", attrs)
        return
    attrs["pressure_bar"] = flow["pressure_bar"]
    attrs["defrost"] = flow["defrost"]
    post_state(entity, flow["flow_lph"], attrs)


# Heat pump registers read on demand: the VWZ AI display asks the heat pump
# (ZZ 08) for a register whenever a screen showing it is opened. Master data
# 05 XX TT RR (XX differs per read and is echoed in the reply, TT = table,
# RR = register). Reply after the echo:
#   02 <type> <value LE16> <min LE16> <max LE16> <step>   settings, signed
#   08 <type> <value LE32>                                live values, signed
# "div" scales the raw value and is set only where the upstream definition
# (john30/ebusd-configuration 08.hmu.HW5103) gives it. "inferred" names were
# guessed from the value range and are not confirmed against the screen.
_REG_LO, _REG_HI = "08b51a:05", "08b51a:06"
REGISTERS = {
    "3200": {"name": "YieldHcDay", "unit": "kWh", "div": 10},
    "3201": {"name": "YieldCoolDay", "unit": "kWh", "div": 10},
    "3202": {"name": "YieldHwcDay", "unit": "kWh", "div": 10},
    "3207": {"name": "TargetTempHwc"},
    "320e": {"name": "YieldHcMonth", "unit": "kWh", "div": 10},
    "320f": {"name": "CopHcMonth", "div": 10},
    "3210": {"name": "YieldHc", "unit": "kWh"},
    "3211": {"name": "CopHc", "div": 10},
    "3212": {"name": "YieldHwcMonth", "unit": "kWh", "div": 10},
    "3213": {"name": "CopHwcMonth", "div": 10},
    "3216": {"name": "YieldHwc", "unit": "kWh"},
    "3217": {"name": "CopHwc", "div": 10},
    "321e": {"name": "CompressorBlocktime", "unit": "min"},
    "321f": {"name": "SupplyTempWeighted"},
    "3220": {"name": "FlowTemp"},
    "3221": {"name": "EnergyIntegral", "unit": "°min"},
    "3223": {"name": "CurrentYieldPower", "unit": "kW", "div": 10},
    "3224": {"name": "CurrentConsumedPower", "unit": "kW", "div": 10},
    "3225": {"name": "CurrentCompressorUtil"},
    "323c": {"name": "BuildingCircuitFlow", "unit": "l/h"},
    "323d": {"name": "FlowPressure"},
    "324d": {"name": "TotalEnergyUsage", "unit": "kWh"},
    "331e": {"name": "ImmersionHeaterMode", "values": {0: "off", 1: "on"}},
    "3443": {"name": "CompressorHysteresisHc"},
    "3444": {"name": "HwcMode", "values": {0: "eco", 1: "normal", 2: "balance"}},
    "3539": {"name": "HwcChargeHysteresis"},
    "3316": {"name": "BuildingPumpConfigA", "unit": "%", "inferred": True},
    "3317": {"name": "BuildingPumpConfigB", "unit": "%", "inferred": True},
    "331f": {"name": "CurrentLimit", "unit": "A", "inferred": True},
    "341e": {"name": "CompressorStartHeating", "unit": "°min", "inferred": True},
    "341f": {"name": "MaxRemainingFeedHead", "unit": "mbar", "inferred": True},
    "3421": {"name": "CompressorStartCooling", "unit": "°min", "inferred": True},
    "3428": {"name": "QuietModeLimit", "unit": "%", "inferred": True},
}
HWC_MODE_REG = "3444"


def _le_signed(hexstr):
    return int.from_bytes(bytes.fromhex(hexstr), "little", signed=True)


def decode_register(mdata, payload):
    """Decode one on-demand register read, or None if it isn't one."""
    if not mdata or len(mdata) != 8 or not mdata.startswith("05"):
        return None
    if not payload or len(payload) < 6 or payload[0:2] != mdata[2:4]:
        return None
    kind = payload[2:4]
    try:
        if kind == "02" and len(payload) >= 20:
            out = {"kind": "setting", "raw": _le_signed(payload[6:10]),
                   "min": _le_signed(payload[10:14]),
                   "max": _le_signed(payload[14:18]),
                   "step": int(payload[18:20], 16)}
        elif kind == "08" and len(payload) >= 14:
            out = {"kind": "live", "raw": _le_signed(payload[6:14])}
        else:
            return None
    except ValueError:
        return None
    reg = mdata[4:8]
    info = REGISTERS.get(reg, {})
    out.update(reg=reg, type=payload[4:6], name=info.get("name"),
               unit=info.get("unit"), inferred=bool(info.get("inferred")))
    div = info.get("div")
    out["value"] = out["raw"] / div if div else out["raw"]
    if "values" in info:
        out["text"] = info["values"].get(out["raw"])
    return out


def _register_rows(conn, reg=None, limit=100000):
    """Decoded register reads, newest first, optionally for one register."""
    cur = conn.execute(
        "SELECT wall_ts, device_time, mdata, payload FROM telegram"
        " WHERE key >= ? AND key < ? ORDER BY wall_ts DESC, device_time DESC",
        (_REG_LO, _REG_HI))
    out = []
    for wall_ts, device_time, mdata, payload in cur:
        if reg and (mdata or "")[4:8] != reg:
            continue
        d = decode_register(mdata, payload)
        if d:
            d["wall_ts"] = wall_ts
            out.append(d)
            if len(out) >= limit:
                break
    return out


def latest_registers(conn):
    """One row per register: newest read, read count, and the value before
    the last change (settings only move when someone changes them)."""
    regs = {}
    for d in _register_rows(conn):
        cur = regs.get(d["reg"])
        if cur is None:
            d.update(reads=1, first_ts=d["wall_ts"])
            regs[d["reg"]] = d
            continue
        cur["reads"] += 1
        cur["first_ts"] = d["wall_ts"]
        if "previous" not in cur and d["raw"] != cur["raw"]:
            cur["previous"] = d["value"]
            cur["changed_after_ts"] = d["wall_ts"]
    return [regs[k] for k in sorted(regs)]


def latest_register(conn, reg):
    rows = _register_rows(conn, reg, 1)
    return rows[0] if rows else None


def publish_hwc_mode(reading, entity, post_state):
    """Push the hot water mode to HA. It only crosses the bus when its screen
    is opened on the VWZ AI, so the last value seen is kept, with its age."""
    attrs = {"icon": "mdi:water-boiler", "friendly_name": "Heat pump hot water mode",
             "source": "ebus_capture 08 b51a 05 xx 34 44"}
    if reading is None:
        post_state(entity, "unknown", attrs)
        return
    attrs["last_read"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(reading["wall_ts"]))
    attrs["raw"] = reading["raw"]
    post_state(entity, reading.get("text") or str(reading["raw"]), attrs)


_CONTEXT_COLS = {"outsidetemp", "flowtemp", "returntemp", "roomtemp",
                 "compressor_rps", "power_kw", "statuscode"}


def fetch_ha_context(entities, get_state):
    ctx = {}
    for col, entity in entities:
        if col not in _CONTEXT_COLS:
            continue
        try:
            raw = get_state(entity)
        except Exception:
            raw = None
        if col == "statuscode":
            ctx[col] = raw
        else:
            try:
                ctx[col] = float(raw)
            except (TypeError, ValueError):
                ctx[col] = None
    return ctx


def insert_context(conn, now_ts, ctx):
    cols = ["wall_ts"] + list(ctx.keys())
    vals = [now_ts] + list(ctx.values())
    ph = ",".join("?" * len(cols))
    conn.execute(f"INSERT OR REPLACE INTO ha_context ({','.join(cols)}) VALUES ({ph})", vals)
    conn.commit()


def _supervisor_get_state(entity_id):
    base = "http://supervisor/core/api/states/"
    token = os.environ.get("SUPERVISOR_TOKEN", "")
    req = urllib.request.Request(base + entity_id, headers={"Authorization": "Bearer " + token})
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read().decode()).get("state")


def _supervisor_post_state(entity_id, state, attributes):
    body = json.dumps({"state": state, "attributes": attributes}).encode()
    req = urllib.request.Request(
        "http://supervisor/core/api/states/" + entity_id, data=body, method="POST",
        headers={"Authorization": "Bearer " + os.environ.get("SUPERVISOR_TOKEN", ""),
                 "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as r:
        r.read()


def _rows(conn, sql, args=()):
    cur = conn.execute(sql, args)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def api_response(conn, path, now=None):
    parts = urllib.parse.urlsplit(path)
    p = parts.path
    q = urllib.parse.parse_qs(parts.query)
    now = int(time.time()) if now is None else now
    if p == "/health":
        tr = conn.execute("SELECT COUNT(*) FROM telegram").fetchone()[0]
        cr = conn.execute("SELECT COUNT(*) FROM ha_context").fetchone()[0]
        since = conn.execute("SELECT MIN(wall_ts) FROM telegram").fetchone()[0]
        return 200, {"ok": True, "telegram_rows": tr, "context_rows": cr, "since_ts": since}
    if p == "/keys":
        return 200, _rows(conn,
            "SELECT key, COUNT(*) count, MIN(wall_ts) first_ts, MAX(wall_ts) last_ts"
            " FROM telegram GROUP BY key ORDER BY count DESC")
    if p.startswith("/history/"):
        key = urllib.parse.unquote(p[len("/history/"):])
        limit = int(q.get("limit", ["500"])[0])
        return 200, _rows(conn,
            "SELECT wall_ts, device_time, payload FROM telegram"
            " WHERE key=? ORDER BY wall_ts DESC LIMIT ?", (key, limit))
    if p == "/context":
        frm = int(q.get("from", ["0"])[0])
        to = int(q.get("to", ["9999999999"])[0])
        return 200, _rows(conn,
            "SELECT * FROM ha_context WHERE wall_ts BETWEEN ? AND ? ORDER BY wall_ts", (frm, to))
    if p == "/flow":
        max_age = int(q.get("max_age", ["300"])[0])
        f = latest_flow(conn, now, max_age)
        return 200, dict(f, ok=True) if f else {"ok": False}
    if p == "/flow/history":
        frm = int(q.get("from", [str(now - 86400)])[0])
        to = int(q.get("to", [str(now)])[0])
        limit = int(q.get("limit", ["20000"])[0])
        return 200, _flow_rows(conn, frm, to, limit, False)
    if p == "/registers":
        return 200, latest_registers(conn)
    if p.startswith("/registers/"):
        reg = urllib.parse.unquote(p[len("/registers/"):]).lower()
        limit = int(q.get("limit", ["500"])[0])
        return 200, _register_rows(conn, reg, limit)
    return 404, {"error": "not found"}


def make_handler(db_path):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            conn = sqlite3.connect(db_path)
            try:
                status, body = api_response(conn, self.path)
            finally:
                conn.close()
            payload = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *a):
            pass
    return Handler


def serve(db_path, port):
    HTTPServer(("0.0.0.0", port), make_handler(db_path)).serve_forever()


import threading


def _c6_get_log(host):
    with urllib.request.urlopen(f"http://{host}/api/v1/log", timeout=10) as r:
        return json.loads(r.read().decode()).get("entries", [])


def poll_once(conn, cfg, get_log, get_state, now, post_state=None):
    n = ingest_log(conn, get_log(), now)
    ctx = fetch_ha_context(cfg["ha_entities"], get_state)
    insert_context(conn, now, ctx)
    if post_state and cfg.get("flow_entity"):
        try:
            publish_flow(latest_flow(conn, now), cfg["flow_entity"], post_state)
        except Exception as e:
            print(f"ebus_capture: flow publish error: {e}", flush=True)
    if post_state and cfg.get("hwc_mode_entity"):
        try:
            publish_hwc_mode(latest_register(conn, HWC_MODE_REG),
                             cfg["hwc_mode_entity"], post_state)
        except Exception as e:
            print(f"ebus_capture: hot water mode publish error: {e}", flush=True)
    return n, ctx


def main():
    cfg = load_config()
    conn = init_db(cfg["db_path"])
    threading.Thread(target=serve, args=(cfg["db_path"], cfg["api_port"]),
                     daemon=True).start()
    print(f"ebus_capture: polling {cfg['ebus_host']} every {cfg['poll_secs']}s; "
          f"API on :{cfg['api_port']}", flush=True)
    while True:
        try:
            n, _ = poll_once(conn, cfg,
                             lambda: _c6_get_log(cfg["ebus_host"]),
                             _supervisor_get_state, int(time.time()),
                             _supervisor_post_state)
            if n:
                print(f"ebus_capture: +{n} telegram row(s)", flush=True)
        except Exception as e:
            print(f"ebus_capture: poll error: {e}", flush=True)
        time.sleep(cfg["poll_secs"])


if __name__ == "__main__":
    main()

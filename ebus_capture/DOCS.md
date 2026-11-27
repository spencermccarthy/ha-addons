# eBUS Capture

Durably captures the **undecoded** eBUS telegrams the C6 sees (which otherwise
live only in the C6's short rolling `/log`) plus a compact Home Assistant sensor
context, so heat-pump telegram fields can be identified by correlation over time.

It is **read-only toward the heat pump** — it only issues `GET /api/v1/log` to
the C6 and reads HA sensor states. It never writes to the C6 or the heat pump.

## What it does

Every `poll_secs` (default 60) it:
1. `GET http://<ebus_host>/api/v1/log`, extracts `received unknown` telegrams,
   and appends new `(key, payload)` rows to SQLite (`/data/telegrams.sqlite`),
   de-duplicated.
2. Reads the configured HA entities via the Supervisor proxy and stores one
   context row (outside/flow/return/room temp, compressor rps, power, status).
3. Serves a read-only JSON API for the `ebus` skill.

## Options

| Option | Default | Meaning |
|---|---|---|
| `ebus_host` | `172.16.12.216` | C6 adapter IP/host |
| `poll_secs` | `60` | poll interval |
| `api_port` | `9099` | read API port (host-mapped) |
| `flow_entity` | `sensor.heat_pump_building_circuit_flow` | HA entity for the decoded flow; empty to disable |
| `hwc_mode_entity` | `sensor.heat_pump_hot_water_mode` | HA entity for the hot water mode; empty to disable |
| `ha_entities` | see below | `col:entity_id` list captured each poll |

Default `ha_entities` map to columns `outsidetemp, flowtemp, returntemp,
roomtemp, compressor_rps, power_kw, statuscode`. Numeric columns are stored as
floats; `statuscode` as text.

## Read API (`:9099`, JSON, LAN-only)

| Endpoint | Returns |
|---|---|
| `GET /health` | row counts + earliest timestamp |
| `GET /keys` | distinct telegram keys with counts + span |
| `GET /history/<key>?limit=N` | payload time-series for a key (newest first) |
| `GET /context?from=&to=` | HA context rows in a time range |
| `GET /flow?max_age=300` | latest building-circuit flow: `{ok, flow_lph, pressure_bar, state, flags, defrost, wall_ts, age_s}`, or `{ok:false}` if none within `max_age` seconds |
| `GET /flow/history?from=&to=&limit=` | decoded flow rows, oldest first (default: last 24 h, 20,000 rows) |
| `GET /registers` | one row per heat pump register read on demand: `{reg, name, kind, value, raw, unit, min, max, step, text, inferred, reads, first_ts, wall_ts, previous}` |
| `GET /registers/<ttrr>?limit=N` | every decoded read of one register (e.g. `3444`), newest first |

## Building-circuit flow sensor

The heat pump sends its water flow to the VWZ AI in an undecoded telegram
(`03 → 76`, `b512`, master data `13 FF PP LL HH SS`: FF = 00 normally and 04
during defrost, PP = pressure in 0.1 bar,
HHLL = flow in l/h, SS = state byte). This is the decode proposed in
john30/ebusd-configuration issue 689. After every poll the add-on writes the
newest value to the HA entity named in `flow_entity`
(default `sensor.heat_pump_building_circuit_flow`, unit L/h, pressure and `defrost` as
attribute), or `unavailable` if nothing arrived in the last 5 minutes. Set
`flow_entity` to an empty string to turn this off. The entity is set through
the HA states API, so it has no unique ID and reappears within one poll after
an HA restart. `wall_ts` is the poll time, so readings are accurate to one
`poll_secs`.

## Registers read on demand (VWZ AI screens)

When a screen is opened on the VWZ AI display it asks the heat pump for the
values on it (`→ 08`, `b51a`, master data `05 XX TT RR`: XX changes per read,
TT = table, RR = register). The reply holds the value, and for settings the
allowed minimum, maximum and step. `/registers` groups these reads by register
and names the ones that are known (`REGISTERS` in `collector.py`). Names
marked `inferred` were guessed from the range and are not confirmed. `value`
is scaled only where the upstream ebusd definition gives a divisor; otherwise
it equals `raw`. `previous` appears when an older read had a different value.

The hot water mode (register `3444`: eco, normal, balance) is also written to
the HA entity named in `hwc_mode_entity` (default
`sensor.heat_pump_hot_water_mode`) after every poll, with `last_read` as an
attribute. It is only as fresh as the last time its screen was opened, and
reads `unknown` until that has happened once. Set the option to an empty
string to turn it off.

Consumed by the `ebus` skill: `ebus keys`, `ebus history <key>`,
`ebus correlate <key>` (set `EBUS_CAPTURE_URL` to `http://<ha-host>:9099`).

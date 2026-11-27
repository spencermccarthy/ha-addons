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
| `GET /flow?max_age=300` | latest building-circuit flow: `{ok, flow_lph, pressure_bar, state, wall_ts, age_s}`, or `{ok:false}` if none within `max_age` seconds |
| `GET /flow/history?from=&to=&limit=` | decoded flow rows, oldest first (default: last 24 h, 20,000 rows) |

## Building-circuit flow sensor

The heat pump sends its water flow to the VWZ AI in an undecoded telegram
(`03 → 76`, `b512`, master data `13 00 PP LL HH SS`: PP = pressure in 0.1 bar,
HHLL = flow in l/h, SS = state byte). This is the decode proposed in
john30/ebusd-configuration issue 689. After every poll the add-on writes the
newest value to the HA entity named in `flow_entity`
(default `sensor.heat_pump_building_circuit_flow`, unit L/h, pressure as an
attribute), or `unavailable` if nothing arrived in the last 5 minutes. Set
`flow_entity` to an empty string to turn this off. The entity is set through
the HA states API, so it has no unique ID and reappears within one poll after
an HA restart. `wall_ts` is the poll time, so readings are accurate to one
`poll_secs`.

Consumed by the `ebus` skill: `ebus keys`, `ebus history <key>`,
`ebus correlate <key>` (set `EBUS_CAPTURE_URL` to `http://<ha-host>:9099`).

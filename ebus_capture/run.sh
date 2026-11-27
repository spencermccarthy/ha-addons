#!/usr/bin/with-contenv bashio
export EBUS_HOST="$(bashio::config 'ebus_host')"
export POLL_SECS="$(bashio::config 'poll_secs')"
export API_PORT="$(bashio::config 'api_port')"
export HA_ENTITIES="$(bashio::config 'ha_entities | join(",")')"
export FLOW_ENTITY="$(bashio::config 'flow_entity')"
export HWC_MODE_ENTITY="$(bashio::config 'hwc_mode_entity')"
export EBUS_DB="/data/telegrams.sqlite"
exec python3 /collector.py

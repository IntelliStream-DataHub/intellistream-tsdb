#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Validates dist/alerts/tsdb.rules.yml (R15 r15-full, E53, §15.7):
#   - Always checks file structure, alert names, and referenced metric names against server/metrics.c.
#   - When promtool is installed, runs `promtool check rules` and `promtool test rules` against recorded series
#     exercising TsdbTierFull7d (slope < 7d fires, slope > 7d quiet, already >= 95% fires), TsdbTierStoreDown
#     (DOWN states fire, UP and REPLACING quiet), and TsdbInsertsRefusedFull (1 fires, 0 quiet).
#   - When promtool is not installed, prints a skip line and exits 0 after structural checks pass.
set -eu
cd "$(dirname "$0")/.."

RULES="dist/alerts/tsdb.rules.yml"
if [ ! -f "$RULES" ]; then
    echo "test_alert_rules: FAIL: $RULES does not exist" >&2
    exit 1
fi

# Structural check: required alerts and metrics must be present and match server/metrics.c.
for alert in TsdbTierFull7d TsdbTierStoreDown TsdbInsertsRefusedFull TsdbTierScrubUnrepairable TsdbTierScrubOverdue; do
    if ! grep -q "alert: $alert" "$RULES"; then
        echo "test_alert_rules: FAIL: $RULES missing alert $alert" >&2
        exit 1
    fi
done

for metric in tsdb_tier_bytes tsdb_tier_store_state tsdb_volume_full tsdb_tier_scrub_unrepairable_total tsdb_tier_scrub_oldest_age_seconds; do
    if ! grep -q "$metric" "$RULES"; then
        echo "test_alert_rules: FAIL: $RULES does not reference metric $metric" >&2
        exit 1
    fi
    if ! grep -q "\"$metric\"" server/metrics.c; then
        echo "test_alert_rules: FAIL: server/metrics.c does not emit metric $metric" >&2
        exit 1
    fi
done

if ! command -v promtool >/dev/null 2>&1; then
    echo "test_alert_rules: promtool not installed, skipping promtool check/test (structural check ok)"
    exit 0
fi

promtool check rules "$RULES"

tmp=$(mktemp -d "${TMPDIR:-/tmp}/tsdb-alerts-XXXXXX")
trap 'rm -rf "$tmp"' EXIT

# Unit test recorded series for promtool test rules.
# Store 0: 100 GiB total (100000000000 B), growing 5 GiB/day from 70 GiB -> reaches 95 GiB in 5 days (< 7d) -> FIRES.
# Store 1: 100 GiB total, growing 0.5 GiB/day from 50 GiB -> reaches 95 GiB in 90 days (> 7d) -> QUIET.
# Store 2: 100 GiB total, flat at 96 GiB (>= 95%) -> FIRES even with 0 slope.
# Store 3: 100 GiB total, growing 0.5 GiB/day from 95 GiB (both branches match) -> FIRES once (no duplicate).
cat > "$tmp/test.yml" <<EOF
rule_files:
  - $(pwd)/$RULES

evaluation_interval: 5m

tests:
  - interval: 5m
    input_series:
      - series: 'tsdb_tier_bytes{store="0",use="total"}'
        values: '100000000000x360'
      - series: 'tsdb_tier_bytes{store="0",use="used"}'
        values: '70000000000+17361111x360'
      - series: 'tsdb_tier_bytes{store="1",use="total"}'
        values: '100000000000x360'
      - series: 'tsdb_tier_bytes{store="1",use="used"}'
        values: '50000000000+1736111x360'
      - series: 'tsdb_tier_bytes{store="2",use="total"}'
        values: '100000000000x360'
      - series: 'tsdb_tier_bytes{store="2",use="used"}'
        values: '96000000000x360'
      - series: 'tsdb_tier_bytes{store="3",use="total"}'
        values: '100000000000x360'
      - series: 'tsdb_tier_bytes{store="3",use="used"}'
        values: '95000000000+1736111x360'
      - series: 'tsdb_tier_store_state{store="0"}'
        values: '0x360'
      - series: 'tsdb_tier_store_state{store="1"}'
        values: '0x240 4x120'
      - series: 'tsdb_tier_store_state{store="2"}'
        values: '5x360'
      - series: 'tsdb_volume_full{volume="0"}'
        values: '0x288 1x72'
      - series: 'tsdb_volume_full{volume="1"}'
        values: '0x360'
      - series: 'tsdb_tier_scrub_unrepairable_total{store="0"}'
        values: '0x288 1x72'
      - series: 'tsdb_tier_scrub_unrepairable_total{store="1"}'
        values: '0x360'
      - series: 'tsdb_tier_scrub_oldest_age_seconds'
        values: '2500000x360'

    alert_rule_test:
      - eval_time: 26h
        alertname: TsdbTierFull7d
        exp_alerts:
          - exp_labels:
              severity: warning
              store: "0"
            exp_annotations:
              summary: "tsdb tier store 0 projected to reach 95% put cap within 7 days"
              description: "Tier store 0 is projected from its 1-day growth slope to reach the 95% chunk-put cap within 7 days (or is already at or above 95%). Settles wait above 95%, causing young data on the fast disk to fill towards young_high_pct (FULL). Add tier storage or adjust retention before inserts are refused."
          - exp_labels:
              severity: warning
              store: "2"
            exp_annotations:
              summary: "tsdb tier store 2 projected to reach 95% put cap within 7 days"
              description: "Tier store 2 is projected from its 1-day growth slope to reach the 95% chunk-put cap within 7 days (or is already at or above 95%). Settles wait above 95%, causing young data on the fast disk to fill towards young_high_pct (FULL). Add tier storage or adjust retention before inserts are refused."
          - exp_labels:
              severity: warning
              store: "3"
            exp_annotations:
              summary: "tsdb tier store 3 projected to reach 95% put cap within 7 days"
              description: "Tier store 3 is projected from its 1-day growth slope to reach the 95% chunk-put cap within 7 days (or is already at or above 95%). Settles wait above 95%, causing young data on the fast disk to fill towards young_high_pct (FULL). Add tier storage or adjust retention before inserts are refused."

      - eval_time: 22h
        alertname: TsdbTierStoreDown
        exp_alerts:
          - exp_labels:
              severity: critical
              store: "1"
            exp_annotations:
              summary: "tsdb tier store 1 is DOWN (state=4)"
              description: "Tier store 1 is not UP (state 1=missing, 2=other_id, 3=damaged, 4=ioerr, 6=stalled). Reads decode around it while within redundancy margin, but settles and chunk deletes are paused until the store recovers or is replaced via \`tsdb DIR tier lost\`."

      - eval_time: 25h
        alertname: TsdbInsertsRefusedFull
        exp_alerts:
          - exp_labels:
              severity: critical
              volume: "0"
            exp_annotations:
              summary: "tsdb volume 0 is FULL and refusing inserts"
              description: "Volume 0 filesystem fill reached young_high_pct (90% default). Inserts, appends, and replaces are refused with UNAVAILABLE (TSDB_WHY_FULL) before the WAL hits ENOSPC; deletes and drops remain allowed. Free space or restore tier settling to clear FULL (below young_high_pct - 2)."

      - eval_time: 25h
        alertname: TsdbTierScrubUnrepairable
        exp_alerts:
          - exp_labels:
              severity: critical
              store: "0"
            exp_annotations:
              summary: "tsdb tier scrub found unrepairable damage on store 0"
              description: "Background tier scrub detected at least one unrepairable chunk on store 0 (single-copy store or insufficient surviving chunks for erasure reconstruction). Check tsdbd logs for the affected volume, object, and partition and run \`tsdb DIR tier salvage\` if needed."

      - eval_time: 25h
        alertname: TsdbTierScrubOverdue
        exp_alerts:
          - exp_labels:
              severity: warning
            exp_annotations:
              summary: "tsdb tier scrub pass age exceeds 28 days (2.5e+06s)"
              description: "The oldest tier store scrub pass age has exceeded 28 days (2x the default 14-day scrub_days schedule). Check whether scrub is blocked by a DOWN store, a long rebuild or shrink, or an overly low scrub_mb_s limit."
EOF

promtool test rules "$tmp/test.yml"
echo "test_alert_rules: ok"

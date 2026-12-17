# load-lab Grafana dashboard

This directory contains the reproducible, versioned observability assets for `load-lab`:

- `load-lab-dashboard.json` — Grafana dashboard (schema 39) using the real metrics exported by
  `load-lab --metrics-addr` / `--metrics-out`.
- `prometheus.yml` — local Prometheus scrape config for `127.0.0.1:9095`.
- `provisioning/datasources/prometheus.yml` — Grafana datasource with fixed uid `prometheus`.
- `provisioning/dashboards/load-lab.yml` — Grafana dashboard provider.
- `validate_dashboard.py` — validates the JSON structure and checks that every dashboard query
  references a metric emitted by `crates/load-lab`.

## Metrics and measurement scope

All strategy metrics have `strategy` (`polling`, `listen_notify`, `kyber_client`), `scenario`
(`XS`…`XL` or `custom`) and `seed` labels. The dashboard panels use:

- `load_lab_strategy_offered_rate_hz`, `load_lab_strategy_delivered_rate_hz`,
  `load_lab_strategy_observed_rate_hz`
- `load_lab_strategy_backlog_max`, `load_lab_strategy_backlog_final`
- `load_lab_strategy_generator_cpu_percent`, `load_lab_strategy_generator_cpu_seconds`
- `load_lab_strategy_generator_rss_bytes_peak`, `load_lab_strategy_generator_rss_bytes_last`
- `load_lab_strategy_wal_delta_bytes`
- `load_lab_strategy_final_match`, `load_lab_strategy_divergent`
- `load_lab_strategy_latency_seconds` (`quantile` label `0.5`, `0.95`, `0.99`)
- `load_lab_strategy_written_total`, `load_lab_strategy_observed_total`,
  `load_lab_strategy_coalesced_total`, `load_lab_strategy_unobserved_total`,
  `load_lab_strategy_errors_total`
- `load_lab_strategy_stop_reason_info`

**Generator CPU/RSS** panels are the `load-lab` client process (all threads), sampled during each
strategy from Linux `/proc/self/stat` and `/proc/self/statm`. **PostgreSQL backend CPU/RSS is not
collected or displayed.** **WAL delta** is measured with `pg_current_wal_lsn()` and
`pg_wal_lsn_diff()` and is cluster-wide WAL produced during the strategy window, not only WAL from
the lab table.

## Reproducible local run

Build and start the exporter with the XS scenario (about 6–7 seconds):

```sh
mise x -- cargo build --release -p load-lab --locked
./target/release/load-lab --scenario XS --seed 7 \
  --metrics-addr 127.0.0.1:9095 \
  --metrics-out /tmp/load-lab.metrics.prom \
  > /tmp/load-lab.json &
curl -fsS http://127.0.0.1:9095/metrics | head -40
wait
```

Check the final exposition and JSON:

```sh
grep '^load_lab_strategy_' /tmp/load-lab.metrics.prom | head -40
python3 -m json.tool /tmp/load-lab.json >/dev/null
```

For a longer scrape window, use `--scenario S --seed 7` (bounded by its scenario limits) or a
custom bounded run such as `--updates 400 --interval-ms 25 --max-duration-ms 30000`.
The HTTP server exists only while `load-lab` is running; `--metrics-out` preserves the final
exposition after exit.

Observed local XS run on 2026-12-16 (Rust 1.100.1, PostgreSQL 19.0, Kyber 0.1.1, seed 7,
`trace_fingerprint=06fa9367b6c91156`): all three strategies finished with
`stop_reason=completed`, `final_match=true`, `divergent=false` and zero errors. Offered,
delivered and observed rates were about 50.9–51.1 Hz; max backlog was 1 and final backlog 0.
Generator CPU was 0.46–1.39%, generator RSS peak was 5,525,504–6,533,120 bytes, and WAL deltas
were 11,784 / 28,712 / 14,416 bytes for polling / listen_notify / kyber_client. The live
`/metrics` scrape returned 65 lines and the final exposition 112 lines. These are single-host
smoke observations, not saturation points; repeat with a different seed and preserve the raw
JSON and metrics files when comparing runs.

## Validate the dashboard

```sh
python3 -m json.tool benchmarks/grafana/load-lab-dashboard.json >/dev/null
mise x -- python3 benchmarks/grafana/validate_dashboard.py
```

The script checks that the JSON parses, panel ids are unique, every panel has targets, and every
`load_lab_*` metric in a query is emitted by `crates/load-lab` (it does not require a live
Prometheus).

## Prometheus scrape and provisioning

A minimal local setup with Docker (Linux host networking so containers reach `127.0.0.1`):

```sh
docker run -d --name formicarium-prometheus --network host \
  -v "$PWD/benchmarks/grafana/prometheus.yml:/etc/prometheus/prometheus.yml:ro" \
  prom/prometheus

docker run -d --name formicarium-grafana --network host \
  -e GF_SECURITY_ADMIN_PASSWORD=admin \
  -v "$PWD/benchmarks/grafana/provisioning:/etc/grafana/provisioning:ro" \
  -v "$PWD/benchmarks/grafana/load-lab-dashboard.json:/var/lib/grafana/dashboards/load-lab-dashboard.json:ro" \
  grafana/grafana
```

Then start a bounded `load-lab` run with `--metrics-addr 127.0.0.1:9095`, open
`http://127.0.0.1:3000` (admin/admin) and find **Formicarium load-lab** in the Formicarium folder.
The Prometheus scrape interval is 1s so the short XS run is captured while `load-lab` is alive.
Repeated runs with the same `scenario`/`seed`/`strategy` labels overwrite the same Prometheus
series; change `--seed` to keep runs separate.

Stop and remove the local containers when done:

```sh
docker rm -f formicarium-prometheus formicarium-grafana
```

### Manual import

1. In Grafana open **Dashboards → New → Import** and upload
   `benchmarks/grafana/load-lab-dashboard.json`.
2. Select a Prometheus datasource. The dashboard expects uid `prometheus`; if your datasource has
   another uid, update the datasource references in the JSON or provision the included datasource
   file.
3. Save the dashboard. A live `load-lab --metrics-addr 127.0.0.1:9095` run populates the panels.

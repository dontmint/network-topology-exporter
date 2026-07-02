# network-topology-exporter

Turns Beyla eBPF network-flow metrics into **graph-oriented topology metrics** that a
Grafana MapGL (`vaduga-mapgl-panel`) topology panel can consume with near-zero PromQL.

It moves the fragile IP→inventory enrichment + graph-shaping logic **out of a 200-line
nested-`label_replace` PromQL query** and into a small, testable Go service.

## Why a service (and not the Alloy/OTLP pipeline)

The genuinely custom part is a **join** between flow endpoints and a static inventory lookup
metric (IP → hostname/group/env, typically a few hundred rows) plus **graph shaping** (node
synthesis, short labels, namespaces). That is not expressible cleanly in the pipeline here:

- Slim Alloy builds often lack `otelcol.processor.transform`, `otelcol.connector.servicegraph`,
  `otelcol.connector.spanmetrics`, or `otelcol.receiver.otlp`.
- `servicegraph`/`spanmetrics` operate on **traces**, but the source here is the
  `beyla_network_flow_bytes_total` **metric** (Beyla NetO11y), not spans.
- OTTL (`transform`/`attributes`) has **no lookup-table join** primitive, so inventory
  enrichment would mean hard-coding hundreds of per-IP conditions that must be regenerated.
- Node/anchor rows are a **set aggregation** over all endpoints, not a per-point stream op.

So enrichment lives in code. The service reads flow rates and the inventory lookup table from
VictoriaMetrics/Prometheus and is scraped by Alloy (or any Prometheus scraper) like any other
exporter.

## Metric schema (contract)

Node / anchor:

```
network_topology_node{node="<id>", node_label="<short>", namespace="<group|external>", group="<group>", env="<env>"} 1
```

Edge (gauge, bytes/sec, natural orientation, `direction` preserved):

```
network_topology_edge_bytes_per_second{source="<id>", target="<id>", source_namespace="...", target_namespace="...", dst_port="<port>", transport="tcp|udp|...", direction="request|response|unknown"} <bps>
```

- `<id>` = resolved hostname if the IP is in inventory, else the raw IP.
- `node_label` = first DNS segment for hostnames; IP literals kept intact.
- `namespace` = inventory `group`, or `external` when unknown.
- **Direction is not reversed here.** The metric is the true flow orientation; the
  response-arrow reversal is a panel-side presentation concern.
- **Staleness:** each refresh rebuilds the exposed series from scratch, so a flow that
  stops is no longer emitted and Prometheus staleness makes the edge/node disappear.

`network_topology_edge_packets` / `_connections` are intentionally **not** emitted:
`beyla_network_flow_bytes_total` only carries bytes.

## How it works

Every `NTE_REFRESH_INTERVAL` the service runs two instant queries against the metrics backend:

1. `sum by (src_address,dst_address,dst_port,transport,direction)(rate(beyla_network_flow_bytes_total[<lookback>]))`
   — the `sum by` drops the observer `instance` and sums ephemeral `src_port` values, deduping multiple observers of one flow per destination port.
2. `<inventory_metric>{job="<inventory-job>"}` — the IP→hostname/group/env lookup table.

`BuildTopology` (pure, unit-tested) enriches endpoints and emits the node + edge series.

## Configuration (env or flags)

| Env | Flag | Default | Meaning |
|---|---|---|---|
| `NTE_VM_URL` | `-vm-url` | `http://127.0.0.1:8428` | VM/Prometheus query base URL |
| `NTE_VM_USERNAME` / `NTE_VM_PASSWORD` | — | empty | optional basic auth for VM |
| `NTE_INVENTORY_METRIC` | `-inventory-metric` | `inventory_ip_info` | inventory lookup metric name |
| `NTE_INVENTORY_JOB` | `-inventory-job` | `inventory_lookup` | `job` label on that metric |
| `NTE_LOOKBACK` | `-lookback` | `5m` | `rate()` lookback window |
| `NTE_MIN_BPS` | `-min-bps` | `0` | drop edges at/below this bytes/sec |
| `NTE_REFRESH_INTERVAL` | `-refresh` | `30s` | recompute interval |
| `NTE_LISTEN_ADDR` | `-listen` | `127.0.0.1:9315` | `/metrics` listen address |
| `NTE_QUERY_TIMEOUT` | — | `20s` | per-query HTTP timeout |

Endpoints: `GET /metrics`, `GET /-/healthy`.

## Build / test / run

```bash
go test ./...
go build -trimpath -ldflags "-s -w -X main.version=dev" -o network-topology-exporter ./...
NTE_VM_URL=http://127.0.0.1:8428 ./network-topology-exporter
```

### Release binary (GitHub Actions)

Tag `v*` on this repository triggers `.github/workflows/build-and-release.yml` (AlmaLinux 8,
`CGO_ENABLED=0`). The workflow publishes `network-topology-exporter-linux-amd64.xz` with SHA256
checksums in the release notes. Pin those checksums in your deployment automation.

Run the exporter on the same host as VictoriaMetrics (loopback query URL). A co-located Alloy
(or other scraper) scrapes `/metrics` and remote-writes the topology series.

## Deployment

Run **one instance** co-located with your metrics store (avoid duplicate `network_topology_*`
series from multiple writers).

Typical layout:

1. Install the release binary + systemd unit (see `systemd/network-topology-exporter.service`).
2. Configure `/etc/network-topology-exporter/config.env` (copy from `config.example.env`).
3. Point your scraper at `127.0.0.1:9315` with `honor_labels = true`.

Verify:

```bash
curl -s 127.0.0.1:9315/-/healthy
curl -s 127.0.0.1:9315/metrics | grep -c network_topology_
journalctl -u network-topology-exporter -n 20
```

// Command network-topology-exporter turns Beyla network-flow metrics into
// graph-oriented topology metrics (network_topology_node and
// network_topology_edge_bytes_per_second) by enriching flow endpoints with the
// inventory lookup metric (IP → hostname/group/env).
//
// It periodically queries VictoriaMetrics for the deduped host-pair flow rates
// and the inventory lookup table, runs the pure BuildTopology transform, and
// exposes the result on /metrics for Alloy to scrape and remote_write. Because
// each refresh rebuilds the exposed series from scratch, a flow that stops is
// simply no longer emitted, so Prometheus staleness makes the edge disappear.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// version is injected at link time (-ldflags "-X main.version=…").
var version = "dev"

type config struct {
	vmURL        string
	vmUsername   string
	vmPassword   string
	inventoryMetric string
	inventoryJob    string
	lookback     string
	minBps       float64
	refresh      time.Duration
	listenAddr   string
	queryTimeout time.Duration
}

func loadConfig() config {
	c := config{
		vmURL:        envOr("NTE_VM_URL", "http://127.0.0.1:8428"),
		vmUsername:   os.Getenv("NTE_VM_USERNAME"),
		vmPassword:   os.Getenv("NTE_VM_PASSWORD"),
		inventoryMetric: envOr("NTE_INVENTORY_METRIC", "inventory_ip_info"),
		inventoryJob:    envOr("NTE_INVENTORY_JOB", "inventory_lookup"),
		lookback:     envOr("NTE_LOOKBACK", "5m"),
		listenAddr:   envOr("NTE_LISTEN_ADDR", "127.0.0.1:9315"),
	}
	c.minBps = envFloat("NTE_MIN_BPS", 0)
	c.refresh = envDuration("NTE_REFRESH_INTERVAL", 30*time.Second)
	c.queryTimeout = envDuration("NTE_QUERY_TIMEOUT", 20*time.Second)

	// Flags override env for ad-hoc runs.
	flag.StringVar(&c.vmURL, "vm-url", c.vmURL, "VictoriaMetrics/Prometheus query base URL")
	flag.StringVar(&c.inventoryMetric, "inventory-metric", c.inventoryMetric, "inventory lookup metric name")
	flag.StringVar(&c.inventoryJob, "inventory-job", c.inventoryJob, "job label on the inventory lookup metric")
	flag.StringVar(&c.lookback, "lookback", c.lookback, "rate() lookback window")
	flag.Float64Var(&c.minBps, "min-bps", c.minBps, "drop edges at/below this bytes/sec")
	flag.DurationVar(&c.refresh, "refresh", c.refresh, "refresh interval")
	flag.StringVar(&c.listenAddr, "listen", c.listenAddr, "listen address for /metrics")
	flag.Parse()
	return c
}

func main() {
	cfg := loadConfig()
	log.SetFlags(log.LstdFlags | log.LUTC)

	b := &builder{cfg: cfg, client: &http.Client{Timeout: cfg.queryTimeout}}

	// snapshot holds the current *prometheus.Registry; swapped atomically each tick.
	var snapshot atomic.Pointer[prometheus.Registry]
	// Serve an empty registry until the first successful refresh.
	snapshot.Store(prometheus.NewRegistry())

	refreshOnce := func() {
		reg, err := b.build(context.Background())
		if err != nil {
			log.Printf("refresh failed (keeping previous snapshot): %v", err)
			return
		}
		snapshot.Store(reg)
	}

	refreshOnce()
	go func() {
		t := time.NewTicker(cfg.refresh)
		defer t.Stop()
		for range t.C {
			refreshOnce()
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		promhttp.HandlerFor(snapshot.Load(), promhttp.HandlerOpts{}).ServeHTTP(w, r)
	})
	mux.HandleFunc("/-/healthy", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok\n")
	})

	log.Printf("network-topology-exporter %s listening on %s (vm=%s lookback=%s refresh=%s)",
		version, cfg.listenAddr, cfg.vmURL, cfg.lookback, cfg.refresh)
	if err := http.ListenAndServe(cfg.listenAddr, mux); err != nil {
		log.Fatalf("http server: %v", err)
	}
}

// builder queries VM and renders a registry snapshot.
type builder struct {
	cfg    config
	client *http.Client
}

func (b *builder) build(ctx context.Context) (*prometheus.Registry, error) {
	flowExpr := fmt.Sprintf(
		"sum by (src_address,dst_address,dst_port,transport,direction)(rate(beyla_network_flow_bytes_total[%s]))",
		b.cfg.lookback,
	)
	flowSamples, err := b.query(ctx, flowExpr)
	if err != nil {
		return nil, fmt.Errorf("flow query: %w", err)
	}
	invSamples, err := b.query(ctx, fmt.Sprintf("%s{job=%q}", b.cfg.inventoryMetric, b.cfg.inventoryJob))
	if err != nil {
		return nil, fmt.Errorf("inventory query: %w", err)
	}

	flows := make([]FlowEdge, 0, len(flowSamples))
	for _, s := range flowSamples {
		if s.value <= b.cfg.minBps {
			continue
		}
		flows = append(flows, FlowEdge{
			SrcAddr:   s.metric["src_address"],
			DstAddr:   s.metric["dst_address"],
			DstPort:   s.metric["dst_port"],
			Transport: s.metric["transport"],
			Direction: s.metric["direction"],
			Bps:       s.value,
		})
	}

	inv := make(map[string]InvEntry, len(invSamples))
	for _, s := range invSamples {
		ip := s.metric["ip"]
		if ip == "" {
			continue
		}
		inv[ip] = InvEntry{
			Hostname: s.metric["hostname"],
			Group:    s.metric["group"],
			Env:      s.metric["env"],
		}
	}

	nodes, edges := BuildTopology(flows, inv)

	reg := prometheus.NewRegistry()
	nodeGauge := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "network_topology_node",
		Help: "Graph node (endpoint) resolved from Beyla flows and the inventory lookup metric. Value is always 1.",
	}, []string{"node", "node_label", "namespace", "group", "env"})
	edgeGauge := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "network_topology_edge_bytes_per_second",
		Help: "Graph edge throughput (bytes/sec) between two endpoints, natural orientation, direction preserved as a label.",
	}, []string{"source", "target", "source_namespace", "target_namespace", "dst_port", "transport", "direction"})
	reg.MustRegister(nodeGauge, edgeGauge)

	for _, n := range nodes {
		nodeGauge.WithLabelValues(n.ID, n.Label, n.Namespace, n.Group, n.Env).Set(1)
	}
	for _, e := range edges {
		edgeGauge.WithLabelValues(e.Source, e.Target, e.SourceNamespace, e.TargetNamespace, e.DstPort, e.Transport, e.Direction).Set(e.Bps)
	}

	log.Printf("refresh ok: %d nodes, %d edges (from %d flow series, %d inventory rows)",
		len(nodes), len(edges), len(flows), len(inv))
	return reg, nil
}

// promSample is one instant-query result element.
type promSample struct {
	metric map[string]string
	value  float64
}

type promResponse struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string  `json:"metric"`
			Value  [2]json.RawMessage `json:"value"`
		} `json:"result"`
	} `json:"data"`
	Error string `json:"error"`
}

func (b *builder) query(ctx context.Context, expr string) ([]promSample, error) {
	u := b.cfg.vmURL + "/api/v1/query"
	form := url.Values{}
	form.Set("query", expr)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if b.cfg.vmUsername != "" || b.cfg.vmPassword != "" {
		req.SetBasicAuth(b.cfg.vmUsername, b.cfg.vmPassword)
	}
	resp, err := b.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d: %s", resp.StatusCode, string(body))
	}
	var pr promResponse
	if err := json.Unmarshal(body, &pr); err != nil {
		return nil, err
	}
	if pr.Status != "success" {
		return nil, fmt.Errorf("query error: %s", pr.Error)
	}
	out := make([]promSample, 0, len(pr.Data.Result))
	for _, r := range pr.Data.Result {
		var raw string
		if err := json.Unmarshal(r.Value[1], &raw); err != nil {
			continue
		}
		f, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			continue
		}
		out = append(out, promSample{metric: r.Metric, value: f})
	}
	return out, nil
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envFloat(k string, def float64) float64 {
	if v := os.Getenv(k); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}

func envDuration(k string, def time.Duration) time.Duration {
	if v := os.Getenv(k); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

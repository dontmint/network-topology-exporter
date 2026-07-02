package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// End-to-end: mock VM returns a flow series and an inventory row; build() must
// emit the enriched node + edge series with the exact schema labels.
func TestBuilder_BuildFromMockVM(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		q := r.FormValue("query")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasPrefix(q, "sum by"):
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[
				{"metric":{"src_address":"10.0.0.1","dst_address":"10.0.0.2","dst_port":"443","transport":"tcp","direction":"request"},"value":[1,"1000"]},
				{"metric":{"src_address":"10.0.0.2","dst_address":"8.8.8.8","dst_port":"53","transport":"udp","direction":"response"},"value":[1,"500"]}
			]}}`))
		case strings.HasPrefix(q, "inventory_ip_info"):
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[
				{"metric":{"ip":"10.0.0.1","hostname":"a.node.example.com","group":"grp1","env":"prod"},"value":[1,"1"]},
				{"metric":{"ip":"10.0.0.2","hostname":"b.node.example.com","group":"grp1","env":"prod"},"value":[1,"1"]}
			]}}`))
		default:
			t.Fatalf("unexpected query: %s", q)
		}
	}))
	defer srv.Close()

	b := &builder{
		cfg:    config{vmURL: srv.URL, inventoryMetric: "inventory_ip_info", inventoryJob: "inventory_lookup", lookback: "5m"},
		client: &http.Client{Timeout: 5 * time.Second},
	}
	reg, err := b.build(context.Background())
	if err != nil {
		t.Fatalf("build: %v", err)
	}

	got := renderRegistry(t, reg)

	wantEdges := []string{
		`network_topology_edge_bytes_per_second{direction="request",dst_port="443",source="a.node.example.com",source_namespace="grp1",target="b.node.example.com",target_namespace="grp1",transport="tcp"} = 1000`,
		`network_topology_edge_bytes_per_second{direction="response",dst_port="53",source="b.node.example.com",source_namespace="grp1",target="8.8.8.8",target_namespace="external",transport="udp"} = 500`,
	}
	wantNodes := []string{
		`network_topology_node{env="",group="",namespace="external",node="8.8.8.8",node_label="8.8.8.8"} = 1`,
		`network_topology_node{env="prod",group="grp1",namespace="grp1",node="a.node.example.com",node_label="a"} = 1`,
		`network_topology_node{env="prod",group="grp1",namespace="grp1",node="b.node.example.com",node_label="b"} = 1`,
	}
	for _, w := range append(wantEdges, wantNodes...) {
		if !contains(got, w) {
			t.Errorf("missing series:\n  %s\ngot:\n%s", w, strings.Join(got, "\n"))
		}
	}
}

// renderRegistry flattens gathered metrics into deterministic "name{sorted labels} = value" lines.
func renderRegistry(t *testing.T, reg *prometheus.Registry) []string {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	var out []string
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			labels := m.GetLabel()
			parts := make([]string, 0, len(labels))
			for _, l := range labels {
				parts = append(parts, fmt.Sprintf("%s=%q", l.GetName(), l.GetValue()))
			}
			sort.Strings(parts)
			out = append(out, fmt.Sprintf("%s{%s} = %v", mf.GetName(), strings.Join(parts, ","), m.GetGauge().GetValue()))
		}
	}
	return out
}

func contains(hay []string, needle string) bool {
	for _, s := range hay {
		if s == needle {
			return true
		}
	}
	return false
}

package main

import "testing"

// The canonical case from the RFC: flows A->B and B->C must yield exactly
// 3 nodes and 2 edges.
func TestBuildTopology_ABBC(t *testing.T) {
	inv := map[string]InvEntry{
		"10.0.0.1": {Hostname: "a.node.example.com", Group: "grp1", Env: "prod"},
		"10.0.0.2": {Hostname: "b.node.example.com", Group: "grp1", Env: "prod"},
		"10.0.0.3": {Hostname: "c.node.example.com", Group: "grp2", Env: "prod"},
	}
	flows := []FlowEdge{
		{SrcAddr: "10.0.0.1", DstAddr: "10.0.0.2", DstPort: "443", Transport: "tcp", Direction: "request", Bps: 100},
		{SrcAddr: "10.0.0.2", DstAddr: "10.0.0.3", DstPort: "443", Transport: "tcp", Direction: "request", Bps: 200},
	}

	nodes, edges := BuildTopology(flows, inv)

	if len(nodes) != 3 {
		t.Fatalf("expected 3 nodes, got %d: %+v", len(nodes), nodes)
	}
	if len(edges) != 2 {
		t.Fatalf("expected 2 edges, got %d: %+v", len(edges), edges)
	}

	// node ids are resolved hostnames, labels are the short first segment.
	byID := map[string]Node{}
	for _, n := range nodes {
		byID[n.ID] = n
	}
	a, ok := byID["a.node.example.com"]
	if !ok {
		t.Fatalf("missing node a: %+v", nodes)
	}
	if a.Label != "a" || a.Namespace != "grp1" || a.Group != "grp1" || a.Env != "prod" {
		t.Fatalf("node a mismatch: %+v", a)
	}
}

// Observer dedup + name collapse: the same host-pair seen from two observers
// (already summed in PromQL) plus two src_names on the same address collapse to
// one edge with summed bps.
func TestBuildTopology_CollapseSameEndpoints(t *testing.T) {
	inv := map[string]InvEntry{
		"10.0.0.1": {Hostname: "a.node.example.com", Group: "grp1", Env: "prod"},
		"10.0.0.2": {Hostname: "b.node.example.com", Group: "grp1", Env: "prod"},
	}
	flows := []FlowEdge{
		{SrcAddr: "10.0.0.1", DstAddr: "10.0.0.2", DstPort: "443", Transport: "tcp", Direction: "request", Bps: 100},
		{SrcAddr: "10.0.0.1", DstAddr: "10.0.0.2", DstPort: "443", Transport: "tcp", Direction: "request", Bps: 50},
	}
	nodes, edges := BuildTopology(flows, inv)
	if len(nodes) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(nodes))
	}
	if len(edges) != 1 {
		t.Fatalf("expected 1 collapsed edge, got %d: %+v", len(edges), edges)
	}
	if edges[0].Bps != 150 {
		t.Fatalf("expected summed bps 150, got %v", edges[0].Bps)
	}
}

// Unknown IPs fall back to the raw IP as node id, "external" namespace, and the
// IP is kept intact as the label.
func TestBuildTopology_ExternalFallback(t *testing.T) {
	inv := map[string]InvEntry{
		"10.0.0.1": {Hostname: "a.node.example.com", Group: "grp1", Env: "prod"},
	}
	flows := []FlowEdge{
		{SrcAddr: "10.0.0.1", DstAddr: "8.8.8.8", DstPort: "53", Transport: "udp", Direction: "response", Bps: 42},
	}
	nodes, edges := BuildTopology(flows, inv)
	if len(edges) != 1 {
		t.Fatalf("expected 1 edge, got %d", len(edges))
	}
	e := edges[0]
	if e.Target != "8.8.8.8" || e.TargetNamespace != "external" {
		t.Fatalf("external target mismatch: %+v", e)
	}
	if e.Direction != "response" {
		t.Fatalf("direction must be preserved (no reversal in metric), got %q", e.Direction)
	}
	if e.DstPort != "53" {
		t.Fatalf("dst_port must be preserved, got %q", e.DstPort)
	}
	var ext Node
	for _, n := range nodes {
		if n.ID == "8.8.8.8" {
			ext = n
		}
	}
	if ext.Label != "8.8.8.8" || ext.Namespace != "external" || ext.Group != "" {
		t.Fatalf("external node mismatch: %+v", ext)
	}
}

func TestBuildTopology_DifferentDstPorts(t *testing.T) {
	inv := map[string]InvEntry{
		"10.0.0.1": {Hostname: "a.node.example.com", Group: "grp1", Env: "prod"},
		"10.0.0.2": {Hostname: "b.node.example.com", Group: "grp1", Env: "prod"},
	}
	flows := []FlowEdge{
		{SrcAddr: "10.0.0.1", DstAddr: "10.0.0.2", DstPort: "443", Transport: "tcp", Direction: "request", Bps: 100},
		{SrcAddr: "10.0.0.1", DstAddr: "10.0.0.2", DstPort: "80", Transport: "tcp", Direction: "request", Bps: 200},
	}
	_, edges := BuildTopology(flows, inv)
	if len(edges) != 2 {
		t.Fatalf("expected 2 edges for different dst_port, got %d: %+v", len(edges), edges)
	}
}

func TestShortLabel(t *testing.T) {
	cases := map[string]string{
		"eu-ov-300z.host.example.com": "eu-ov-300z",
		"10.0.0.1":                               "10.0.0.1",
		"2001:db8::1":                            "2001:db8::1",
		"singleword":                             "singleword",
	}
	for in, want := range cases {
		if got := shortLabel(in); got != want {
			t.Errorf("shortLabel(%q) = %q, want %q", in, got, want)
		}
	}
}

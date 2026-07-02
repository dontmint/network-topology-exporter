package main

import (
	"net"
	"sort"
	"strings"
)

// FlowEdge is one deduped host-pair flow as returned by VictoriaMetrics for
//
//	sum by (src_address,dst_address,dst_port,transport,direction)(rate(beyla_network_flow_bytes_total[<lookback>]))
//
// The observer `instance` label is intentionally dropped by the `sum by (...)`,
// and ephemeral src_port values are summed away, so multiple Beyla observers
// that saw the same flow collapse to one edge per destination port.
type FlowEdge struct {
	SrcAddr   string
	DstAddr   string
	DstPort   string
	Transport string
	Direction string
	Bps       float64
}

// InvEntry is one row of the inventory lookup metric keyed by IP.
type InvEntry struct {
	Hostname string
	Group    string
	Env      string
}

// Node is an emitted network_topology_node series.
type Node struct {
	ID        string // resolved hostname if in inventory, else raw IP
	Label     string // short label: first DNS segment for hostnames, IP kept intact
	Namespace string // inventory group, or "external" when unknown
	Group     string // inventory group ("" when unknown)
	Env       string // inventory env ("" when unknown)
}

// Edge is an emitted network_topology_edge_bytes_per_second series. Orientation is
// the natural flow orientation (source = src endpoint, target = dst endpoint);
// `direction` is preserved as a label. The panel is responsible for the
// response-arrow reversal, not the metric.
type Edge struct {
	Source          string
	Target          string
	SourceNamespace string
	TargetNamespace string
	DstPort         string
	Transport       string
	Direction       string
	Bps             float64
}

// resolve maps an endpoint IP to its inventory identity. When the IP is not in
// inventory the raw IP becomes the node id and the namespace is "external".
func resolve(addr string, inv map[string]InvEntry) (id, namespace, group, env string) {
	if e, ok := inv[addr]; ok && e.Hostname != "" {
		return e.Hostname, nsOrExternal(e.Group), e.Group, e.Env
	}
	return addr, "external", "", ""
}

func nsOrExternal(group string) string {
	if group == "" {
		return "external"
	}
	return group
}

// shortLabel returns the first DNS segment for hostnames and keeps IP literals
// intact (IPv4 and IPv6).
func shortLabel(id string) string {
	if net.ParseIP(id) != nil {
		return id
	}
	if i := strings.IndexByte(id, '.'); i > 0 {
		return id[:i]
	}
	return id
}

// edgeKey groups parallel edges the same way edge_id does downstream.
type edgeKey struct {
	source, target, dstPort, transport, direction string
}

// BuildTopology is the pure enrichment transform: it turns deduped flow edges
// plus the inventory map into the node and edge series that back the schema
// contract. It is deterministic (sorted output) so tests and scrapes are stable.
func BuildTopology(flows []FlowEdge, inv map[string]InvEntry) ([]Node, []Edge) {
	nodes := map[string]Node{}
	edges := map[edgeKey]*Edge{}

	addNode := func(id, namespace, group, env string) {
		if _, ok := nodes[id]; ok {
			return
		}
		nodes[id] = Node{
			ID:        id,
			Label:     shortLabel(id),
			Namespace: namespace,
			Group:     group,
			Env:       env,
		}
	}

	for _, f := range flows {
		srcID, srcNS, srcGroup, srcEnv := resolve(f.SrcAddr, inv)
		dstID, dstNS, dstGroup, dstEnv := resolve(f.DstAddr, inv)

		addNode(srcID, srcNS, srcGroup, srcEnv)
		addNode(dstID, dstNS, dstGroup, dstEnv)

		k := edgeKey{srcID, dstID, f.DstPort, f.Transport, f.Direction}
		if e, ok := edges[k]; ok {
			// Distinct src_name/dst_name that resolve to the same node id collapse; sum them.
			e.Bps += f.Bps
			continue
		}
		edges[k] = &Edge{
			Source:          srcID,
			Target:          dstID,
			SourceNamespace: srcNS,
			TargetNamespace: dstNS,
			DstPort:         f.DstPort,
			Transport:       f.Transport,
			Direction:       f.Direction,
			Bps:             f.Bps,
		}
	}

	nodeList := make([]Node, 0, len(nodes))
	for _, n := range nodes {
		nodeList = append(nodeList, n)
	}
	sort.Slice(nodeList, func(i, j int) bool { return nodeList[i].ID < nodeList[j].ID })

	edgeList := make([]Edge, 0, len(edges))
	for _, e := range edges {
		edgeList = append(edgeList, *e)
	}
	sort.Slice(edgeList, func(i, j int) bool {
		if edgeList[i].Source != edgeList[j].Source {
			return edgeList[i].Source < edgeList[j].Source
		}
		if edgeList[i].Target != edgeList[j].Target {
			return edgeList[i].Target < edgeList[j].Target
		}
		if edgeList[i].DstPort != edgeList[j].DstPort {
			return edgeList[i].DstPort < edgeList[j].DstPort
		}
		if edgeList[i].Transport != edgeList[j].Transport {
			return edgeList[i].Transport < edgeList[j].Transport
		}
		return edgeList[i].Direction < edgeList[j].Direction
	})

	return nodeList, edgeList
}

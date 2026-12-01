package node

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sort"
	"strings"
	"time"

	"streamforge/internal/cluster"
	"streamforge/internal/wire"
)

type httpServer struct {
	srv  *http.Server
	addr string
}

func (h *httpServer) stop() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	h.srv.Shutdown(ctx)
}

func startHTTP(n *Node, addr string) (*httpServer, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	// Liveness: the event loop answers within a second.
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if !n.Do(ctx, func(*cluster.Broker) {}) {
			http.Error(w, "event loop unresponsive", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ok")
	})
	// Readiness: a controller is known and no local replica is offline or damaged.
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		var reason string
		ok := n.Do(ctx, func(b *cluster.Broker) {
			st := b.Status()
			switch {
			case !st.ControllerUp:
				reason = "no controller"
			default:
				for _, p := range st.Partitions {
					if p.Offline {
						reason = "replica offline: " + p.TP.String()
						return
					}
					if p.Degraded {
						reason = "replica degraded: " + p.TP.String()
						return
					}
				}
			}
		})
		if !ok {
			reason = "event loop unresponsive"
		}
		if reason != "" {
			http.Error(w, reason, http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ready")
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		var st wire.StatusInfo
		if !n.Do(ctx, func(b *cluster.Broker) { st = statusInfo(b) }) {
			http.Error(w, "event loop unresponsive", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		writeMetrics(w, n, st)
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		srv.Serve(ln)
	}()
	return &httpServer{srv: srv, addr: ln.Addr().String()}, nil
}

func writeMetrics(w http.ResponseWriter, n *Node, st wire.StatusInfo) {
	var sb strings.Builder
	gauge := func(name, help string, v any, labels string) {
		fmt.Fprintf(&sb, "# HELP %s %s\n# TYPE %s gauge\n%s%s %v\n", name, help, name, name, labels, v)
	}
	counter := func(name, help string, v any, labels string) {
		fmt.Fprintf(&sb, "# HELP %s %s\n# TYPE %s counter\n%s%s %v\n", name, help, name, name, labels, v)
	}
	gauge("streamforge_connections", "Open client connections.", n.stats.conns.Load(), "")
	counter("streamforge_connections_accepted_total", "Accepted connections.", n.stats.accepted.Load(), "")
	counter("streamforge_auth_failures_total", "Failed handshakes.", n.stats.authFailures.Load(), "")
	counter("streamforge_slow_clients_closed_total", "Clients disconnected for not draining responses.", n.stats.slowClosed.Load(), "")
	counter("streamforge_forbidden_requests_total", "Requests refused by access control.", n.stats.forbidden.Load(), "")
	counter("streamforge_bytes_in_total", "Client request bytes received.", n.stats.bytesIn.Load(), "")
	counter("streamforge_bytes_out_total", "Client response bytes sent.", n.stats.bytesOut.Load(), "")
	counter("streamforge_peer_messages_sent_total", "Replication messages queued to peers.", n.stats.peerSent.Load(), "")
	counter("streamforge_peer_messages_received_total", "Replication messages received.", n.stats.peerRecv.Load(), "")
	counter("streamforge_peer_messages_dropped_total", "Replication messages dropped (link down or queue full).", n.stats.peerDropped.Load(), "")
	gauge("streamforge_event_loop_max_batch_ms", "Longest event loop batch since start.", n.stats.loopMaxMs.Load(), "")
	fmt.Fprintf(&sb, "# HELP streamforge_requests_total Requests by API.\n# TYPE streamforge_requests_total counter\n")
	for k := uint8(1); k < 15; k++ {
		fmt.Fprintf(&sb, "streamforge_requests_total{api=%q} %d\n", wire.APIName(k), n.stats.requests[k].Load())
	}
	gauge("streamforge_pending_bytes", "Produce bytes accepted but not yet resolved.", st.PendingBytes, "")
	gauge("streamforge_pending_bytes_peak", "Peak of pending produce bytes.", st.PeakPending, "")
	gauge("streamforge_topics", "Topics in the cluster metadata.", st.Topics, "")
	gauge("streamforge_groups", "Consumer groups in the cluster metadata.", st.Groups, "")
	gauge("streamforge_is_controller", "1 when this broker is the ready metadata leader.", b2i(st.MetaReady), "")
	gauge("streamforge_metadata_term", "Term of the metadata group.", st.MetaTerm, "")
	names := make([]string, 0, len(st.Counters))
	for k := range st.Counters {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, k := range names {
		counter("streamforge_broker_"+k+"_total", "Broker counter "+k+".", st.Counters[k], "")
	}
	type pm struct {
		name, help string
		val        func(p wire.PartitionState) any
	}
	for _, m := range []pm{
		{"streamforge_partition_log_end_offset", "Next offset to be written.", func(p wire.PartitionState) any { return p.LogEnd }},
		{"streamforge_partition_log_start_offset", "Earliest retained offset.", func(p wire.PartitionState) any { return p.LogStart }},
		{"streamforge_partition_log_bytes", "Bytes in the partition log.", func(p wire.PartitionState) any { return p.LogBytes }},
		{"streamforge_partition_is_leader", "1 when this replica leads the partition.", func(p wire.PartitionState) any { return b2i(p.Role == "leader") }},
		{"streamforge_partition_degraded", "1 when the replica's data log needs repair.", func(p wire.PartitionState) any { return b2i(p.Degraded) }},
		{"streamforge_partition_offline", "1 when the replica is stopped after a failure.", func(p wire.PartitionState) any { return b2i(p.Offline) }},
		{"streamforge_partition_apply_lag", "Committed minus applied replication index.", func(p wire.PartitionState) any { return p.Commit - p.Applied }},
	} {
		if len(st.Partitions) == 0 {
			continue
		}
		fmt.Fprintf(&sb, "# HELP %s %s\n# TYPE %s gauge\n", m.name, m.help, m.name)
		for _, p := range st.Partitions {
			fmt.Fprintf(&sb, "%s{topic=%q,partition=\"%d\"} %v\n", m.name, p.TP.Topic, p.TP.Partition, m.val(p))
		}
	}
	w.Write([]byte(sb.String()))
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

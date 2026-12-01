// Command streamforged runs one stream.forge broker.
//
// Every flag has an environment variable of the same name in upper case with
// the prefix SF_ and dashes turned into underscores (-data becomes SF_DATA);
// an explicit flag wins.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"streamforge/internal/node"
	"streamforge/internal/tlsutil"
	"streamforge/internal/wire"
)

// Version is set at build time with -ldflags "-X main.Version=...".
var Version = "dev"

func main() {
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, sig, nil))
}

func envOr(name, def string) string {
	if v, ok := os.LookupEnv("SF_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_"))); ok {
		return v
	}
	return def
}

func envBool(name string) bool {
	v, _ := strconv.ParseBool(envOr(name, ""))
	return v
}

// ParsePeers parses "1=host:port,2=host:port".
func ParsePeers(s string) (map[int32]string, error) {
	out := map[int32]string{}
	if strings.TrimSpace(s) == "" {
		return out, nil
	}
	for _, part := range strings.Split(s, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("peer %q: expected id=host:port", part)
		}
		id, err := strconv.ParseInt(kv[0], 10, 32)
		if err != nil || id <= 0 {
			return nil, fmt.Errorf("peer %q: id must be a positive integer", part)
		}
		if kv[1] == "" {
			return nil, fmt.Errorf("peer %q: empty address", part)
		}
		if _, dup := out[int32(id)]; dup {
			return nil, fmt.Errorf("peer id %d listed twice", id)
		}
		out[int32(id)] = kv[1]
	}
	return out, nil
}

// run parses args, starts the broker and blocks until a signal arrives on sig.
// started, when non-nil, receives the running node (tests use it).
func run(args []string, stdout, stderr io.Writer, sig <-chan os.Signal, started chan<- *node.Node) int {
	fs := flag.NewFlagSet("streamforged", flag.ContinueOnError)
	fs.SetOutput(stderr)
	id := fs.Int("id", atoiOr(envOr("id", ""), 0), "broker id (positive integer, unique in the cluster)")
	listen := fs.String("listen", envOr("listen", "0.0.0.0:9092"), "address for clients and brokers")
	advertise := fs.String("advertise", envOr("advertise", ""), "address other brokers and clients use (default: the -peers entry for this id)")
	peers := fs.String("peers", envOr("peers", ""), "all brokers including this one, as id=host:port,id=host:port")
	data := fs.String("data", envOr("data", ""), "data directory (required)")
	httpAddr := fs.String("http", envOr("http", ""), "address for /healthz, /readyz and /metrics (empty disables)")
	authFile := fs.String("auth-file", envOr("auth-file", ""), "JSON file with the cluster key, users and access rules")
	anon := fs.Bool("insecure-anonymous", envBool("insecure-anonymous"), "run without authentication (single broker only; any client can read and write everything)")
	tlsCert := fs.String("tls-cert", envOr("tls-cert", ""), "PEM certificate for the listener")
	tlsKey := fs.String("tls-key", envOr("tls-key", ""), "PEM private key for the listener")
	tlsClientCA := fs.String("tls-client-ca", envOr("tls-client-ca", ""), "require client certificates signed by this CA")
	tlsCA := fs.String("tls-ca", envOr("tls-ca", ""), "CA file trusted when dialing other brokers")
	tlsName := fs.String("tls-server-name", envOr("tls-server-name", ""), "server name checked when dialing other brokers (default: host of the peer address)")
	logLevel := fs.String("log-level", envOr("log-level", "info"), "debug, info, warn or error")
	logFormat := fs.String("log-format", envOr("log-format", "json"), "json or text")
	tick := fs.Duration("tick", envDuration("tick", 50*time.Millisecond), "event loop tick, the unit of election and heartbeat timing")
	idle := fs.Duration("idle-timeout", envDuration("idle-timeout", 0), "close client connections idle this long (0 disables)")
	maxPending := fs.Int64("max-pending-bytes", atoi64Or(envOr("max-pending-bytes", ""), 0), "limit on unresolved produce bytes (0 selects the default)")
	rate := fs.Float64("produce-bytes-per-sec", atofOr(envOr("produce-bytes-per-sec", ""), 0), "per client id produce rate limit (0 disables)")
	scrub := fs.Duration("scrub-interval", envDuration("scrub-interval", 0), "interval between integrity scans of partition logs (0 selects the default of 10 minutes, a negative value disables)")
	stopWait := fs.Duration("shutdown-timeout", envDuration("shutdown-timeout", 15*time.Second), "time allowed for a graceful stop")
	version := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if *version {
		fmt.Fprintln(stdout, "streamforged", Version)
		return 0
	}
	fail := func(format string, a ...any) int {
		fmt.Fprintf(stderr, "streamforged: "+format+"\n", a...)
		return 2
	}

	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(*logLevel)); err != nil {
		return fail("invalid -log-level %q", *logLevel)
	}
	ho := &slog.HandlerOptions{Level: lvl}
	var h slog.Handler
	switch *logFormat {
	case "json":
		h = slog.NewJSONHandler(stderr, ho)
	case "text":
		h = slog.NewTextHandler(stderr, ho)
	default:
		return fail("invalid -log-format %q", *logFormat)
	}
	log := slog.New(h)

	if *id <= 0 {
		return fail("-id is required and must be positive")
	}
	if *data == "" {
		return fail("-data is required")
	}
	pm, err := ParsePeers(*peers)
	if err != nil {
		return fail("%v", err)
	}
	if len(pm) == 0 {
		// A single broker needs no peer list.
		pm[int32(*id)] = ""
	} else if _, ok := pm[int32(*id)]; !ok {
		return fail("-peers must include this broker (id %d)", *id)
	}
	if pm[int32(*id)] == "" {
		delete(pm, int32(*id))
	}
	if *authFile == "" && !*anon {
		return fail("refusing to start without authentication: give -auth-file, or -insecure-anonymous for a single local broker")
	}
	if *authFile != "" && *anon {
		return fail("-auth-file and -insecure-anonymous are mutually exclusive")
	}
	var auth *wire.Auth
	if *authFile != "" {
		auth, err = wire.LoadAuth(*authFile)
		if err != nil {
			return fail("%v", err)
		}
	}
	if *anon {
		log.Warn("running WITHOUT authentication: every client has full access")
	}
	var srvTLS, peerTLS *tls.Config
	if *tlsCert != "" || *tlsKey != "" {
		srvTLS, err = tlsutil.Server(*tlsCert, *tlsKey, *tlsClientCA)
		if err != nil {
			return fail("%v", err)
		}
		peerTLS, err = tlsutil.Client(*tlsCA, *tlsName, *tlsCert, *tlsKey)
		if err != nil {
			return fail("%v", err)
		}
	} else if *tlsClientCA != "" || *tlsCA != "" {
		return fail("-tls-ca and -tls-client-ca need -tls-cert and -tls-key")
	}

	cfg := node.Config{
		ID: int32(*id), Listen: *listen, Advertise: *advertise, Peers: pm, DataDir: *data, HTTPAddr: *httpAddr,
		Auth: auth, AllowAnonymous: *anon, TLS: srvTLS, PeerTLS: peerTLS, Logger: log,
		TickInterval: *tick, IdleTimeout: *idle,
	}
	cfg.Broker.MaxPendingBytes = *maxPending
	cfg.Broker.ProduceBytesPerSec = *rate
	cfg.Broker.ScrubMs = scrub.Milliseconds()
	if *advertise == "" {
		if a, ok := pm[int32(*id)]; ok {
			cfg.Advertise = a
		}
	}
	n, err := node.Start(cfg)
	if err != nil {
		log.Error("start failed", "err", err.Error())
		return 1
	}
	log.Info("streamforged running", "version", Version, "id", *id, "addr", n.Addr(), "http", n.HTTPAddr())
	if started != nil {
		started <- n
	}
	s := <-sig
	log.Info("signal received, stopping", "signal", fmt.Sprint(s))
	ctx, cancel := context.WithTimeout(context.Background(), *stopWait)
	defer cancel()
	n.Stop(ctx)
	return 0
}

func envDuration(name string, def time.Duration) time.Duration {
	if v := envOr(name, ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

func atoiOr(s string, def int) int {
	if v, err := strconv.Atoi(s); err == nil {
		return v
	}
	return def
}

func atoi64Or(s string, def int64) int64 {
	if v, err := strconv.ParseInt(s, 10, 64); err == nil {
		return v
	}
	return def
}

func atofOr(s string, def float64) float64 {
	if v, err := strconv.ParseFloat(s, 64); err == nil {
		return v
	}
	return def
}

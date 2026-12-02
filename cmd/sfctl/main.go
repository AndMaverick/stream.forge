// Command sfctl is the stream.forge administration and diagnostics tool.
//
//	sfctl [global flags] <command> [flags]
//
// Run sfctl -h for the commands. Credentials come from -user and -secret-file,
// or from SF_USER and SF_SECRET (a secret on the command line is visible to
// other users of the machine, so there is deliberately no -secret flag).
package main

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"text/tabwriter"
	"time"

	"streamforge/client"
	"streamforge/internal/tlsutil"
)

// Version is set at build time with -ldflags "-X main.Version=...".
var Version = "dev"

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr)
	cancel()
	os.Exit(code)
}

const usage = `usage: sfctl [global flags] <command> [flags]

global flags:
  -brokers addr,addr   bootstrap brokers (env SF_BROKERS, default 127.0.0.1:9092)
  -user name           user (env SF_USER)
  -secret-file path    file holding the user's secret (env SF_SECRET holds the secret itself)
  -tls-ca path         CA file to trust; enables TLS (env SF_TLS_CA)
  -tls-server-name n   server name to verify (env SF_TLS_SERVER_NAME)
  -tls-cert, -tls-key  client certificate and key for mutual TLS
  -timeout d           per command request timeout (default 15s)

commands:
  version
  ping [addr]                          check that a broker answers
  status [addr]                        local state of one broker (admin)
  metadata [topic...]                  brokers, topics, leaders, replicas
  topics create NAME [-partitions N] [-rf N] [-retention-ms N] [-retention-bytes N] [-compact]
  topics list
  topics describe NAME
  offsets -topic T [-partition P] [-at earliest|latest|<unix ms>]
  produce -topic T [-key K] [-partition P] [-acks all|leader|none] [-idempotent] [-sep S] [-base64]
                                       one record per input line from stdin; with -sep each line is key<sep>value
  consume -topic T [-partition P] [-group G] [-from earliest|latest|<offset>] [-n N] [-wait d] [-format text|json] [-commit]
                                       without -group: read all partitions of the topic, or just -partition
  lag -group G -topic T                committed offset, end offset and lag per partition
  reassign -topic T -partition P -to 1,2,3`

func run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	g := flag.NewFlagSet("sfctl", flag.ContinueOnError)
	g.SetOutput(stderr)
	g.Usage = func() { fmt.Fprintln(stderr, usage) }
	brokers := g.String("brokers", envOr("SF_BROKERS", "127.0.0.1:9092"), "")
	user := g.String("user", envOr("SF_USER", ""), "")
	secretFile := g.String("secret-file", "", "")
	tlsCA := g.String("tls-ca", envOr("SF_TLS_CA", ""), "")
	tlsName := g.String("tls-server-name", envOr("SF_TLS_SERVER_NAME", ""), "")
	tlsCert := g.String("tls-cert", envOr("SF_TLS_CERT", ""), "")
	tlsKey := g.String("tls-key", envOr("SF_TLS_KEY", ""), "")
	timeout := g.Duration("timeout", 15*time.Second, "")
	if err := g.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	rest := g.Args()
	if len(rest) == 0 {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	if rest[0] == "version" {
		fmt.Fprintln(stdout, "sfctl", Version)
		return 0
	}
	secret := os.Getenv("SF_SECRET")
	if *secretFile != "" {
		b, err := os.ReadFile(*secretFile)
		if err != nil {
			fmt.Fprintf(stderr, "sfctl: %v\n", err)
			return 2
		}
		secret = strings.TrimSpace(string(b))
	}
	cfg := client.Config{Brokers: splitList(*brokers), User: *user, Secret: secret, RequestTimeout: *timeout, ClientID: "sfctl"}
	if *tlsCA != "" || *tlsCert != "" {
		tc, err := tlsutil.Client(*tlsCA, *tlsName, *tlsCert, *tlsKey)
		if err != nil {
			fmt.Fprintf(stderr, "sfctl: %v\n", err)
			return 2
		}
		cfg.TLS = tc
	}
	cl, err := client.New(cfg)
	if err != nil {
		fmt.Fprintf(stderr, "sfctl: %v\n", err)
		return 1
	}
	defer cl.Close()
	cmd := &commander{ctx: ctx, c: cl, in: stdin, out: stdout, err: stderr, timeout: *timeout, brokers: cfg.Brokers}
	if err := cmd.dispatch(rest[0], rest[1:]); err != nil {
		var ue usageError
		if errors.As(err, &ue) {
			fmt.Fprintf(stderr, "sfctl: %s\n", ue)
			return 2
		}
		fmt.Fprintf(stderr, "sfctl: %v\n", err)
		return 1
	}
	return 0
}

type usageError string

func (u usageError) Error() string { return string(u) }

func envOr(name, def string) string {
	if v, ok := os.LookupEnv(name); ok {
		return v
	}
	return def
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

type commander struct {
	ctx     context.Context
	c       *client.Client
	in      io.Reader
	out     io.Writer
	err     io.Writer
	timeout time.Duration
	brokers []string
}

func (m *commander) req() (context.Context, context.CancelFunc) {
	return context.WithTimeout(m.ctx, m.timeout)
}

func (m *commander) flags(name string) *flag.FlagSet {
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	f.SetOutput(m.err)
	return f
}

func (m *commander) dispatch(cmd string, args []string) error {
	switch cmd {
	case "ping":
		return m.ping(args)
	case "status":
		return m.status(args)
	case "metadata":
		return m.metadata(args)
	case "topics":
		return m.topics(args)
	case "offsets":
		return m.offsets(args)
	case "produce":
		return m.produce(args)
	case "consume":
		return m.consume(args)
	case "lag":
		return m.lag(args)
	case "reassign":
		return m.reassign(args)
	}
	return usageError(fmt.Sprintf("unknown command %q (run sfctl -h)", cmd))
}

func (m *commander) addr(args []string) string {
	if len(args) > 0 {
		return args[0]
	}
	return m.brokers[0]
}

func (m *commander) ping(args []string) error {
	ctx, cancel := m.req()
	defer cancel()
	a := m.addr(args)
	t := time.Now()
	if err := m.c.Ping(ctx, a); err != nil {
		return err
	}
	fmt.Fprintf(m.out, "%s ok %s\n", a, time.Since(t).Round(time.Microsecond))
	return nil
}

func (m *commander) status(args []string) error {
	ctx, cancel := m.req()
	defer cancel()
	s, err := m.c.Status(ctx, m.addr(args))
	if err != nil {
		return err
	}
	fmt.Fprintf(m.out, "broker %d  controller %d  metadata ready %v  term %d  applied %d\n", s.ID, s.Controller, s.MetaReady, s.MetaTerm, s.MetaApplied)
	fmt.Fprintf(m.out, "topics %d  groups %d  pending bytes %d (peak %d)\n", s.Topics, s.Groups, s.PendingBytes, s.PeakPending)
	tw := tabwriter.NewWriter(m.out, 2, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "PARTITION\tROLE\tTERM\tLEAD\tCOMMIT\tAPPLIED\tSTART\tEND\tBYTES\tSEGS\tFLAGS")
	for _, p := range s.Partitions {
		flags := ""
		if p.Degraded {
			flags += "degraded "
		}
		if p.Offline {
			flags += "offline"
		}
		fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%s\n", p.TP, p.Role, p.Term, p.Lead, p.Commit, p.Applied, p.LogStart, p.LogEnd, p.LogBytes, p.Segments, strings.TrimSpace(flags))
	}
	tw.Flush()
	if len(s.Counters) > 0 {
		names := make([]string, 0, len(s.Counters))
		for k := range s.Counters {
			names = append(names, k)
		}
		sort.Strings(names)
		fmt.Fprintln(m.out, "counters:")
		for _, k := range names {
			fmt.Fprintf(m.out, "  %s %d\n", k, s.Counters[k])
		}
	}
	return nil
}

func (m *commander) metadata(args []string) error {
	ctx, cancel := m.req()
	defer cancel()
	md, err := m.c.Metadata(ctx, args...)
	if err != nil {
		return err
	}
	fmt.Fprintf(m.out, "controller %d\n", md.Controller)
	for _, b := range md.Brokers {
		fmt.Fprintf(m.out, "broker %d  %s  alive=%v\n", b.ID, b.Addr, b.Alive)
	}
	for _, t := range md.Topics {
		if t.Err != 0 {
			fmt.Fprintf(m.out, "topic %s  error %s\n", t.Name, t.Err)
			continue
		}
		fmt.Fprintf(m.out, "topic %s  partitions %d  rf %d\n", t.Name, t.Config.Partitions, t.Config.ReplicationFactor)
		for _, p := range t.Partitions {
			mv := ""
			if len(p.Target) > 0 {
				mv = fmt.Sprintf("  moving to %v", p.Target)
			}
			fmt.Fprintf(m.out, "  %d  leader %d  term %d  replicas %v%s\n", p.ID, p.Leader, p.Term, p.Replicas, mv)
		}
	}
	return nil
}

func (m *commander) topics(args []string) error {
	if len(args) == 0 {
		return usageError("topics: expected create, list or describe")
	}
	switch args[0] {
	case "create":
		f := m.flags("topics create")
		parts := f.Int("partitions", 1, "partitions")
		rf := f.Int("rf", 1, "replication factor")
		retMs := f.Int64("retention-ms", 0, "retention by age in ms (0: broker default)")
		retB := f.Int64("retention-bytes", 0, "retention by size per partition (0: unlimited)")
		compact := f.Bool("compact", false, "log compaction by key")
		// The name comes first, flags after it.
		if len(args) < 2 || strings.HasPrefix(args[1], "-") {
			return usageError("topics create: expected NAME before flags")
		}
		name := args[1]
		if err := f.Parse(args[2:]); err != nil {
			return usageError("topics create: bad flags")
		}
		ctx, cancel := m.req()
		defer cancel()
		err := m.c.CreateTopic(ctx, name, client.TopicConfig{Partitions: int32(*parts), ReplicationFactor: int32(*rf), RetentionMs: *retMs, RetentionBytes: *retB, Compact: *compact})
		if err != nil {
			return err
		}
		fmt.Fprintf(m.out, "created topic %s (%d partitions, replication factor %d)\n", name, *parts, *rf)
		return nil
	case "list":
		ctx, cancel := m.req()
		defer cancel()
		md, err := m.c.Metadata(ctx)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(m.out, 2, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "TOPIC\tPARTITIONS\tRF\tCOMPACT")
		for _, t := range md.Topics {
			fmt.Fprintf(tw, "%s\t%d\t%d\t%v\n", t.Name, t.Config.Partitions, t.Config.ReplicationFactor, t.Config.Compact)
		}
		return tw.Flush()
	case "describe":
		if len(args) != 2 {
			return usageError("topics describe: expected NAME")
		}
		return m.metadata(args[1:])
	}
	return usageError("topics: unknown subcommand " + args[0])
}

func parseAt(s string) (int64, error) {
	switch s {
	case "earliest", "":
		return client.Earliest, nil
	case "latest":
		return client.Latest, nil
	}
	return strconv.ParseInt(s, 10, 64)
}

func (m *commander) partitions(topic string, only int) ([]int32, error) {
	ctx, cancel := m.req()
	defer cancel()
	n, err := m.c.PartitionCount(ctx, topic)
	if err != nil {
		return nil, err
	}
	if only >= 0 {
		if only >= n {
			return nil, fmt.Errorf("topic %s has %d partitions", topic, n)
		}
		return []int32{int32(only)}, nil
	}
	out := make([]int32, n)
	for i := range out {
		out[i] = int32(i)
	}
	return out, nil
}

func (m *commander) offsets(args []string) error {
	f := m.flags("offsets")
	topic := f.String("topic", "", "topic")
	part := f.Int("partition", -1, "partition (default all)")
	at := f.String("at", "", "earliest, latest or a unix millisecond timestamp; default prints earliest and latest")
	if err := f.Parse(args); err != nil || *topic == "" {
		return usageError("offsets: -topic is required")
	}
	ps, err := m.partitions(*topic, *part)
	if err != nil {
		return err
	}
	for _, p := range ps {
		ctx, cancel := m.req()
		if *at != "" {
			spec, err := parseAt(*at)
			if err != nil {
				cancel()
				return usageError("offsets: bad -at")
			}
			o, err := m.c.ListOffset(ctx, *topic, p, spec)
			cancel()
			if err != nil {
				return err
			}
			fmt.Fprintf(m.out, "%s-%d %d\n", *topic, p, o)
			continue
		}
		lo, err := m.c.ListOffset(ctx, *topic, p, client.Earliest)
		if err != nil {
			cancel()
			return err
		}
		hi, err := m.c.ListOffset(ctx, *topic, p, client.Latest)
		cancel()
		if err != nil {
			return err
		}
		fmt.Fprintf(m.out, "%s-%d earliest %d latest %d\n", *topic, p, lo, hi)
	}
	return nil
}

func (m *commander) produce(args []string) error {
	f := m.flags("produce")
	topic := f.String("topic", "", "topic")
	key := f.String("key", "", "key for every record")
	part := f.Int("partition", -1, "send to this partition instead of hashing the key")
	acks := f.String("acks", "all", "all, leader or none")
	idem := f.Bool("idempotent", false, "idempotent producer")
	sep := f.String("sep", "", "split each line into key and value at the first occurrence of this separator")
	b64 := f.Bool("base64", false, "each input line is base64 encoded binary")
	if err := f.Parse(args); err != nil || *topic == "" {
		return usageError("produce: -topic is required")
	}
	pc := client.ProducerConfig{Idempotent: *idem, Block: true, ClientID: "sfctl"}
	switch *acks {
	case "all":
		pc.SetAcks(client.AcksAll)
	case "leader":
		pc.SetAcks(client.AcksLeader)
	case "none":
		pc.SetAcks(client.AcksNone)
	default:
		return usageError("produce: -acks must be all, leader or none")
	}
	p := m.c.NewProducer(pc)
	var sent, failed int64
	var firstErr error
	var last client.Result
	var mu sync.Mutex
	sc := bufio.NewScanner(m.in)
	sc.Buffer(make([]byte, 64<<10), 8<<20)
	for sc.Scan() {
		line := sc.Bytes()
		msg := client.Message{Topic: *topic}
		var k, v []byte
		if *key != "" {
			k = []byte(*key)
		}
		val := append([]byte(nil), line...)
		if *sep != "" {
			if i := strings.Index(string(val), *sep); i >= 0 {
				k, val = val[:i], val[i+len(*sep):]
			}
		}
		if *b64 {
			d, err := base64.StdEncoding.DecodeString(string(val))
			if err != nil {
				return fmt.Errorf("input line %d: %w", sent+failed+1, err)
			}
			val = d
		}
		v = val
		msg.Key, msg.Value = k, v
		if *part >= 0 {
			msg.Manual, msg.Partition = true, int32(*part)
		}
		err := p.Send(m.ctx, msg, func(r client.Result, err error) {
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failed++
				if firstErr == nil {
					firstErr = err
				}
			} else {
				sent++
				last = r
			}
		})
		if err != nil {
			return err
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	fctx, cancel := context.WithTimeout(m.ctx, m.timeout+30*time.Second)
	defer cancel()
	if err := p.Flush(fctx); err != nil {
		return err
	}
	if err := p.Close(fctx); err != nil {
		return err
	}
	mu.Lock()
	defer mu.Unlock()
	fmt.Fprintf(m.out, "produced %d records to %s", sent, *topic)
	if sent > 0 && last.Offset >= 0 {
		fmt.Fprintf(m.out, " (last offset %d on partition %d)", last.Offset, last.Partition)
	}
	fmt.Fprintln(m.out)
	if failed > 0 {
		return fmt.Errorf("%d records failed, first error: %w", failed, firstErr)
	}
	return nil
}

func (m *commander) consume(args []string) error {
	f := m.flags("consume")
	topic := f.String("topic", "", "topic")
	part := f.Int("partition", -1, "read only this partition")
	group := f.String("group", "", "consumer group: join it and use its committed offsets")
	from := f.String("from", "earliest", "earliest, latest or an offset (without a group, or when the group has no committed offset)")
	n := f.Int("n", 0, "stop after this many records (0: until interrupted or -wait expires)")
	wait := f.Duration("wait", 0, "stop after this long without a new record (0: wait forever)")
	format := f.String("format", "text", "text or json")
	commit := f.Bool("commit", false, "commit the group offsets before exiting (needs -group)")
	if err := f.Parse(args); err != nil || *topic == "" {
		return usageError("consume: -topic is required")
	}
	if *commit && *group == "" {
		return usageError("consume: -commit needs -group")
	}
	if *format != "text" && *format != "json" {
		return usageError("consume: -format must be text or json")
	}
	cc := client.ConsumerConfig{Group: *group, ClientID: "sfctl"}
	var startOff int64 = -1
	switch *from {
	case "earliest":
		cc.StartFrom = client.Earliest
	case "latest":
		cc.StartFrom = client.Latest
	default:
		o, err := strconv.ParseInt(*from, 10, 64)
		if err != nil || o < 0 {
			return usageError("consume: bad -from")
		}
		startOff = o
	}
	ctx, cancel := m.req()
	defer cancel()
	var k *client.Consumer
	var err error
	if *group != "" && *part < 0 {
		cc.Topics = []string{*topic}
		k, err = m.c.NewConsumer(ctx, cc)
		if err != nil {
			return err
		}
	} else {
		k, err = m.c.NewConsumer(ctx, cc)
		if err != nil {
			return err
		}
		ps, err := m.partitions(*topic, *part)
		if err != nil {
			return err
		}
		tps := make([]client.TP, len(ps))
		for i, p := range ps {
			tps[i] = client.TP{Topic: *topic, Partition: p}
		}
		if err := k.Assign(ctx, tps...); err != nil {
			return err
		}
	}
	defer func() {
		cctx, c := context.WithTimeout(context.Background(), 5*time.Second)
		k.Close(cctx)
		c()
	}()
	if startOff >= 0 {
		for _, tp := range k.Assignment() {
			if err := k.Seek(tp, startOff); err != nil {
				return err
			}
		}
	}
	enc := json.NewEncoder(m.out)
	count := 0
	printed := map[client.TP]int64{} // next offset after the last record written, per partition
	for *n == 0 || count < *n {
		pctx := m.ctx
		var pcancel context.CancelFunc = func() {}
		if *wait > 0 {
			pctx, pcancel = context.WithTimeout(m.ctx, *wait)
		}
		recs, err := k.Poll(pctx)
		pcancel()
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				break
			}
			return err
		}
		for _, r := range recs {
			if *n > 0 && count >= *n {
				break
			}
			count++
			printed[client.TP{Topic: r.Topic, Partition: r.Partition}] = r.Offset + 1
			if *format == "json" {
				enc.Encode(map[string]any{"topic": r.Topic, "partition": r.Partition, "offset": r.Offset, "timestamp": r.Timestamp,
					"key": string(r.Key), "value": string(r.Value), "tombstone": r.Value == nil})
			} else if r.Key != nil {
				fmt.Fprintf(m.out, "%s\t%s\n", r.Key, r.Value)
			} else {
				fmt.Fprintf(m.out, "%s\n", r.Value)
			}
		}
	}
	if *commit {
		cctx, c := context.WithTimeout(context.Background(), m.timeout)
		defer c()
		// Commit what was written, not the consumer's position: a poll can
		// return more records than -n lets through, and those were never shown.
		if len(printed) > 0 {
			if err := k.CommitOffsets(cctx, printed); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *commander) lag(args []string) error {
	f := m.flags("lag")
	group := f.String("group", "", "group")
	topic := f.String("topic", "", "topic")
	if err := f.Parse(args); err != nil || *group == "" || *topic == "" {
		return usageError("lag: -group and -topic are required")
	}
	ps, err := m.partitions(*topic, -1)
	if err != nil {
		return err
	}
	tps := make([]client.TP, len(ps))
	for i, p := range ps {
		tps[i] = client.TP{Topic: *topic, Partition: p}
	}
	ctx, cancel := m.req()
	defer cancel()
	k, err := m.c.NewConsumer(ctx, client.ConsumerConfig{Group: *group, ClientID: "sfctl"})
	if err != nil {
		return err
	}
	defer k.Close(ctx)
	com, err := k.Committed(ctx, tps...)
	if err != nil {
		return err
	}
	tw := tabwriter.NewWriter(m.out, 2, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "PARTITION\tCOMMITTED\tEND\tLAG")
	var total int64
	for _, tp := range tps {
		end, err := m.c.ListOffset(ctx, tp.Topic, tp.Partition, client.Latest)
		if err != nil {
			return err
		}
		c := com[tp]
		lag := end
		cs := "-"
		if c >= 0 {
			lag, cs = end-c, strconv.FormatInt(c, 10)
		}
		total += lag
		fmt.Fprintf(tw, "%d\t%s\t%d\t%d\n", tp.Partition, cs, end, lag)
	}
	fmt.Fprintf(tw, "total\t\t\t%d\n", total)
	return tw.Flush()
}

func (m *commander) reassign(args []string) error {
	f := m.flags("reassign")
	topic := f.String("topic", "", "topic")
	part := f.Int("partition", -1, "partition")
	to := f.String("to", "", "target replica set, for example 1,2,3")
	if err := f.Parse(args); err != nil || *topic == "" || *part < 0 || *to == "" {
		return usageError("reassign: -topic, -partition and -to are required")
	}
	var target []int32
	for _, s := range splitList(*to) {
		v, err := strconv.ParseInt(s, 10, 32)
		if err != nil || v <= 0 {
			return usageError("reassign: bad broker id " + s)
		}
		target = append(target, int32(v))
	}
	ctx, cancel := m.req()
	defer cancel()
	if err := m.c.Reassign(ctx, *topic, int32(*part), target); err != nil {
		return err
	}
	fmt.Fprintf(m.out, "reassignment of %s-%d to %v accepted; poll 'sfctl metadata %s' until it shows no 'moving to'\n", *topic, *part, target, *topic)
	return nil
}

package client

import (
	"context"
	"net"
	"testing"
	"time"

	"streamforge/internal/cluster"
	"streamforge/internal/node"
)

// The broker answers out_of_order_sequence when it no longer agrees with the
// producer about the next sequence. The producer must report the failure of that
// batch (its fate is unknown) and continue with a new producer id.
func TestIdempotentProducerRecoversFromOutOfOrderSequence(t *testing.T) {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()
	n, err := node.Start(node.Config{ID: 1, Listen: addr, DataDir: t.TempDir(), AllowAnonymous: true, TickInterval: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Stop(context.Background())
	c, _ := New(Config{Brokers: []string{addr}})
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for {
		if err := c.CreateTopic(ctx, "o", TopicConfig{Partitions: 1, ReplicationFactor: 1}); err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	p := c.NewProducer(ProducerConfig{Idempotent: true})
	if _, err := p.SendSync(ctx, Message{Topic: "o", Manual: true, Value: []byte("one")}); err != nil {
		t.Fatal(err)
	}
	oldPID := p.pid
	p.mu.Lock()
	p.seqs[cluster.TP{Topic: "o", Partition: 0}] += 7 // the producer now disagrees with the broker
	p.mu.Unlock()
	_, err = p.SendSync(ctx, Message{Topic: "o", Manual: true, Value: []byte("gap")})
	var e *Error
	if err == nil || !asError(err, &e) || e.Code != cluster.ErrOutOfOrderSequence {
		t.Fatalf("expected out_of_order_sequence, got %v", err)
	}
	r, err := p.SendSync(ctx, Message{Topic: "o", Manual: true, Value: []byte("recovered")})
	if err != nil {
		t.Fatalf("producer did not recover: %v", err)
	}
	if p.pid == oldPID || p.pid == 0 {
		t.Fatalf("producer id %d not replaced (was %d)", p.pid, oldPID)
	}
	if r.Offset != 1 {
		t.Fatalf("recovered record at offset %d, want 1 (the failed batch was not stored)", r.Offset)
	}
}

func asError(err error, target **Error) bool {
	for err != nil {
		if e, ok := err.(*Error); ok {
			*target = e
			return true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

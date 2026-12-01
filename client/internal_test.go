package client

import (
	"bufio"
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"streamforge/internal/cluster"
	"streamforge/internal/node"
	"streamforge/internal/wire"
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

// fakeMetadataBroker answers every Metadata request with resp (the Controller and
// Brokers fields are filled in by the caller) after a real handshake.
func fakeMetadataBroker(t *testing.T, id int32, resp func() cluster.MetadataResp) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				br := bufio.NewReader(conn)
				if _, err := wire.ServerHandshake(conn, br, nil, id, 5*time.Second); err != nil {
					return
				}
				for {
					p, err := wire.ReadFrame(br, 1<<20)
					if err != nil {
						return
					}
					api, corr, _, err := wire.DecodeRequest(p)
					if err != nil || api != wire.APIMetadata {
						return
					}
					if err := wire.WriteFrame(conn, wire.EncodeResponse(corr, wire.EncodeMetadataResp(resp()))); err != nil {
						return
					}
				}
			}()
		}
	}()
	return l.Addr().String()
}

// Any broker may answer a metadata request, and a follower of the metadata group
// can be a moment behind a topic that the controller has just created. The client
// must ask the controller before it concludes that the topic does not exist.
func TestUnknownTopicIsConfirmedWithTheController(t *testing.T) {
	var controllerAsked, laggingAsked int32
	var addrs [3]string
	brokers := func() []cluster.BrokerInfo {
		return []cluster.BrokerInfo{{ID: 1, Addr: addrs[1], Alive: true}, {ID: 2, Addr: addrs[2], Alive: true}}
	}
	addrs[1] = fakeMetadataBroker(t, 1, func() cluster.MetadataResp { // lagging follower
		atomic.AddInt32(&laggingAsked, 1)
		return cluster.MetadataResp{Controller: 2, Brokers: brokers(),
			Topics: []cluster.TopicInfo{{Name: "fresh", Err: cluster.ErrUnknownTopic}}}
	})
	addrs[2] = fakeMetadataBroker(t, 2, func() cluster.MetadataResp { // controller
		atomic.AddInt32(&controllerAsked, 1)
		return cluster.MetadataResp{Controller: 2, Brokers: brokers(),
			Topics: []cluster.TopicInfo{{Name: "fresh", Partitions: []cluster.PartitionInfo{{ID: 0, Leader: 2, Replicas: []int32{1, 2}}}}}}
	})
	c, err := New(Config{Brokers: []string{addrs[1]}}) // the only seed is the lagging follower
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n, err := c.PartitionCount(ctx, "fresh")
	if err != nil || n != 1 {
		t.Fatalf("PartitionCount = %d, %v; want 1 from the controller", n, err)
	}
	if atomic.LoadInt32(&laggingAsked) == 0 || atomic.LoadInt32(&controllerAsked) == 0 {
		t.Fatalf("lagging asked %d, controller asked %d", laggingAsked, controllerAsked)
	}
	// A topic that the controller also does not know is still reported as unknown.
	addrs[2] = fakeMetadataBroker(t, 2, func() cluster.MetadataResp {
		return cluster.MetadataResp{Controller: 2, Brokers: brokers(),
			Topics: []cluster.TopicInfo{{Name: "ghost", Err: cluster.ErrUnknownTopic}}}
	})
	addrs[1] = fakeMetadataBroker(t, 1, func() cluster.MetadataResp {
		return cluster.MetadataResp{Controller: 2, Brokers: brokers(),
			Topics: []cluster.TopicInfo{{Name: "ghost", Err: cluster.ErrUnknownTopic}}}
	})
	c2, _ := New(Config{Brokers: []string{addrs[1]}})
	defer c2.Close()
	_, err = c2.PartitionCount(ctx, "ghost")
	var e *Error
	if err == nil || !asError(err, &e) || e.Code != cluster.ErrUnknownTopic {
		t.Fatalf("ghost topic: got %v, want unknown_topic", err)
	}
}

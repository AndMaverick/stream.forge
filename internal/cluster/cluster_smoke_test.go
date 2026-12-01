package cluster_test

import (
	"testing"

	"streamforge/internal/cluster"
	"streamforge/internal/record"
	"streamforge/internal/sim"
)

func smallCfg() cluster.Config {
	return cluster.Config{SnapshotEntries: 50, SnapshotBytes: 1 << 20}
}

func TestSmokeCreateProduceFetch(t *testing.T) {
	c := sim.NewCluster(1, 3, smallCfg())
	c.Run(3000)
	if c.Controller() == nil {
		t.Fatal("no controller elected")
	}
	if !c.CreateTopicSync("events", cluster.TopicConfig{Partitions: 2, ReplicationFactor: 3}, 10000) {
		t.Fatal("create topic failed")
	}
	if !c.WaitLeaders("events", 20000) {
		t.Fatal("no partition leaders")
	}
	lead := c.PartitionLeader("events", 0)
	batch, _ := record.Encode(record.NewBatch([]record.Record{{Key: []byte("k"), Value: []byte("v1")}, {Value: []byte("v2")}}, record.Flate))
	var pr cluster.ProduceResp
	got := false
	c.RPC(lead.ID, func(b *cluster.Broker, reply func(func())) {
		b.Produce(cluster.ProduceReq{Topic: "events", Partition: 0, Batch: batch, Acks: cluster.AcksAll}, func(r cluster.ProduceResp) {
			reply(func() { pr, got = r, true })
		})
	})
	c.Run(1000)
	if !got || pr.Err != cluster.ErrNone || pr.BaseOffset != 0 {
		t.Fatalf("produce: %+v got=%v", pr, got)
	}
	var fr cluster.FetchResp
	got = false
	c.RPC(lead.ID, func(b *cluster.Broker, reply func(func())) {
		b.Fetch(cluster.FetchReq{Topic: "events", Partition: 0, Offset: 0, MaxBytes: 1 << 20}, func(r cluster.FetchResp) {
			reply(func() { fr, got = r, true })
		})
	})
	c.Run(500)
	if !got || fr.Err != cluster.ErrNone || fr.HighWater != 2 {
		t.Fatalf("fetch: %+v", fr)
	}
	b, _, err := record.Decode(fr.Batches)
	if err != nil || len(b.Records) != 2 || string(b.Records[1].Value) != "v2" {
		t.Fatalf("decode: %v %+v", err, b)
	}
	// All three replicas converge to the same end offset.
	c.Run(2000)
	for _, id := range c.IDs {
		p := c.Nodes[id].B.Partition(cluster.TP{Topic: "events", Partition: 0})
		if p == nil || p.Log().EndOffset() != 2 {
			t.Fatalf("replica %d end=%v", id, p)
		}
	}
}

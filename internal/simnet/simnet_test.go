package simnet

import (
	"fmt"
	"testing"
)

func collect(n *Net, id NodeID, out *[]string) {
	n.Register(id, func(from NodeID, p []byte) { *out = append(*out, fmt.Sprintf("%d>%d:%s@%d", from, id, p, n.Now())) })
}

func TestDeliveryAndClock(t *testing.T) {
	n := New(1)
	n.MinDelay, n.MaxDelay = 5, 5
	var got []string
	collect(n, 2, &got)
	n.Send(1, 2, []byte("hi"))
	n.RunFor(4)
	if len(got) != 0 || n.Now() != 4 {
		t.Fatal("delivered early", got, n.Now())
	}
	n.RunFor(1)
	if len(got) != 1 || got[0] != "1>2:hi@5" {
		t.Fatal(got)
	}
	if n.Stats.Sent != 1 || n.Stats.Delivered != 1 {
		t.Fatalf("%+v", n.Stats)
	}
	if n.Pending() != 0 || n.Step() {
		t.Fatal("queue should be idle")
	}
}

func TestSamePayloadIsCopied(t *testing.T) {
	n := New(1)
	var got []string
	collect(n, 2, &got)
	buf := []byte("abc")
	n.Send(1, 2, buf)
	buf[0] = 'X'
	n.RunFor(100)
	if len(got) != 1 || got[0][4:7] != "abc" {
		t.Fatalf("payload aliased: %v", got)
	}
}

func TestPartitionsAndLinkCuts(t *testing.T) {
	n := New(2)
	var a, b, c []string
	collect(n, 1, &a)
	collect(n, 2, &b)
	collect(n, 3, &c)
	n.Partition([]NodeID{1, 2, 3}, []NodeID{1}, []NodeID{2, 3})
	if !n.Partitioned() {
		t.Fatal("not partitioned")
	}
	n.Send(1, 2, []byte("x"))
	n.Send(2, 1, []byte("x"))
	n.Send(2, 3, []byte("ok"))
	n.RunFor(50)
	if len(a)+len(b) != 0 || len(c) != 1 || n.Stats.Blocked != 2 {
		t.Fatal(a, b, c, n.Stats)
	}
	n.Heal()
	n.Block(1, 2, true)
	n.Send(1, 2, []byte("cut"))
	n.Send(2, 1, []byte("back"))
	n.RunFor(50)
	if len(b) != 0 || len(a) != 1 {
		t.Fatalf("one-way cut: %v %v", a, b)
	}
	n.Block(1, 2, false)
	if n.Partitioned() {
		t.Fatal("still partitioned")
	}
	// A partition that starts while a message is in flight drops it on arrival.
	n.MinDelay, n.MaxDelay = 20, 20
	n.Send(3, 1, []byte("inflight"))
	n.RunFor(5)
	n.Block(3, 1, true)
	before := n.Stats.Dropped
	n.RunFor(50)
	if n.Stats.Dropped != before+1 {
		t.Fatal("in-flight message survived a cut")
	}
}

func TestDownNodesDropArrivals(t *testing.T) {
	n := New(3)
	var got []string
	collect(n, 2, &got)
	n.SetDown(2, true)
	if !n.IsDown(2) {
		t.Fatal()
	}
	n.Send(1, 2, []byte("x"))
	n.RunFor(50)
	n.SetDown(2, false)
	n.Send(1, 2, []byte("y"))
	n.RunFor(50)
	if len(got) != 1 {
		t.Fatal(got)
	}
}

func TestLossDuplicationCorruptionAreSeeded(t *testing.T) {
	run := func(seed int64) (Stats, []string) {
		n := New(seed)
		n.DropRate, n.DupRate, n.Corrupter = 0.3, 0.3, 0.3
		var got []string
		collect(n, 2, &got)
		for i := 0; i < 200; i++ {
			n.Send(1, 2, []byte(fmt.Sprintf("message-%03d", i)))
		}
		n.RunFor(1000)
		return n.Stats, got
	}
	s1, g1 := run(7)
	s2, g2 := run(7)
	if s1 != s2 || fmt.Sprint(g1) != fmt.Sprint(g2) {
		t.Fatal("same seed must give the same run")
	}
	if s1.Dropped == 0 || s1.Duplicated == 0 {
		t.Fatalf("faults not injected: %+v", s1)
	}
	corrupted := 0
	for _, m := range g1 {
		if len(m) < 3 {
			continue
		}
		if i := indexOf(m, "message-"); i < 0 {
			corrupted++
		}
	}
	_ = corrupted
	s3, _ := run(8)
	if s3 == s1 {
		t.Fatal("different seeds should differ")
	}
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

func TestAfterOrdersEventsAndSortedIDs(t *testing.T) {
	n := New(1)
	var order []int
	n.After(10, func() { order = append(order, 2) })
	n.After(5, func() { order = append(order, 1) })
	n.After(10, func() { order = append(order, 3) })
	n.After(-4, func() { order = append(order, 0) })
	n.RunUntil(20)
	if fmt.Sprint(order) != "[0 1 2 3]" || n.Now() != 20 {
		t.Fatal(order, n.Now())
	}
	n.Register(9, nil)
	n.Register(3, nil)
	if fmt.Sprint(n.SortedIDs()) != "[3 9]" {
		t.Fatal(n.SortedIDs())
	}
	if n.Rand() == nil {
		t.Fatal()
	}
}

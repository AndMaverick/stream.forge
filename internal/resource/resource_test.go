package resource

import (
	"sync"
	"testing"
)

func TestAccountantLimitAndPeak(t *testing.T) {
	a := NewAccountant(100)
	if !a.Reserve(60) || a.Reserve(50) || !a.Reserve(40) {
		t.Fatal("reserve logic")
	}
	if a.Used() != 100 || a.Fraction() != 1 {
		t.Fatal(a.Used())
	}
	a.Release(70)
	a.Release(1000)
	if a.Used() != 0 || a.Peak() != 100 {
		t.Fatalf("%d %d", a.Used(), a.Peak())
	}
	if !NewAccountant(0).Reserve(1 << 40) {
		t.Fatal("unlimited")
	}
}

func TestAccountantConcurrent(t *testing.T) {
	a := NewAccountant(1000)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				if a.Reserve(10) {
					a.Release(10)
				}
			}
		}()
	}
	wg.Wait()
	if a.Used() != 0 || a.Peak() > 1000 {
		t.Fatalf("used=%d peak=%d", a.Used(), a.Peak())
	}
}

func TestBucketRefillAndBurst(t *testing.T) {
	b := NewBucket(10, 5) // 10/s, burst 5
	for i := 0; i < 5; i++ {
		if !b.Allow(0, 1) {
			t.Fatalf("burst token %d", i)
		}
	}
	if b.Allow(0, 1) {
		t.Fatal("bucket should be empty")
	}
	if w := b.WaitMs(0, 1); w < 90 || w > 110 {
		t.Fatalf("wait %d", w)
	}
	if !b.Allow(100, 1) || b.Allow(100, 1) {
		t.Fatal("100ms refills exactly one token")
	}
	if !b.Allow(100000, 5) || b.Allow(100000, 1) {
		t.Fatal("refill must cap at burst")
	}
	var nilB *Bucket
	if !nilB.Allow(0, 1e9) {
		t.Fatal("nil bucket allows")
	}
}

func TestQueueBounds(t *testing.T) {
	q := NewQueue[int](3, 100)
	for i := 0; i < 3; i++ {
		if q.Push(i, 10) != nil {
			t.Fatal("push")
		}
	}
	if q.Push(9, 10) != ErrFull || q.Rejected() != 1 {
		t.Fatal("count bound")
	}
	if v, _ := q.Pop(); v != 0 {
		t.Fatal("fifo")
	}
	if q.Push(4, 95) != ErrFull {
		t.Fatal("byte bound")
	}
	q2 := NewQueue[string](0, 10)
	if q2.Push("huge", 1000) != nil {
		t.Fatal("oversized item into empty queue must be accepted")
	}
	if q2.Push("x", 1) != ErrFull {
		t.Fatal("full")
	}
	for i := 0; i < 500; i++ {
		q.Push(i, 1)
		q.Pop()
	}
	if q.Len() > 3 {
		t.Fatal("len")
	}
}

func TestShedderPolicy(t *testing.T) {
	s := Shedder{}
	if !s.Admit(BestEffort, 0.5) || s.Admit(BestEffort, 0.85) || !s.Admit(Guaranteed, 0.85) || s.Admit(Guaranteed, 1.0) {
		t.Fatal("policy")
	}
}

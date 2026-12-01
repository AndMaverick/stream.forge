package cluster

import (
	"sort"
)

// Assignors compute a partition-to-member mapping. They are pure functions of
// their input so every metadata replica derives the same assignment.

// AssignInput is the data an assignor works from.
type AssignInput struct {
	// Members maps member id to its subscribed topics.
	Members map[string][]string
	// Partitions lists the partition count of every known topic.
	Partitions map[string]int32
	// Previous is the prior assignment, used by the sticky assignor.
	Previous map[string][]TP
}

func sortedMembers(in AssignInput) []string {
	ids := make([]string, 0, len(in.Members))
	for id := range in.Members {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func subscribed(topics []string, t string) bool {
	for _, x := range topics {
		if x == t {
			return true
		}
	}
	return false
}

func allTPs(in AssignInput) []TP {
	set := map[string]bool{}
	for _, ts := range in.Members {
		for _, t := range ts {
			set[t] = true
		}
	}
	var names []string
	for t := range set {
		if in.Partitions[t] > 0 {
			names = append(names, t)
		}
	}
	sort.Strings(names)
	var out []TP
	for _, t := range names {
		for p := int32(0); p < in.Partitions[t]; p++ {
			out = append(out, TP{t, p})
		}
	}
	return out
}

// AssignRange gives each member a contiguous range of every topic it subscribes to.
func AssignRange(in AssignInput) map[string][]TP {
	out := map[string][]TP{}
	ids := sortedMembers(in)
	for _, id := range ids {
		out[id] = nil
	}
	topics := map[string]bool{}
	for _, ts := range in.Members {
		for _, t := range ts {
			topics[t] = true
		}
	}
	var names []string
	for t := range topics {
		names = append(names, t)
	}
	sort.Strings(names)
	for _, t := range names {
		var subs []string
		for _, id := range ids {
			if subscribed(in.Members[id], t) {
				subs = append(subs, id)
			}
		}
		n := in.Partitions[t]
		if n == 0 || len(subs) == 0 {
			continue
		}
		per, extra := int(n)/len(subs), int(n)%len(subs)
		p := 0
		for i, id := range subs {
			cnt := per
			if i < extra {
				cnt++
			}
			for j := 0; j < cnt; j++ {
				out[id] = append(out[id], TP{t, int32(p)})
				p++
			}
		}
	}
	return out
}

// AssignRoundRobin deals partitions one at a time to eligible members.
func AssignRoundRobin(in AssignInput) map[string][]TP {
	out := map[string][]TP{}
	ids := sortedMembers(in)
	for _, id := range ids {
		out[id] = nil
	}
	i := 0
	for _, tp := range allTPs(in) {
		for k := 0; k < len(ids); k++ {
			id := ids[(i+k)%len(ids)]
			if subscribed(in.Members[id], tp.Topic) {
				out[id] = append(out[id], tp)
				i = (i + k + 1) % len(ids)
				break
			}
		}
	}
	return out
}

// AssignSticky keeps previous assignments where it can and balances the rest.
// A member keeps at most ceil(total/members) of its previous partitions, so the
// result is balanced to within one partition when every member subscribes to
// every topic, and movement is minimal.
func AssignSticky(in AssignInput) map[string][]TP {
	out := map[string][]TP{}
	ids := sortedMembers(in)
	for _, id := range ids {
		out[id] = nil
	}
	tps := allTPs(in)
	if len(ids) == 0 {
		return out
	}
	limit := (len(tps) + len(ids) - 1) / len(ids)
	taken := map[TP]bool{}
	valid := map[TP]bool{}
	for _, tp := range tps {
		valid[tp] = true
	}
	for _, id := range ids {
		for _, tp := range in.Previous[id] {
			if valid[tp] && !taken[tp] && subscribed(in.Members[id], tp.Topic) && len(out[id]) < limit {
				out[id] = append(out[id], tp)
				taken[tp] = true
			}
		}
	}
	for _, tp := range tps {
		if taken[tp] {
			continue
		}
		best := ""
		for _, id := range ids {
			if !subscribed(in.Members[id], tp.Topic) {
				continue
			}
			if best == "" || len(out[id]) < len(out[best]) {
				best = id
			}
		}
		if best != "" {
			out[best] = append(out[best], tp)
			taken[tp] = true
		}
	}
	for id := range out {
		sort.Slice(out[id], func(i, j int) bool {
			a, b := out[id][i], out[id][j]
			if a.Topic != b.Topic {
				return a.Topic < b.Topic
			}
			return a.Partition < b.Partition
		})
	}
	return out
}

// Assign dispatches by assignor name ("range", "roundrobin", "sticky").
func Assign(name string, in AssignInput) map[string][]TP {
	switch name {
	case "range":
		return AssignRange(in)
	case "roundrobin":
		return AssignRoundRobin(in)
	default:
		return AssignSticky(in)
	}
}

package sim_test

import (
	"fmt"
	"streamforge/internal/cluster"
	"os"
	"strconv"
	"testing"

	"streamforge/internal/sim"
)

func seeds(def int) int {
	if v, err := strconv.Atoi(os.Getenv("SF_SIM_SEEDS")); err == nil && v > 0 {
		return v
	}
	if testing.Short() {
		return 1 + def/4
	}
	return def
}

func runAndCheck(t *testing.T, s sim.Scenario) sim.Result {
	t.Helper()
	res := s.Run()
	if !res.World.Chk.OK() {
		t.Fatalf("seed %d: invariant violations:\n%s\nresult: %s", s.Seed, res.World.Chk.Report(), res)
	}
	if !res.Quiesced {
		t.Fatalf("seed %d: cluster did not quiesce after faults ended: %s", s.Seed, res)
	}
	return res
}

func TestScenarioNoFaults(t *testing.T) {
	res := runAndCheck(t, sim.Scenario{Seed: 1, Brokers: 3, Partition: 2, Plain: 1, Idem: 1, Records: 90,
		Readers: true, Group: true, FaultMs: 3000})
	if res.Acked != 2*2*90 {
		t.Fatalf("expected %d acked records, got %d", 2*2*90, res.Acked)
	}
	t.Log(res)
}

func faultScenario(seed int64, nc sim.NemesisConfig) sim.Scenario {
	return sim.Scenario{Seed: seed, Brokers: 3, Partition: 2, Plain: 1, Idem: 1, Records: 240,
		Readers: true, Group: true, FaultMs: 25000, Nemesis: nc}
}

func only(f func(*sim.NemesisConfig)) sim.NemesisConfig {
	c := sim.NemesisConfig{MinGap: 300, MaxGap: 2500, MaxDown: 1}
	f(&c)
	return c
}

func TestFaultClasses(t *testing.T) {
	classes := map[string]sim.NemesisConfig{
		"crash":      only(func(c *sim.NemesisConfig) { c.Crashes = true }),
		"partition":  only(func(c *sim.NemesisConfig) { c.Partitions = true }),
		"netchaos":   only(func(c *sim.NemesisConfig) { c.NetChaos = true }),
		"skew":       only(func(c *sim.NemesisConfig) { c.Skew = true }),
		"diskfull":   only(func(c *sim.NemesisConfig) { c.DiskFull = true }),
		"reassign":   only(func(c *sim.NemesisConfig) { c.Reassign = true }),
		"consumer":   only(func(c *sim.NemesisConfig) { c.ConsumerFaults = true }),
		"clientdrop": only(func(c *sim.NemesisConfig) { c.ClientDrop = true }),
	}
	for name, nc := range classes {
		nc := nc
		t.Run(name, func(t *testing.T) {
			n := seeds(8)
			for s := 1; s <= n; s++ {
				res := runAndCheck(t, faultScenario(int64(s), nc))
				if s == 1 {
					t.Log(res)
				}
			}
		})
	}
}

func TestAllFaultsCombined(t *testing.T) {
	n := seeds(20)
	for s := 1; s <= n; s++ {
		runAndCheck(t, faultScenario(int64(1000+s), sim.AllFaults(1)))
	}
}

func TestAllFaultsFiveBrokersMajorityLoss(t *testing.T) {
	n := seeds(12)
	for s := 1; s <= n; s++ {
		sc := faultScenario(int64(3000+s), sim.AllFaults(2))
		sc.Brokers, sc.Partition, sc.Plain, sc.Idem = 5, 3, 1, 1
		sc.Nemesis.MinGap, sc.Nemesis.MaxGap = 150, 1200
		runAndCheck(t, sc)
	}
}

func TestAllFaultsThreeBrokersMajorityLoss(t *testing.T) {
	n := seeds(12)
	for s := 1; s <= n; s++ {
		sc := faultScenario(int64(4000+s), sim.AllFaults(2))
		sc.Nemesis.MinGap, sc.Nemesis.MaxGap = 150, 1200
		runAndCheck(t, sc)
	}
}

func TestRepro(t *testing.T) {
	sc := faultScenario(3003, sim.AllFaults(2))
	sc.Brokers, sc.Partition, sc.Plain, sc.Idem = 5, 3, 1, 1
	sc.Nemesis.MinGap, sc.Nemesis.MaxGap = 150, 1200
	sc.Hook = func(w *sim.World) {
		last := map[int32]string{}
		w.Every(100, func() {
			for _, id := range w.C.IDs {
				nd := w.C.Nodes[id]
				cur := "down"
				if nd.Alive {
					cur = "absent"
					p := nd.B.Partition(cluster.TP{Topic: "ev", Partition: 2})
					if p != nil {
						st := p.Status()
						cur = fmt.Sprintf("role=%v term=%d members=%v/%v off=%v deg=%v commit=%d last=%d", st.Role, st.Term, st.Members.Voters, st.Members.Learners, st.Offline, st.Degraded, st.Commit, st.LastIndex)
					}
				}
				if cur != last[id] && w.C.Net.Now() < 20000 {
					t.Logf("t=%d b%d %s", w.C.Net.Now(), id, cur)
				}
				last[id] = cur
			}
		})
		w.Chk.OnFail = func(msg string) {
			if w.Chk.Counts["violations"] > 1 {
				return
			}
			t.Log("FIRST VIOLATION", w.C.Net.Now(), msg)
			for _, id := range w.C.IDs {
				nd := w.C.Nodes[id]
				if !nd.Alive {
					t.Log("broker", id, "down")
					continue
				}
				for _, rv := range nd.B.RaftGroups() {
					if rv.Group != "p/ev/2" {
						continue
					}
					n, st := rv.Node, rv.Storage
					tm := uint64(0)
					if x, err := st.Term(73); err == nil {
						tm = x
					}
					t.Logf("broker %d role=%v term=%d lead=%d commit=%d applied=%d first=%d last=%d snap=%d term@73=%d members=%+v", id, n.Role(), n.Term(), n.Lead(), n.Commit(), n.Applied(), st.FirstIndex(), st.LastIndex(), st.Snapshot().Index, tm, n.Members())
				}
			}
		}
	}
	res := sc.Run()
	t.Log(res)
}

package sim_test

import (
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

func TestCorruptionOnly(t *testing.T) {
	n := seeds(10)
	for s := 1; s <= n; s++ {
		nc := only(func(c *sim.NemesisConfig) { c.Corrupt = true; c.MinGap = 1500; c.MaxGap = 4000 })
		sc := faultScenario(int64(5000+s), nc)
		res := sc.Run()
		if s == 1 {
			t.Log(res)
		}
		if !res.World.Chk.OK() {
			t.Fatalf("seed %d: %s\n%s", s, res.World.Chk.Report(), res)
		}
	}
}

func TestAllFaultsWithCorruption(t *testing.T) {
	n := seeds(15)
	for s := 1; s <= n; s++ {
		sc := faultScenario(int64(6000+s), sim.AllFaults(1))
		sc.Brokers, sc.Partition = 5, 3
		sc.Nemesis.Corrupt = true
		runAndCheck(t, sc)
	}
}

// A run is a pure function of its seed: the digest folds in every client
// acknowledgement, read, join and fault action with its virtual timestamp.
func TestDeterminismSameSeedSameTrace(t *testing.T) {
	run := func(seed int64) sim.Result {
		sc := faultScenario(seed, sim.AllFaults(1))
		sc.Nemesis.Corrupt = true
		return runAndCheck(t, sc)
	}
	a, b := run(9001), run(9001)
	if a.Digest != b.Digest || a.World.Events != b.World.Events || a.NetStats != b.NetStats {
		t.Fatalf("same seed diverged: %x vs %x, events %d vs %d, net %+v vs %+v", a.Digest, b.Digest, a.World.Events, b.World.Events, a.NetStats, b.NetStats)
	}
	if c := run(9002); c.Digest == a.Digest {
		t.Fatal("different seeds produced identical traces")
	}
	if a.World.Events < 200 {
		t.Fatalf("trace too thin to mean anything: %d events", a.World.Events)
	}
}

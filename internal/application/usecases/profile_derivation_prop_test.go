package usecases

import (
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/network-fulfillment/internal/application/contract"
)

const propWeekMinutes = daysPerWeek * minutesPerDay

func propLocalTime(t *rapid.T, label string) string {
	h := rapid.IntRange(0, 23).Draw(t, label+"H")
	m := rapid.IntRange(0, 59).Draw(t, label+"M")
	return time.Date(2026, 1, 1, h, m, 0, 0, time.UTC).Format("15:04")
}

func propDays(t *rapid.T, label string) []time.Weekday {
	ds := rapid.SliceOfNDistinct(rapid.IntRange(0, 6), 1, 7, func(d int) int { return d }).Draw(t, label)
	slices.Sort(ds)
	out := make([]time.Weekday, len(ds))
	for i, d := range ds {
		out[i] = time.Weekday(d)
	}
	return out
}

// propCatalog gives every path id ONE cycle time, as in the fleet: a path's cycle time is a fact of the path,
// so two slots naming the same path agree on it.
func propCatalog(t *rapid.T) []contract.EligiblePath {
	ids := []string{"p1", "p2", "p3", "p4"}
	out := make([]contract.EligiblePath, len(ids))
	for i, id := range ids {
		out[i] = contract.EligiblePath{
			PathId:         id,
			CycleTimeP95:   time.Duration(rapid.IntRange(-5, 600).Draw(t, "cycleMin")) * time.Minute,
			CycleTimeKnown: rapid.Bool().Draw(t, "known"),
		}
	}
	return out
}

func propPaths(t *rapid.T, catalog []contract.EligiblePath) []contract.EligiblePath {
	return rapid.SliceOfN(rapid.SampledFrom(catalog), 0, 4).Draw(t, "paths")
}

func propSchedule(t *rapid.T) []contract.ScheduleSlot {
	base := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	catalog := propCatalog(t)
	return rapid.SliceOfN(rapid.Custom(func(t *rapid.T) contract.ScheduleSlot {
		s := contract.ScheduleSlot{
			LocalTime: rapid.SampledFrom([]string{"08:00", "12:30", "18:00", "23:59"}).Draw(t, "localTime"),
			Days:      propDays(t, "days"),
			Paths:     propPaths(t, catalog),
		}
		if rapid.Bool().Draw(t, "hasNext") {
			s.NextAt = base.Add(time.Duration(rapid.IntRange(1, 10000).Draw(t, "nextMin")) * time.Minute)
		}
		return s
	}), 0, 6).Draw(t, "slots")
}

// propBruteGap restates longestGap from the definition, with no sorting trick: every cutoff occurrence of the
// week is a minute of the week; the gap after one is the distance to the nearest later occurrence, wrapping
// into the next week; the answer is the biggest such gap (a whole week for a single occurrence).
func propBruteGap(slots []slot) time.Duration {
	seen := map[int]bool{}
	for _, s := range slots {
		for _, d := range s.days {
			h := int(s.localTime[0]-'0')*10 + int(s.localTime[1]-'0')
			m := int(s.localTime[3]-'0')*10 + int(s.localTime[4]-'0')
			seen[int(d)*minutesPerDay+h*60+m] = true
		}
	}
	if len(seen) < 2 {
		return time.Duration(propWeekMinutes) * time.Minute
	}
	longest := 0
	for at := range seen {
		for step := 1; step <= propWeekMinutes; step++ {
			if seen[(at+step)%propWeekMinutes] {
				longest = max(longest, step)
				break
			}
		}
	}
	return time.Duration(longest) * time.Minute
}

// TestLongestGapMatchesTheDefinitionProp: the longest gap equals a brute-force scan of the week, lies between
// a week divided by the number of occurrences (pigeonhole) and a whole week, and does not change when every
// cutoff moves one weekday later (the week is a circle).
func TestLongestGapMatchesTheDefinitionProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		slots := mergeSlots(propSchedule(t))
		got := longestGap(slots)
		if want := propBruteGap(slots); got != want {
			t.Fatalf("longestGap = %v, brute force says %v (slots %+v)", got, want, slots)
		}
		occurrences := map[int]bool{}
		rotated := make([]slot, len(slots))
		for i, s := range slots {
			rotated[i] = slot{localTime: s.localTime}
			for _, d := range s.days {
				occurrences[int(d)*minutesPerDay+localMinute(s.localTime)] = true
				rotated[i].days = append(rotated[i].days, (d+1)%7)
			}
		}
		if n := len(occurrences); n >= 1 {
			if bound := time.Duration(propWeekMinutes/n) * time.Minute; got < bound {
				t.Fatalf("longestGap %v below the pigeonhole bound %v for %d occurrences", got, bound, n)
			}
		}
		if got > time.Duration(propWeekMinutes)*time.Minute {
			t.Fatalf("longestGap %v is longer than a week", got)
		}
		if again := longestGap(rotated); again != got {
			t.Fatalf("rotating the week changed longestGap: %v -> %v", got, again)
		}
	})
}

// TestCeilMinutesProp: a non-positive duration is zero; a positive one rounds up to the next whole minute,
// never down and never by a full minute or more.
func TestCeilMinutesProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		d := time.Duration(rapid.Int64Range(-int64(time.Hour), int64(48*time.Hour)).Draw(t, "d"))
		got := ceilMinutes(d)
		if d <= 0 {
			if got != 0 {
				t.Fatalf("ceilMinutes(%v) = %v, want 0", d, got)
			}
			return
		}
		if got%time.Minute != 0 || got < d || got-d >= time.Minute {
			t.Fatalf("ceilMinutes(%v) = %v", d, got)
		}
	})
}

// TestMergeSlotsProp: one slot per distinct local time, ordered by it; each slot carries the union of the
// days (sorted, once each), the earliest known next occurrence, and the union of the paths (one per id, the
// first seen kept).
func TestMergeSlotsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		in := propSchedule(t)
		out := mergeSlots(in)
		times := map[string]bool{}
		for _, s := range in {
			times[s.LocalTime] = true
		}
		if len(out) != len(times) || !slices.IsSortedFunc(out, func(a, b slot) int {
			switch {
			case a.localTime < b.localTime:
				return -1
			case a.localTime > b.localTime:
				return 1
			}
			return 0
		}) {
			t.Fatalf("mergeSlots gave %d slots for %d distinct times, or out of order", len(out), len(times))
		}
		for _, m := range out {
			propCheckMerged(t, in, m)
		}
	})
}

func propCheckMerged(t *rapid.T, in []contract.ScheduleSlot, m slot) {
	days := map[time.Weekday]bool{}
	var next time.Time
	var firstPaths []contract.EligiblePath
	for _, s := range in {
		if s.LocalTime != m.localTime {
			continue
		}
		for _, d := range s.Days {
			days[d] = true
		}
		if !s.NextAt.IsZero() && (next.IsZero() || s.NextAt.Before(next)) {
			next = s.NextAt
		}
		firstPaths = propUnionFirstSeen(firstPaths, s.Paths)
	}
	if len(m.days) != len(days) || !slices.IsSorted(m.days) || slices.ContainsFunc(m.days, func(d time.Weekday) bool { return !days[d] }) {
		t.Fatalf("slot %s days = %v, want the sorted union of %v", m.localTime, m.days, days)
	}
	if !m.nextAt.Equal(next) {
		t.Fatalf("slot %s nextAt = %v, want the earliest known %v", m.localTime, m.nextAt, next)
	}
	if !slices.Equal(m.paths, firstPaths) {
		t.Fatalf("slot %s paths = %v, want %v", m.localTime, m.paths, firstPaths)
	}
}

// propUnionFirstSeen appends the paths whose id is not there yet.
func propUnionFirstSeen(have, more []contract.EligiblePath) []contract.EligiblePath {
	for _, p := range more {
		if !slices.ContainsFunc(have, func(q contract.EligiblePath) bool { return q.PathId == p.PathId }) {
			have = append(have, p)
		}
	}
	return have
}

// propPegCycleTime sometimes adds a path whose cycle time is the window itself, or a minute either side: the
// instants where "fits" flips.
func propPegCycleTime(t *rapid.T, slots []slot, window time.Duration) {
	if !rapid.Bool().Draw(t, "pegCycleToWindow") {
		return
	}
	for i := range slots {
		if len(slots[i].paths) > 0 {
			delta := time.Duration(rapid.IntRange(-1, 1).Draw(t, "delta")) * time.Minute
			slots[i].paths = append([]contract.EligiblePath{{PathId: "peg", CycleTimeP95: window + delta, CycleTimeKnown: true}}, slots[i].paths...)
			return
		}
	}
}

// TestHandlingTimeProp: the handling time is the longest known, positive cycle time among the eligible paths
// that fit the longest window the schedule gives, rounded up to whole minutes; paths without data never count,
// and no qualifying path means zero.
func TestHandlingTimeProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		slots := mergeSlots(propSchedule(t))
		window := propBruteGap(slots)
		propPegCycleTime(t, slots, window)
		var longest time.Duration
		for _, s := range slots {
			for _, p := range s.paths {
				if p.CycleTimeKnown && p.CycleTimeP95 > 0 && p.CycleTimeP95 <= window {
					longest = max(longest, p.CycleTimeP95)
				}
			}
		}
		if got := handlingTime(slots); got != longest {
			t.Fatalf("handlingTime = %v, want %v (window %v)", got, longest, window)
		}
	})
}

// TestSlotCeilingProp: a slot with no known next occurrence has no ceiling; otherwise the ceiling is the sum
// of the known remaining capacity of exactly the paths whose cycle time fits the time left to that occurrence.
func TestSlotCeilingProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		now := time.Date(2026, 11, 2, 7, 0, 0, 0, time.UTC)
		s := slot{paths: propPaths(t, propCatalog(t))}
		if rapid.Bool().Draw(t, "hasNext") {
			s.nextAt = now.Add(time.Duration(rapid.IntRange(-30, 900).Draw(t, "nextMin")) * time.Minute)
		}
		if len(s.paths) > 0 && !s.nextAt.IsZero() && rapid.Bool().Draw(t, "pegCycleToWindow") {
			// the cycle time of the first path is exactly the time left, or a minute either side
			delta := time.Duration(rapid.IntRange(-1, 1).Draw(t, "delta")) * time.Minute
			s.paths = slices.Clone(s.paths)
			s.paths[0] = contract.EligiblePath{PathId: s.paths[0].PathId, CycleTimeP95: s.nextAt.Sub(now) + delta, CycleTimeKnown: true}
		}
		capacity := map[string]int{"p1": rapid.IntRange(0, 40).Draw(t, "c1"), "p2": rapid.IntRange(0, 40).Draw(t, "c2")}
		remaining := func(id string, _ time.Time) (int, bool) { c, ok := capacity[id]; return c, ok }
		want := 0
		if !s.nextAt.IsZero() {
			for _, p := range s.paths {
				known := !p.CycleTimeKnown || p.CycleTimeP95 <= 0 || p.CycleTimeP95 <= s.nextAt.Sub(now)
				if c, ok := capacity[p.PathId]; ok && known {
					want += c
				}
			}
		}
		if got := slotCeiling(s, now, remaining); got != want {
			t.Fatalf("slotCeiling = %d, want %d", got, want)
		}
	})
}

// TestThroughputPerDayProp: the busiest weekday's total of the cutoff ceilings; a weekday outside Sunday..
// Saturday counts for nothing.
func TestThroughputPerDayProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cutoffs := rapid.SliceOfN(rapid.Custom(func(t *rapid.T) contract.ProfileCutoff {
			days := propDays(t, "days")
			if rapid.Bool().Draw(t, "stray") {
				days = append(days, time.Weekday(rapid.SampledFrom([]int{-1, 7, 99}).Draw(t, "strayDay")))
			}
			return contract.ProfileCutoff{LocalTime: propLocalTime(t, "at"), Days: days, MaxOrders: rapid.IntRange(0, 100).Draw(t, "max")}
		}), 0, 5).Draw(t, "cutoffs")
		want := 0
		for d := time.Sunday; d <= time.Saturday; d++ {
			sum := 0
			for _, c := range cutoffs {
				if slices.Contains(c.Days, d) {
					sum += c.MaxOrders
				}
			}
			want = max(want, sum)
		}
		if got := throughputPerDay(cutoffs); got != want {
			t.Fatalf("throughputPerDay = %d, want %d (%+v)", got, want, cutoffs)
		}
	})
}

// TestFingerprintProp: equal content has equal fingerprints whatever order the cutoffs were listed in, and a
// change to the zone, the handling time, the throughput, or any cutoff's ceiling, days or time changes it.
func TestFingerprintProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		times := rapid.SliceOfNDistinct(rapid.SampledFrom([]string{"06:00", "08:00", "12:30", "18:00", "23:59"}), 1, 5, func(s string) string { return s }).Draw(t, "times")
		p := contract.NodeProfile{
			Timezone:         rapid.SampledFrom([]string{"UTC", "America/Sao_Paulo"}).Draw(t, "tz"),
			HandlingTime:     time.Duration(rapid.IntRange(0, 600).Draw(t, "handling")) * time.Minute,
			ThroughputPerDay: rapid.IntRange(0, 500).Draw(t, "throughput"),
		}
		for _, lt := range times {
			p.Cutoffs = append(p.Cutoffs, contract.ProfileCutoff{LocalTime: lt, Days: propDays(t, "days"), MaxOrders: rapid.IntRange(0, 100).Draw(t, "max")})
		}
		base := fingerprint(p)

		shuffled := p
		shuffled.Cutoffs = rapid.Permutation(slices.Clone(p.Cutoffs)).Draw(t, "order")
		if got := fingerprint(shuffled); got != base {
			t.Fatalf("listing order changed the fingerprint: %s vs %s", got, base)
		}

		changed := p
		changed.Cutoffs = slices.Clone(p.Cutoffs)
		i := rapid.IntRange(0, len(changed.Cutoffs)-1).Draw(t, "which")
		switch rapid.IntRange(0, 4).Draw(t, "mutation") {
		case 0:
			changed.Timezone += "x"
		case 1:
			changed.HandlingTime += time.Minute
		case 2:
			changed.ThroughputPerDay++
		case 3:
			changed.Cutoffs[i].MaxOrders++
		case 4:
			changed.Cutoffs[i].Days = append(slices.Clone(changed.Cutoffs[i].Days), time.Weekday(7))
		}
		if got := fingerprint(changed); got == base {
			t.Fatalf("a content change kept the fingerprint %s", base)
		}
	})
}

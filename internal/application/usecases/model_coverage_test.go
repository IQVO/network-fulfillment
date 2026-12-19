package usecases_test

import (
	"sort"
	"testing"

	"pgregory.net/rapid"
)

// modelCoverage counts, across one or more rapid.Check runs, which actions of a model-based test ran and
// which model states were reached ("test your generators", Hughes section 4): a model test that never
// reaches the interesting states passes without testing anything. A nil *modelCoverage counts nothing, so
// the plain property and its coverage twin share one harness.
type modelCoverage struct {
	declared map[string]bool
	actions  map[string]int
	states   map[string]int
}

func newModelCoverage() *modelCoverage {
	return &modelCoverage{declared: map[string]bool{}, actions: map[string]int{}, states: map[string]int{}}
}

// repeat runs t.Repeat over actions with check as the invariant action ("") and records, after every
// step, the action that ran and the state labels the model is in.
func (c *modelCoverage) repeat(t *rapid.T, actions map[string]func(*rapid.T), check func(*rapid.T), state func() []string) {
	wrapped := make(map[string]func(*rapid.T), len(actions)+1)
	for name, act := range actions {
		c.declare(name)
		wrapped[name] = func(t *rapid.T) {
			act(t)
			c.ran(name)
		}
	}
	wrapped[""] = func(t *rapid.T) {
		check(t)
		c.reached(state)
	}
	t.Repeat(wrapped)
}

// declare names an action that must run at least once.
func (c *modelCoverage) declare(name string) {
	if c != nil {
		c.declared[name] = true
	}
}

// ran records one run of the named action or outcome.
func (c *modelCoverage) ran(name string) {
	if c != nil {
		c.declared[name] = true
		c.actions[name]++
	}
}

// reached records the state labels the model is in.
func (c *modelCoverage) reached(state func() []string) {
	if c == nil {
		return
	}
	for _, s := range state() {
		c.states[s]++
	}
}

// require fails unless every declared action ran, every outcome in outcomes was counted and every state
// in states was reached.
func (c *modelCoverage) require(t *testing.T, outcomes, states []string) {
	t.Helper()
	var missing []string
	for name := range c.declared {
		if c.actions[name] == 0 {
			missing = append(missing, "action "+name)
		}
	}
	for _, o := range outcomes {
		if c.actions[o] == 0 {
			missing = append(missing, "outcome "+o)
		}
	}
	for _, s := range states {
		if c.states[s] == 0 {
			missing = append(missing, "state "+s)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Fatalf("generator never reached %v (actions %v, states %v)", missing, c.actions, c.states)
	}
}

package gateway

import (
	"sort"
	"sync"
)

// hotKeyID identifies one global-rule bucket on this instance. Identity keys
// never leave the instance; only their derived key tokens go into reports.
type hotKeyID struct {
	ruleID      string
	identityKey string
}

type hotKeyState struct {
	allowed        uint64
	rejected       uint64
	hot            bool
	aboveIntervals int
}

type hotKeySample struct {
	ruleID      string
	identityKey string
	allowed     uint64
	rejected    uint64
}

// hotKeyTracker accumulates per-bucket allowed and rejected counts on the
// request path and turns them into hot-key samples at report time.
type hotKeyTracker struct {
	mu      sync.Mutex
	entries map[hotKeyID]*hotKeyState
}

func newHotKeyTracker() *hotKeyTracker {
	return &hotKeyTracker{entries: make(map[hotKeyID]*hotKeyState)}
}

func (t *hotKeyTracker) record(ruleID, identityKey string, allowed bool) {
	if ruleID == "" || identityKey == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	id := hotKeyID{ruleID: ruleID, identityKey: identityKey}
	state := t.entries[id]
	if state == nil {
		state = &hotKeyState{}
		t.entries[id] = state
	}
	if allowed {
		state.allowed++
	} else {
		state.rejected++
	}
}

// report evaluates hot state, resets the per-interval counts, and returns the
// hot keys ordered by local demand. A key is hot while its bucket is below the
// fill threshold, it rejected a request since the last report, or it has been
// above the threshold for fewer than cooldown intervals. Keys whose rule is no
// longer an active global rule are dropped.
func (t *hotKeyTracker) report(
	activeGlobal map[string]struct{},
	fillRatio func(ruleID, identityKey string) (float64, bool),
	threshold float64,
	cooldownIntervals int,
) []hotKeySample {
	t.mu.Lock()
	defer t.mu.Unlock()

	samples := make([]hotKeySample, 0, len(t.entries))
	for id, state := range t.entries {
		if _, ok := activeGlobal[id.ruleID]; !ok {
			delete(t.entries, id)
			continue
		}
		ratio := 1.0
		if fillRatio != nil {
			if current, ok := fillRatio(id.ruleID, id.identityKey); ok {
				ratio = current
			}
		}
		below := ratio < threshold
		switch {
		case state.rejected > 0 || below:
			state.hot = true
			state.aboveIntervals = 0
		case state.hot:
			state.aboveIntervals++
			if state.aboveIntervals >= cooldownIntervals {
				state.hot = false
			}
		}

		if state.hot {
			samples = append(samples, hotKeySample{
				ruleID:      id.ruleID,
				identityKey: id.identityKey,
				allowed:     state.allowed,
				rejected:    state.rejected,
			})
		}
		state.allowed = 0
		state.rejected = 0
		if !state.hot {
			delete(t.entries, id)
		}
	}

	sort.Slice(samples, func(i, j int) bool {
		demandI := samples[i].allowed + samples[i].rejected
		demandJ := samples[j].allowed + samples[j].rejected
		if demandI != demandJ {
			return demandI > demandJ
		}
		if samples[i].ruleID != samples[j].ruleID {
			return samples[i].ruleID < samples[j].ruleID
		}
		return samples[i].identityKey < samples[j].identityKey
	})
	return samples
}

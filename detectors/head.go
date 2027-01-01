package detectors

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"fork-sentinel/collectors"
)

type PairStatus struct {
	Pair             string
	Up               bool
	Disagreement     bool
	Reason           string
	Since            time.Time
	MismatchDuration time.Duration
	Left             collectors.Observation
	Right            collectors.Observation
}

type Transition struct {
	Status PairStatus
	State  string
}

type pairState struct {
	since  time.Time
	reason string
	active bool
}

type HeadDetector struct {
	mu        sync.RWMutex
	tolerance time.Duration
	states    map[string]pairState
	statuses  map[string]PairStatus
}

func NewHeadDetector(tolerance time.Duration) *HeadDetector {
	return &HeadDetector{
		tolerance: tolerance,
		states:    make(map[string]pairState),
		statuses:  make(map[string]PairStatus),
	}
}

func (d *HeadDetector) RestoreActive(status PairStatus) {
	d.mu.Lock()
	defer d.mu.Unlock()

	status.Disagreement = true
	status.Up = false
	d.states[status.Pair] = pairState{
		since:  status.Since,
		reason: status.Reason,
		active: true,
	}
	d.statuses[status.Pair] = status
}

func (d *HeadDetector) Evaluate(observations []collectors.Observation, now time.Time) ([]PairStatus, []Transition) {
	pairs := make(map[string][]collectors.Observation)
	for _, observation := range observations {
		pairs[observation.Client.Pair] = append(pairs[observation.Client.Pair], observation)
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	statuses := make([]PairStatus, 0, len(pairs))
	transitions := make([]Transition, 0)
	for pair, members := range pairs {
		if len(members) != 2 {
			continue
		}
		sort.Slice(members, func(i, j int) bool {
			return members[i].Client.Name < members[j].Client.Name
		})

		left, right := members[0], members[1]
		state := d.states[pair]
		status := PairStatus{Pair: pair, Left: left, Right: right}
		beaconRequired := left.Client.BeaconURL != "" && right.Client.BeaconURL != ""
		beaconReady := !beaconRequired || left.BeaconUp && right.BeaconUp
		if !left.Up || !right.Up || !beaconReady {
			if state.active {
				status.Reason = state.reason
				status.Since = state.since
				status.MismatchDuration = now.Sub(state.since)
			} else {
				state.since = time.Time{}
				state.reason = ""
			}
			status.Disagreement = state.active
		} else {
			status.Up = true
			reason := mismatchReason(left, right)
			if reason == "" {
				if state.active {
					resolved := status
					resolved.Reason = state.reason
					resolved.Since = state.since
					resolved.MismatchDuration = now.Sub(state.since)
					state = pairState{}
					transitions = append(transitions, Transition{Status: resolved, State: "resolved"})
				} else {
					state = pairState{}
				}
			} else {
				if state.since.IsZero() {
					state.since = now
				}
				state.reason = reason
				state.active = state.active || now.Sub(state.since) >= d.tolerance
				status.Disagreement = state.active
				status.Reason = reason
				status.Since = state.since
				status.MismatchDuration = now.Sub(state.since)
				if state.active && !d.statuses[pair].Disagreement {
					transitions = append(transitions, Transition{Status: status, State: "diverged"})
				}
			}
		}
		d.states[pair] = state
		d.statuses[pair] = status
		statuses = append(statuses, status)
	}

	sort.Slice(statuses, func(i, j int) bool { return statuses[i].Pair < statuses[j].Pair })
	return statuses, transitions
}

func (d *HeadDetector) Snapshot() []PairStatus {
	d.mu.RLock()
	defer d.mu.RUnlock()

	statuses := make([]PairStatus, 0, len(d.statuses))
	for _, status := range d.statuses {
		statuses = append(statuses, status)
	}
	sort.Slice(statuses, func(i, j int) bool { return statuses[i].Pair < statuses[j].Pair })
	return statuses
}

func (d *HeadDetector) WritePrometheus(w io.Writer) {
	fmt.Fprintln(w, "# HELP sentinel_pair_up Whether both clients in the pair were reachable in the latest poll.")
	fmt.Fprintln(w, "# TYPE sentinel_pair_up gauge")
	fmt.Fprintln(w, "# HELP sentinel_pair_disagreement Whether the pair has disagreed beyond the configured tolerance.")
	fmt.Fprintln(w, "# TYPE sentinel_pair_disagreement gauge")
	fmt.Fprintln(w, "# HELP sentinel_pair_mismatch_duration_seconds Duration of the current continuous head mismatch.")
	fmt.Fprintln(w, "# TYPE sentinel_pair_mismatch_duration_seconds gauge")
	fmt.Fprintln(w, "# HELP sentinel_pair_disagreement_info Details of an active sustained mismatch.")
	fmt.Fprintln(w, "# TYPE sentinel_pair_disagreement_info gauge")

	for _, status := range d.Snapshot() {
		pair := escapeLabel(status.Pair)
		up := 0
		if status.Up {
			up = 1
		}
		disagreement := 0
		if status.Disagreement {
			disagreement = 1
		}
		fmt.Fprintf(w, "sentinel_pair_up{pair=\"%s\"} %d\n", pair, up)
		fmt.Fprintf(w, "sentinel_pair_disagreement{pair=\"%s\"} %d\n", pair, disagreement)
		fmt.Fprintf(w, "sentinel_pair_mismatch_duration_seconds{pair=\"%s\"} %g\n",
			pair, status.MismatchDuration.Seconds())
		if status.Disagreement {
			fmt.Fprintf(w,
				"sentinel_pair_disagreement_info{pair=\"%s\",reason=\"%s\",left_client=\"%s\",right_client=\"%s\"} 1\n",
				pair, escapeLabel(status.Reason),
				escapeLabel(status.Left.Client.Name), escapeLabel(status.Right.Client.Name))
		}
	}
}

func mismatchReason(left, right collectors.Observation) string {
	switch {
	case left.Head.Number != right.Head.Number:
		return "block_number"
	case left.Head.Hash != right.Head.Hash:
		return "block_hash"
	case left.Head.StateRoot != right.Head.StateRoot:
		return "state_root"
	}
	if left.Client.BeaconURL == "" || right.Client.BeaconURL == "" {
		return ""
	}
	switch {
	case left.Beacon.Slot != right.Beacon.Slot:
		return "beacon_slot"
	case left.Beacon.Root != right.Beacon.Root:
		return "beacon_root"
	case left.Beacon.StateRoot != right.Beacon.StateRoot:
		return "beacon_state_root"
	}
	return participationMismatchReason(left.Beacon, right.Beacon)
}

func escapeLabel(value string) string {
	replacer := strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`)
	return replacer.Replace(value)
}

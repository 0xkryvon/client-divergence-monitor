package detectors

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"fork-sentinel/collectors"
)

func TestHeadDetectorSuppressesShortReorgAndReportsSustainedMismatch(t *testing.T) {
	start := time.Unix(100, 0)
	detector := NewHeadDetector(12 * time.Second)
	left, right := pairedHeads(true)
	right.Head.Number++

	statuses, transitions := detector.Evaluate([]collectors.Observation{left, right}, start)
	if len(transitions) != 0 || statuses[0].Disagreement {
		t.Fatal("initial mismatch should be pending, not reported")
	}
	right.Head = left.Head
	statuses, transitions = detector.Evaluate([]collectors.Observation{left, right}, start.Add(6*time.Second))
	if len(transitions) != 0 || statuses[0].Disagreement {
		t.Fatal("mismatch that reconciles within the tolerance should be suppressed")
	}

	right.Head.Number++
	statuses, transitions = detector.Evaluate([]collectors.Observation{left, right}, start.Add(7*time.Second))
	if statuses[0].Disagreement {
		t.Fatal("new mismatch should begin a fresh tolerance window")
	}
	statuses, transitions = detector.Evaluate([]collectors.Observation{left, right}, start.Add(19*time.Second))
	if len(transitions) != 1 || transitions[0].State != "diverged" {
		t.Fatalf("sustained mismatch transition = %+v, want diverged", transitions)
	}
	if !statuses[0].Disagreement || statuses[0].Reason != "block_number" {
		t.Fatalf("unexpected sustained mismatch status: %+v", statuses[0])
	}
}

func TestHeadDetectorResolvesWhenHeadsMatchAgain(t *testing.T) {
	start := time.Unix(200, 0)
	detector := NewHeadDetector(12 * time.Second)
	left, right := pairedHeads(true)
	right.Head.Number++
	detector.Evaluate([]collectors.Observation{left, right}, start)

	_, transitions := detector.Evaluate([]collectors.Observation{left, right}, start.Add(12*time.Second))
	if len(transitions) != 1 || transitions[0].State != "diverged" {
		t.Fatalf("expected divergence transition, got %+v", transitions)
	}
	var metrics bytes.Buffer
	detector.WritePrometheus(&metrics)
	if !strings.Contains(metrics.String(), `sentinel_pair_disagreement{pair="pair-a"} 1`) ||
		!strings.Contains(metrics.String(), `reason="block_number"`) {
		t.Fatalf("active mismatch metrics missing pair state or reason:\n%s", metrics.String())
	}

	right.Up = false
	statuses, transitions := detector.Evaluate([]collectors.Observation{left, right}, start.Add(13*time.Second))
	if len(transitions) != 0 || !statuses[0].Disagreement || statuses[0].Reason != "block_number" {
		t.Fatalf("active divergence should remain visible while a client is unavailable: %+v, %+v", statuses, transitions)
	}

	right.Up = true
	right.Head = left.Head
	statuses, transitions = detector.Evaluate([]collectors.Observation{left, right}, start.Add(14*time.Second))
	if len(transitions) != 1 || transitions[0].State != "resolved" {
		t.Fatalf("expected resolution transition, got %+v", transitions)
	}
	if transitions[0].Status.MismatchDuration != 14*time.Second {
		t.Fatalf("resolution transition lost mismatch duration: %+v", transitions[0])
	}
	if statuses[0].Disagreement || statuses[0].MismatchDuration != 0 {
		t.Fatalf("unexpected resolved status: %+v", statuses[0])
	}
}

func TestHeadDetectorDoesNotContinuePendingMismatchAcrossUnavailablePoll(t *testing.T) {
	start := time.Unix(300, 0)
	detector := NewHeadDetector(12 * time.Second)
	left, right := pairedHeads(true)
	right.Head.Number++
	detector.Evaluate([]collectors.Observation{left, right}, start)

	right.Up = false
	detector.Evaluate([]collectors.Observation{left, right}, start.Add(10*time.Second))
	right.Up = true
	statuses, transitions := detector.Evaluate([]collectors.Observation{left, right}, start.Add(13*time.Second))
	if len(transitions) != 0 || statuses[0].Disagreement || statuses[0].MismatchDuration != 0 {
		t.Fatalf("unavailable poll should reset pending mismatch: %+v, %+v", statuses, transitions)
	}
}

func TestHeadDetectorReportsBeaconFinalityMismatch(t *testing.T) {
	start := time.Unix(400, 0)
	detector := NewHeadDetector(12 * time.Second)
	left, right := pairedHeads(true)
	left.Client.BeaconURL = "http://beacon-a"
	right.Client.BeaconURL = "http://beacon-b"
	left.BeaconUp, right.BeaconUp = true, true
	left.Beacon = collectors.BeaconSnapshot{
		Slot:                  320,
		Root:                  "0xaaa",
		StateRoot:             "0xbbb",
		FinalizedEpoch:        8,
		CurrentJustifiedEpoch: 9,
	}
	right.Beacon = left.Beacon
	right.Beacon.FinalizedEpoch++

	detector.Evaluate([]collectors.Observation{left, right}, start)
	statuses, transitions := detector.Evaluate([]collectors.Observation{left, right}, start.Add(12*time.Second))
	if len(transitions) != 1 || transitions[0].Status.Reason != "beacon_finality_lag" {
		t.Fatalf("expected explained Beacon finality disagreement, got %+v", transitions)
	}
	if !statuses[0].Up || !statuses[0].Disagreement {
		t.Fatalf("unexpected Beacon pair state: %+v", statuses[0])
	}
}

func TestHeadDetectorRestoresAnActiveIncidentWithoutRealerting(t *testing.T) {
	start := time.Unix(500, 0)
	detector := NewHeadDetector(12 * time.Second)
	left, right := pairedHeads(true)
	right.Head.Number++
	detector.RestoreActive(PairStatus{
		Pair:   "pair-a",
		Reason: "block_number",
		Since:  start,
		Left:   left,
		Right:  right,
	})

	statuses, transitions := detector.Evaluate(
		[]collectors.Observation{left, right},
		start.Add(time.Second),
	)
	if len(transitions) != 0 || !statuses[0].Disagreement {
		t.Fatalf("restored active mismatch should not generate a duplicate alert: %+v, %+v", statuses, transitions)
	}
	right.Head = left.Head
	_, transitions = detector.Evaluate(
		[]collectors.Observation{left, right},
		start.Add(2*time.Second),
	)
	if len(transitions) != 1 || transitions[0].State != "resolved" {
		t.Fatalf("restored incident should resolve on matching heads: %+v", transitions)
	}
}

func pairedHeads(up bool) (collectors.Observation, collectors.Observation) {
	clientHead := collectors.Head{Number: 10, Hash: "0xabc", StateRoot: "0xdef"}
	return collectors.Observation{
		Client: collectors.ClientConfig{Pair: "pair-a", Name: "client-a"},
		Head:   clientHead,
		Up:     up,
	}, collectors.Observation{
		Client: collectors.ClientConfig{Pair: "pair-a", Name: "client-b"},
		Head:   clientHead,
		Up:     up,
	}
}

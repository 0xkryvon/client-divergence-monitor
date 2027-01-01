package replay

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	"fork-sentinel/capture"
	"fork-sentinel/collectors"
	"fork-sentinel/detectors"
)

type Result struct {
	Scenario              string        `json:"scenario"`
	Detected              bool          `json:"detected"`
	ExpectedAlert         bool          `json:"expected_alert"`
	FalseAlarm            bool          `json:"false_alarm"`
	MissedDetection       bool          `json:"missed_detection"`
	DetectionTime         time.Duration `json:"-"`
	DetectionTimeLabel    string        `json:"detection_time"`
	DetectionTimeSeconds  float64       `json:"detection_time_seconds"`
	Window                time.Duration `json:"-"`
	WindowLabel           string        `json:"window"`
	PollInterval          time.Duration `json:"-"`
	PollIntervalLabel     string        `json:"poll_interval,omitempty"`
	Reason                string        `json:"reason,omitempty"`
	TransactionsSubmitted int           `json:"transactions_submitted,omitempty"`
	TransactionHashes     []string      `json:"transaction_hashes,omitempty"`
}

type Submission struct {
	TransactionHash string
}

func RunInjectedScenario(name string, pollInterval, window time.Duration) (Result, error) {
	if pollInterval <= 0 || window <= 0 {
		return Result{}, fmt.Errorf("poll interval and disagreement window must be positive")
	}
	if name != "short-reorg" && name != "sustained-split" && name != "state-root-split" {
		return Result{}, fmt.Errorf("unknown scenario %q", name)
	}

	result := Result{
		Scenario:          name,
		ExpectedAlert:     name != "short-reorg",
		Window:            window,
		WindowLabel:       window.String(),
		PollInterval:      pollInterval,
		PollIntervalLabel: pollInterval.String(),
	}
	detector := detectors.NewHeadDetector(window)
	start := time.Unix(1, 0)
	left, right := scenarioHeads(name)
	maxTime := window + 2*pollInterval
	for elapsed := time.Duration(0); elapsed <= maxTime; elapsed += pollInterval {
		if name == "short-reorg" && elapsed >= pollInterval {
			right.Head = left.Head
		}
		_, transitions := detector.Evaluate(
			[]collectors.Observation{left, right},
			start.Add(elapsed),
		)
		for _, transition := range transitions {
			if transition.State == "diverged" {
				result.Detected = true
				result.DetectionTime = elapsed
				result.setDetectionTime(elapsed)
				result.Reason = transition.Status.Reason
				result.FalseAlarm = !result.ExpectedAlert
				return result, nil
			}
		}
	}
	result.FalseAlarm = result.Detected && !result.ExpectedAlert
	result.MissedDetection = result.ExpectedAlert && !result.Detected
	return result, nil
}

func ReplayIncident(incident capture.Incident) (Result, error) {
	window, err := time.ParseDuration(incident.DisagreementWindow)
	if err != nil || window <= 0 {
		return Result{}, fmt.Errorf("incident %s has no valid disagreement window", incident.ID)
	}
	if incident.DetectedAt.Before(incident.StartedAt) {
		return Result{}, fmt.Errorf("incident %s has detection time before mismatch start", incident.ID)
	}
	detector := detectors.NewHeadDetector(window)
	left := collectors.Observation{
		Client: collectors.ClientConfig{
			Pair: incident.Pair, Name: incident.Left.Client, BeaconURL: beaconURL(incident.Left.Beacon),
		},
		Head:     incident.Left.Head,
		Up:       true,
		Beacon:   beaconSnapshot(incident.Left.Beacon),
		BeaconUp: incident.Left.Beacon != nil,
	}
	right := collectors.Observation{
		Client: collectors.ClientConfig{
			Pair: incident.Pair, Name: incident.Right.Client, BeaconURL: beaconURL(incident.Right.Beacon),
		},
		Head:     incident.Right.Head,
		Up:       true,
		Beacon:   beaconSnapshot(incident.Right.Beacon),
		BeaconUp: incident.Right.Beacon != nil,
	}
	_, transitions := detector.Evaluate(
		[]collectors.Observation{left, right},
		incident.StartedAt,
	)
	_, transitions = detector.Evaluate(
		[]collectors.Observation{left, right},
		incident.DetectedAt,
	)
	for _, transition := range transitions {
		if transition.State == "diverged" {
			return Result{
				Scenario:             "captured-incident",
				Detected:             true,
				ExpectedAlert:        true,
				DetectionTime:        incident.DetectedAt.Sub(incident.StartedAt),
				DetectionTimeLabel:   incident.DetectedAt.Sub(incident.StartedAt).String(),
				DetectionTimeSeconds: incident.DetectedAt.Sub(incident.StartedAt).Seconds(),
				Window:               window,
				WindowLabel:          window.String(),
				Reason:               transition.Status.Reason,
			}, nil
		}
	}
	return Result{
		Scenario:             "captured-incident",
		ExpectedAlert:        true,
		MissedDetection:      true,
		DetectionTime:        incident.DetectedAt.Sub(incident.StartedAt),
		DetectionTimeLabel:   incident.DetectedAt.Sub(incident.StartedAt).String(),
		DetectionTimeSeconds: incident.DetectedAt.Sub(incident.StartedAt).Seconds(),
		Window:               window,
		WindowLabel:          window.String(),
	}, nil
}

func (r *Result) setDetectionTime(duration time.Duration) {
	r.DetectionTime = duration
	r.DetectionTimeLabel = duration.String()
	r.DetectionTimeSeconds = duration.Seconds()
}

func SubmitRawTransactions(ctx context.Context, targetRPC, parentHash string, transactions []string) ([]Submission, error) {
	parsed, err := url.Parse(targetRPC)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.User != nil {
		return nil, fmt.Errorf("target RPC must be a local HTTP(S) URL without user information")
	}
	host := parsed.Hostname()
	ip := net.ParseIP(host)
	if !strings.EqualFold(host, "localhost") && (ip == nil || !ip.IsLoopback()) {
		return nil, fmt.Errorf("refusing to submit signed transactions to non-loopback host %q", host)
	}
	if len(transactions) == 0 {
		return nil, fmt.Errorf("incident contains no raw transactions to replay")
	}
	if parentHash == "" {
		return nil, fmt.Errorf("incident does not contain the parent block hash required for safe replay")
	}

	client := collectors.NewRPCClient(targetRPC, 30*time.Second)
	head, err := client.LatestHead(ctx)
	if err != nil {
		return nil, fmt.Errorf("read local replay node head: %w", err)
	}
	if !strings.EqualFold(head.Hash, parentHash) {
		return nil, fmt.Errorf("local replay node is at %s, expected captured parent %s", head.Hash, parentHash)
	}
	submissions := make([]Submission, 0, len(transactions))
	for index, raw := range transactions {
		if !strings.HasPrefix(raw, "0x") || len(raw) <= 2 {
			return submissions, fmt.Errorf("raw transaction %d is not a non-empty hex string", index)
		}
		response, err := client.CallRaw(ctx, "eth_sendRawTransaction", []any{raw})
		if err != nil {
			return submissions, fmt.Errorf("submit raw transaction %d: %w", index, err)
		}
		var hash string
		if err := json.Unmarshal(response, &hash); err != nil || hash == "" {
			return submissions, fmt.Errorf("decode hash for submitted raw transaction %d", index)
		}
		submissions = append(submissions, Submission{TransactionHash: hash})
	}
	return submissions, nil
}

func beaconURL(snapshot *collectors.BeaconSnapshot) string {
	if snapshot == nil {
		return ""
	}
	return "captured"
}

func beaconSnapshot(snapshot *collectors.BeaconSnapshot) collectors.BeaconSnapshot {
	if snapshot == nil {
		return collectors.BeaconSnapshot{}
	}
	return *snapshot
}

func scenarioHeads(name string) (collectors.Observation, collectors.Observation) {
	head := collectors.Head{Number: 100, Hash: "0xabc", StateRoot: "0x123"}
	left := collectors.Observation{
		Client: collectors.ClientConfig{Pair: "injected", Name: "left"},
		Head:   head,
		Up:     true,
	}
	rightHead := head
	switch name {
	case "short-reorg", "sustained-split":
		rightHead.Number++
		rightHead.Hash = "0xdef"
	case "state-root-split":
		rightHead.StateRoot = "0x456"
	}
	right := collectors.Observation{
		Client: collectors.ClientConfig{Pair: "injected", Name: "right"},
		Head:   rightHead,
		Up:     true,
	}
	return left, right
}

package collectors

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type BeaconSnapshot struct {
	Slot                  uint64    `json:"slot"`
	Root                  string    `json:"root"`
	StateRoot             string    `json:"state_root"`
	FinalizedEpoch        uint64    `json:"finalized_epoch"`
	CurrentJustifiedEpoch uint64    `json:"current_justified_epoch"`
	ObservedAt            time.Time `json:"observed_at"`
}

func (b BeaconSnapshot) FinalityLagEpochs() uint64 {
	headEpoch := b.Slot / 32
	if headEpoch <= b.FinalizedEpoch {
		return 0
	}
	return headEpoch - b.FinalizedEpoch
}

type BeaconClient struct {
	baseURL    string
	httpClient *http.Client
}

func NewBeaconClient(baseURL string, timeout time.Duration) *BeaconClient {
	return &BeaconClient{
		baseURL:    strings.TrimRight(baseURL, "/"),
		httpClient: &http.Client{Timeout: timeout},
	}
}

func (c *BeaconClient) Snapshot(ctx context.Context) (BeaconSnapshot, error) {
	var header struct {
		Data struct {
			Root   string `json:"root"`
			Header struct {
				Message struct {
					Slot      string `json:"slot"`
					StateRoot string `json:"state_root"`
				} `json:"message"`
			} `json:"header"`
		} `json:"data"`
	}
	if err := c.get(ctx, "/eth/v1/beacon/headers/head", &header); err != nil {
		return BeaconSnapshot{}, fmt.Errorf("fetch Beacon head: %w", err)
	}
	slot, err := parseDecimal(header.Data.Header.Message.Slot)
	if err != nil {
		return BeaconSnapshot{}, fmt.Errorf("parse Beacon head slot: %w", err)
	}

	var finality struct {
		Data struct {
			Finalized struct {
				Epoch string `json:"epoch"`
			} `json:"finalized"`
			CurrentJustified struct {
				Epoch string `json:"epoch"`
			} `json:"current_justified"`
		} `json:"data"`
	}
	if err := c.get(ctx, "/eth/v1/beacon/states/head/finality_checkpoints", &finality); err != nil {
		return BeaconSnapshot{}, fmt.Errorf("fetch Beacon finality checkpoints: %w", err)
	}
	finalizedEpoch, err := parseDecimal(finality.Data.Finalized.Epoch)
	if err != nil {
		return BeaconSnapshot{}, fmt.Errorf("parse finalized epoch: %w", err)
	}
	justifiedEpoch, err := parseDecimal(finality.Data.CurrentJustified.Epoch)
	if err != nil {
		return BeaconSnapshot{}, fmt.Errorf("parse current justified epoch: %w", err)
	}
	if header.Data.Root == "" || header.Data.Header.Message.StateRoot == "" {
		return BeaconSnapshot{}, fmt.Errorf("Beacon head is missing its root or state root")
	}
	return BeaconSnapshot{
		Slot:                  slot,
		Root:                  header.Data.Root,
		StateRoot:             header.Data.Header.Message.StateRoot,
		FinalizedEpoch:        finalizedEpoch,
		CurrentJustifiedEpoch: justifiedEpoch,
		ObservedAt:            time.Now().UTC(),
	}, nil
}

func (c *BeaconClient) get(ctx context.Context, path string, destination any) error {
	endpoint, err := url.JoinPath(c.baseURL, strings.TrimPrefix(path, "/"))
	if err != nil {
		return fmt.Errorf("build Beacon API URL: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return fmt.Errorf("create Beacon API request: %w", err)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("send Beacon API request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("Beacon API returned HTTP %s", resp.Status)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(destination); err != nil {
		return fmt.Errorf("decode Beacon API response: %w", err)
	}
	return nil
}

func parseDecimal(value string) (uint64, error) {
	if value == "" {
		return 0, fmt.Errorf("missing decimal quantity")
	}
	number, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid decimal quantity %q: %w", value, err)
	}
	return number, nil
}

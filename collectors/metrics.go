package collectors

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"
)

type ClientConfig struct {
	Pair      string `json:"pair"`
	Name      string `json:"name"`
	RPCURL    string `json:"rpc_url"`
	BeaconURL string `json:"beacon_url,omitempty"`
}

type Observation struct {
	Client      ClientConfig
	Head        Head
	LastSuccess time.Time
	Up          bool
	Beacon      BeaconSnapshot
	BeaconUp    bool
}

type Registry struct {
	mu           sync.RWMutex
	observations map[string]Observation
}

func NewRegistry(clients []ClientConfig) *Registry {
	observations := make(map[string]Observation, len(clients))
	for _, client := range clients {
		observations[client.Pair+"/"+client.Name] = Observation{Client: client}
	}
	return &Registry{observations: observations}
}

func (r *Registry) Record(client ClientConfig, head Head, err error, observedAt time.Time) {
	key := client.Pair + "/" + client.Name
	r.mu.Lock()
	defer r.mu.Unlock()

	observation := r.observations[key]
	observation.Client = client
	observation.Up = err == nil
	if err == nil {
		observation.Head = head
		observation.LastSuccess = observedAt
	}
	r.observations[key] = observation
}

func (r *Registry) RecordBeacon(client ClientConfig, beacon BeaconSnapshot, err error) {
	key := client.Pair + "/" + client.Name
	r.mu.Lock()
	defer r.mu.Unlock()

	observation := r.observations[key]
	observation.Client = client
	observation.BeaconUp = client.BeaconURL != "" && err == nil
	if err == nil && client.BeaconURL != "" {
		observation.Beacon = beacon
	}
	r.observations[key] = observation
}

func (r *Registry) Snapshot() []Observation {
	r.mu.RLock()
	defer r.mu.RUnlock()

	result := make([]Observation, 0, len(r.observations))
	for _, observation := range r.observations {
		result = append(result, observation)
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Client.Pair != result[j].Client.Pair {
			return result[i].Client.Pair < result[j].Client.Pair
		}
		return result[i].Client.Name < result[j].Client.Name
	})
	return result
}

func (r *Registry) WritePrometheus(w io.Writer) {
	observations := r.Snapshot()
	fmt.Fprintln(w, "# HELP sentinel_client_up Whether the most recent head poll succeeded.")
	fmt.Fprintln(w, "# TYPE sentinel_client_up gauge")
	fmt.Fprintln(w, "# HELP sentinel_client_head_block_number Latest observed execution block number.")
	fmt.Fprintln(w, "# TYPE sentinel_client_head_block_number gauge")
	fmt.Fprintln(w, "# HELP sentinel_client_last_success_timestamp_seconds Unix timestamp of the last successful head poll.")
	fmt.Fprintln(w, "# TYPE sentinel_client_last_success_timestamp_seconds gauge")
	fmt.Fprintln(w, "# HELP sentinel_beacon_client_up Whether the most recent Beacon API poll succeeded.")
	fmt.Fprintln(w, "# TYPE sentinel_beacon_client_up gauge")
	fmt.Fprintln(w, "# HELP sentinel_beacon_head_slot Latest observed Beacon head slot.")
	fmt.Fprintln(w, "# TYPE sentinel_beacon_head_slot gauge")
	fmt.Fprintln(w, "# HELP sentinel_beacon_finalized_epoch Latest observed finalized Beacon epoch.")
	fmt.Fprintln(w, "# TYPE sentinel_beacon_finalized_epoch gauge")
	fmt.Fprintln(w, "# HELP sentinel_beacon_current_justified_epoch Latest observed current justified Beacon epoch.")
	fmt.Fprintln(w, "# TYPE sentinel_beacon_current_justified_epoch gauge")
	fmt.Fprintln(w, "# HELP sentinel_beacon_finality_lag_epochs Beacon head epoch minus finalized epoch.")
	fmt.Fprintln(w, "# TYPE sentinel_beacon_finality_lag_epochs gauge")
	for _, observation := range observations {
		labels := fmt.Sprintf(`pair="%s",client="%s"`,
			escapeLabel(observation.Client.Pair), escapeLabel(observation.Client.Name))
		up := 0
		if observation.Up {
			up = 1
		}
		fmt.Fprintf(w, "sentinel_client_up{%s} %d\n", labels, up)
		fmt.Fprintf(w, "sentinel_client_head_block_number{%s} %d\n", labels, observation.Head.Number)
		lastSuccess := int64(0)
		if !observation.LastSuccess.IsZero() {
			lastSuccess = observation.LastSuccess.Unix()
		}
		fmt.Fprintf(w, "sentinel_client_last_success_timestamp_seconds{%s} %d\n",
			labels, lastSuccess)
		if observation.Client.BeaconURL != "" {
			beaconUp := 0
			if observation.BeaconUp {
				beaconUp = 1
			}
			fmt.Fprintf(w, "sentinel_beacon_client_up{%s} %d\n", labels, beaconUp)
			fmt.Fprintf(w, "sentinel_beacon_head_slot{%s} %d\n", labels, observation.Beacon.Slot)
			fmt.Fprintf(w, "sentinel_beacon_finalized_epoch{%s} %d\n", labels, observation.Beacon.FinalizedEpoch)
			fmt.Fprintf(w, "sentinel_beacon_current_justified_epoch{%s} %d\n", labels, observation.Beacon.CurrentJustifiedEpoch)
			fmt.Fprintf(w, "sentinel_beacon_finality_lag_epochs{%s} %d\n",
				labels, observation.Beacon.FinalityLagEpochs())
		}
	}
}

func escapeLabel(value string) string {
	replacer := strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`)
	return replacer.Replace(value)
}

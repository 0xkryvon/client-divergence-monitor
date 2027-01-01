package detectors

import "fork-sentinel/collectors"

type ParticipationSignal struct {
	HeadEpoch         uint64
	FinalizedEpoch    uint64
	FinalityLagEpochs uint64
	JustifiedEpoch    uint64
}

func AssessParticipation(snapshot collectors.BeaconSnapshot) ParticipationSignal {
	return ParticipationSignal{
		HeadEpoch:         snapshot.Slot / 32,
		FinalizedEpoch:    snapshot.FinalizedEpoch,
		FinalityLagEpochs: snapshot.FinalityLagEpochs(),
		JustifiedEpoch:    snapshot.CurrentJustifiedEpoch,
	}
}

func participationMismatchReason(left, right collectors.BeaconSnapshot) string {
	leftSignal := AssessParticipation(left)
	rightSignal := AssessParticipation(right)
	switch {
	case leftSignal.FinalityLagEpochs != rightSignal.FinalityLagEpochs:
		return "beacon_finality_lag"
	case leftSignal.FinalizedEpoch != rightSignal.FinalizedEpoch:
		return "beacon_finalized_epoch"
	case leftSignal.JustifiedEpoch != rightSignal.JustifiedEpoch:
		return "beacon_justified_epoch"
	default:
		return ""
	}
}

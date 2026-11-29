// Copyright IBM Corp. 2013, 2026
// SPDX-License-Identifier: MPL-2.0

package raft

import (
	"sync/atomic"
	"time"
)

// InstrumentationEventType names a protocol transition observed by the
// optional non-blocking instrumentation channel.
type InstrumentationEventType string

const (
	InstrumentationQuorumCommitAdvanced InstrumentationEventType = "quorum_commit_advanced"
	InstrumentationLocalCommitAdvanced  InstrumentationEventType = "local_commit_advanced"
	InstrumentationRoleChanged          InstrumentationEventType = "role_changed"
	InstrumentationTermChanged          InstrumentationEventType = "term_changed"
	InstrumentationLeaderChanged        InstrumentationEventType = "leader_changed"
	InstrumentationEntryMetadata        InstrumentationEventType = "entry_metadata"
)

// InstrumentationStream identifies independent event producers. Sequence is
// meaningful only within one stream; consumers must not infer a global order.
type InstrumentationStream string

const (
	InstrumentationStreamRaftState  InstrumentationStream = "raft_state"
	InstrumentationStreamCommitment InstrumentationStream = "commitment"
)

// InstrumentationOrigin distinguishes live transitions from recovery
// baselines when the original transition time cannot be reconstructed.
type InstrumentationOrigin string

const (
	InstrumentationOriginLive     InstrumentationOrigin = "live"
	InstrumentationOriginRecovery InstrumentationOrigin = "recovery"
	InstrumentationOriginUnknown  InstrumentationOrigin = "unknown"
)

// InstrumentationEvent contains fixed-size scalar metadata already available
// at the transition. SourceWindowStart and SourceWindowEnd bracket the state
// update; a consumer can convert their midpoint to its serialized monotonic
// clock and include half the interval in the error bound.
type InstrumentationEvent struct {
	Type                 InstrumentationEventType
	Stream               InstrumentationStream
	StreamInstance       uint64
	Sequence             uint64
	NodeID               ServerID
	SourceWindowStart    time.Time
	SourceWindowEnd      time.Time
	LeadershipEpoch      uint64
	LeadershipEpochKnown bool
	OldTerm              uint64
	OldTermKnown         bool
	Term                 uint64
	TermKnown            bool
	OldIndex             uint64
	NewIndex             uint64
	OldRole              RaftState
	Role                 RaftState
	OldLeaderID          ServerID
	LeaderID             ServerID
	LeaderKnown          bool
	EntryIndex           uint64
	EntryTerm            uint64
	EntryType            LogType
	Origin               InstrumentationOrigin
	Baseline             bool
}

// instrumentation owns only observation counters. Its channel send is always
// non-blocking, so an absent or stopped consumer cannot delay Raft.
type instrumentation struct {
	channel chan<- InstrumentationEvent
	nodeID  ServerID

	stateSequence   atomic.Uint64
	leadershipEpoch atomic.Uint64
	dropped         atomic.Uint64
	enabled         atomic.Bool
}

func newInstrumentation(channel chan<- InstrumentationEvent) *instrumentation {
	producer := &instrumentation{channel: channel}
	producer.enabled.Store(true)

	return producer
}

// active lets protocol hooks preserve their original fast path when no
// consumer is configured. In particular, disabled instrumentation performs no
// clock reads and does not advance observation-only counters.
func (producer *instrumentation) active() bool {
	return producer != nil && producer.channel != nil && producer.enabled.Load()
}

func (producer *instrumentation) currentLeadershipEpoch(applicable bool) (uint64, bool) {
	if producer == nil || !applicable {
		return 0, false
	}

	epoch := producer.leadershipEpoch.Load()
	return epoch, epoch != 0
}

func (producer *instrumentation) emit(event InstrumentationEvent) {
	if !producer.active() {
		return
	}

	switch event.Stream {
	case InstrumentationStreamCommitment:
		// Real commitment owners provide their own instance and sequence. A
		// fallback event is deliberately a one-event stream so concurrent
		// owners never appear globally ordered.
		if event.StreamInstance == 0 {
			event.StreamInstance = producer.stateSequence.Add(1)
		}
		if event.Sequence == 0 {
			event.Sequence = 1
		}
	default:
		event.Stream = InstrumentationStreamRaftState
		// State setters run in both the main loop and concurrent heartbeat
		// handlers. A one-event stream preserves identity without inventing a
		// source order between those goroutines.
		event.StreamInstance = producer.stateSequence.Add(1)
		event.Sequence = 1
	}

	event.NodeID = producer.nodeID
	if event.SourceWindowStart.IsZero() {
		event.SourceWindowStart = time.Now()
		event.SourceWindowEnd = event.SourceWindowStart
	}
	if event.SourceWindowEnd.IsZero() {
		event.SourceWindowEnd = event.SourceWindowStart
	}
	select {
	case producer.channel <- event:
	default:
		producer.dropped.Add(1)
	}
}

// advanceCommitIndex records the exact local transition separately from the
// leader's quorum decision. It changes no commit rule and is called only where
// the original code already assigned the local commit index.
func (r *Raft) advanceCommitIndex(index uint64, origin InstrumentationOrigin) {
	oldIndex := r.getCommitIndex()
	if index <= oldIndex {
		return
	}

	if !r.instrumentation.active() {
		r.raftState.setCommitIndex(index)
		return
	}

	before := time.Now()
	r.raftState.setCommitIndex(index)
	after := time.Now()

	r.instrumentation.emit(InstrumentationEvent{
		Type:              InstrumentationLocalCommitAdvanced,
		Stream:            InstrumentationStreamRaftState,
		SourceWindowStart: before,
		SourceWindowEnd:   after,
		OldIndex:          oldIndex,
		NewIndex:          index,
		Origin:            origin,
	})
}

// emitInstrumentationBaseline describes state restored before the event loops
// start. It does not claim that the original transition happened at this new
// timestamp: Baseline and recovery origin preserve that distinction.
func (r *Raft) emitInstrumentationBaseline() {
	if !r.instrumentation.active() {
		return
	}

	leaderAddress, leaderID := r.LeaderWithID()
	_ = leaderAddress
	now := time.Now()
	epoch := uint64(0)
	epochKnown := false
	if r.instrumentation != nil {
		epoch = r.instrumentation.leadershipEpoch.Load()
		epochKnown = epoch != 0
	}

	events := []InstrumentationEvent{
		{
			Type:                 InstrumentationRoleChanged,
			Stream:               InstrumentationStreamRaftState,
			SourceWindowStart:    now,
			SourceWindowEnd:      now,
			Term:                 r.getCurrentTerm(),
			TermKnown:            true,
			Role:                 r.getState(),
			LeadershipEpoch:      epoch,
			LeadershipEpochKnown: epochKnown,
			Origin:               InstrumentationOriginRecovery,
			Baseline:             true,
		},
		{
			Type:                 InstrumentationTermChanged,
			Stream:               InstrumentationStreamRaftState,
			SourceWindowStart:    now,
			SourceWindowEnd:      now,
			Term:                 r.getCurrentTerm(),
			TermKnown:            true,
			LeadershipEpoch:      epoch,
			LeadershipEpochKnown: epochKnown,
			Origin:               InstrumentationOriginRecovery,
			Baseline:             true,
		},
		{
			Type:                 InstrumentationLeaderChanged,
			Stream:               InstrumentationStreamRaftState,
			SourceWindowStart:    now,
			SourceWindowEnd:      now,
			Term:                 r.getCurrentTerm(),
			TermKnown:            true,
			LeaderID:             leaderID,
			LeaderKnown:          leaderID != "",
			LeadershipEpoch:      epoch,
			LeadershipEpochKnown: epochKnown,
			Origin:               InstrumentationOriginRecovery,
			Baseline:             true,
		},
		{
			Type:                 InstrumentationLocalCommitAdvanced,
			Stream:               InstrumentationStreamRaftState,
			SourceWindowStart:    now,
			SourceWindowEnd:      now,
			Term:                 r.getCurrentTerm(),
			TermKnown:            true,
			OldIndex:             r.getCommitIndex(),
			NewIndex:             r.getCommitIndex(),
			LeadershipEpoch:      epoch,
			LeadershipEpochKnown: epochKnown,
			Origin:               InstrumentationOriginRecovery,
			Baseline:             true,
		},
	}

	for _, event := range events {
		r.instrumentation.emit(event)
	}
}

// emitEntryMetadata uses the log object already being processed. It performs
// no LogStore read and copies no command payload into the event channel.
func (r *Raft) emitEntryMetadata(log *Log, origin InstrumentationOrigin) {
	if log == nil || !r.instrumentation.active() {
		return
	}
	r.instrumentation.emit(InstrumentationEvent{
		Type:       InstrumentationEntryMetadata,
		Stream:     InstrumentationStreamRaftState,
		EntryIndex: log.Index,
		EntryTerm:  log.Term,
		EntryType:  log.Type,
		Origin:     origin,
	})
}

// DroppedInstrumentationEvents returns the number of events discarded because
// the configured channel was full. It is diagnostic only.
func (r *Raft) DroppedInstrumentationEvents() uint64 {
	if r.instrumentation == nil {
		return 0
	}

	return r.instrumentation.dropped.Load()
}

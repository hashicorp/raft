// Copyright IBM Corp. 2013, 2026
// SPDX-License-Identifier: MPL-2.0

package raft

import (
	"bytes"
	"sync"
	"testing"
	"time"
)

func TestInstrumentationQuorumCommitCapturedAtCommitmentTransition(t *testing.T) {
	events := make(chan InstrumentationEvent, 1)
	instrumentation := newInstrumentation(events)
	instrumentation.leadershipEpoch.Store(3)

	commitCh := make(chan struct{}, 1)
	tracker := newCommitment(commitCh, voters(5), 4)
	tracker.instrumentation = instrumentation
	tracker.term = 9
	tracker.leadershipEpoch = 3

	tracker.match("s1", 8)
	tracker.match("s2", 8)
	tracker.match("s3", 8)

	select {
	case event := <-events:
		if event.Type != InstrumentationQuorumCommitAdvanced {
			t.Fatalf("event type = %q, want quorum commit", event.Type)
		}
		if event.Stream != InstrumentationStreamCommitment || event.Sequence != 1 {
			t.Fatalf("stream identity = %q/%d, want commitment/1", event.Stream, event.Sequence)
		}
		if event.OldIndex != 0 || event.NewIndex != 8 {
			t.Fatalf("commit range = %d..%d, want 0..8", event.OldIndex, event.NewIndex)
		}
		if event.Term != 9 || event.LeadershipEpoch != 3 {
			t.Fatalf("term/epoch = %d/%d, want 9/3", event.Term, event.LeadershipEpoch)
		}
		if event.SourceWindowStart.IsZero() || event.SourceWindowEnd.Before(event.SourceWindowStart) {
			t.Fatalf("invalid source-time window: %s..%s", event.SourceWindowStart, event.SourceWindowEnd)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("quorum transition did not publish instrumentation before main-loop processing")
	}
}

func TestInstrumentationCommitmentKeepsItsTermEpochAndSequenceOwner(t *testing.T) {
	events := make(chan InstrumentationEvent, 2)
	producer := newInstrumentation(events)

	oldOwner := newCommitment(make(chan struct{}, 1), voters(1), 1)
	oldOwner.instrumentation = producer
	oldOwner.term = 9
	oldOwner.leadershipEpoch = 3

	newOwner := newCommitment(make(chan struct{}, 1), voters(1), 1)
	newOwner.instrumentation = producer
	newOwner.term = 10
	newOwner.leadershipEpoch = 4

	// A delayed replication response from the old owner may arrive after the
	// new leader epoch exists. Each event must retain its owner's paired term,
	// epoch, and independent sequence rather than reading mutable global state.
	producer.leadershipEpoch.Store(4)
	oldOwner.match("s1", 2)
	newOwner.match("s1", 3)

	oldEvent := <-events
	newEvent := <-events
	if oldEvent.Term != 9 || oldEvent.LeadershipEpoch != 3 || oldEvent.Sequence != 1 {
		t.Fatalf("old commitment identity = %#v, want term 9 epoch 3 sequence 1", oldEvent)
	}
	if newEvent.Term != 10 || newEvent.LeadershipEpoch != 4 || newEvent.Sequence != 1 {
		t.Fatalf("new commitment identity = %#v, want term 10 epoch 4 sequence 1", newEvent)
	}
}

func TestInstrumentationLocalCommitRecordsOriginAndRange(t *testing.T) {
	events := make(chan InstrumentationEvent, 1)
	runtime := &Raft{
		localID:         "node-2",
		instrumentation: newInstrumentation(events),
	}
	runtime.raftState.setCurrentTerm(4)
	runtime.instrumentation.leadershipEpoch.Store(2)

	runtime.advanceCommitIndex(11, InstrumentationOriginLive)

	if runtime.getCommitIndex() != 11 {
		t.Fatalf("commit index = %d, want 11", runtime.getCommitIndex())
	}
	event := <-events
	if event.Type != InstrumentationLocalCommitAdvanced || event.Origin != InstrumentationOriginLive {
		t.Fatalf("event = %#v, want live local commit", event)
	}
	if event.OldIndex != 0 || event.NewIndex != 11 {
		t.Fatalf("commit metadata = %#v, want range 0..11", event)
	}
	if event.TermKnown || event.LeadershipEpochKnown {
		t.Fatalf("follower local commit claims concurrently owned term/epoch: %#v", event)
	}
}

func TestInstrumentationLocalLeaderCommitDoesNotClaimConcurrentTermOrEpoch(t *testing.T) {
	events := make(chan InstrumentationEvent, 1)
	runtime := &Raft{instrumentation: newInstrumentation(events)}
	runtime.raftState.setState(Leader)
	runtime.instrumentation.leadershipEpoch.Store(2)

	runtime.advanceCommitIndex(5, InstrumentationOriginLive)

	event := <-events
	if event.LeadershipEpochKnown || event.TermKnown {
		t.Fatalf("local commit claimed concurrently owned term/epoch: %#v", event)
	}
}

func TestInstrumentationNeverWaitsForConsumer(t *testing.T) {
	events := make(chan InstrumentationEvent, 1)
	events <- InstrumentationEvent{}
	instrumentation := newInstrumentation(events)

	completed := make(chan struct{})
	go func() {
		instrumentation.emit(InstrumentationEvent{
			Type:   InstrumentationRoleChanged,
			Stream: InstrumentationStreamRaftState,
		})
		close(completed)
	}()

	select {
	case <-completed:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("instrumentation waited for a full consumer channel")
	}

	if instrumentation.dropped.Load() != 1 {
		t.Fatalf("dropped events = %d, want 1", instrumentation.dropped.Load())
	}
	if instrumentation.stateSequence.Load() != 1 {
		t.Fatalf("reserved sequence = %d, want 1", instrumentation.stateSequence.Load())
	}
}

func TestInstrumentationConcurrentStateHooksUseIndependentOneEventStreams(t *testing.T) {
	const producers = 32
	events := make(chan InstrumentationEvent, producers)
	instrumentation := newInstrumentation(events)
	start := make(chan struct{})

	var wait sync.WaitGroup
	wait.Add(producers)
	for index := range producers {
		go func() {
			defer wait.Done()
			<-start
			instrumentation.emit(InstrumentationEvent{
				Type:   InstrumentationRoleChanged,
				Stream: InstrumentationStreamRaftState,
				Role:   RaftState(index % 4),
			})
		}()
	}
	close(start)
	wait.Wait()

	instances := make(map[uint64]struct{}, producers)
	for range producers {
		event := <-events
		if event.Sequence != 1 {
			t.Fatalf("concurrent event sequence = %d, want one-event stream sequence 1", event.Sequence)
		}
		if _, duplicate := instances[event.StreamInstance]; duplicate {
			t.Fatalf("duplicate concurrent stream instance %d", event.StreamInstance)
		}
		instances[event.StreamInstance] = struct{}{}
	}
}

func TestInstrumentationStateTransitionsAndBaseline(t *testing.T) {
	events := make(chan InstrumentationEvent, 16)
	store := NewInmemStore()
	runtime := &Raft{
		localID:         "node-1",
		stable:          store,
		instrumentation: newInstrumentation(events),
	}
	runtime.instrumentation.nodeID = runtime.localID
	runtime.instrumentation.leadershipEpoch.Store(7)

	runtime.emitInstrumentationBaseline()
	runtime.setCurrentTerm(4)
	runtime.setState(Leader)
	runtime.setLeader("127.0.0.1:9001", "node-1")
	runtime.setState(Follower)

	var got []InstrumentationEvent
	for len(events) > 0 {
		got = append(got, <-events)
	}

	if len(got) != 9 {
		t.Fatalf("event count = %d, want 9: %#v", len(got), got)
	}
	for index, event := range got {
		if event.Stream != InstrumentationStreamRaftState || event.Sequence != 1 ||
			event.StreamInstance != uint64(index+1) {
			t.Fatalf("event %d stream identity = %q/%d/%d", index, event.Stream, event.StreamInstance, event.Sequence)
		}
	}
	for index := 0; index < 4; index++ {
		if !got[index].Baseline {
			t.Fatalf("initial event %d is not a baseline: %#v", index, got[index])
		}
	}
	if got[4].Type != InstrumentationTermChanged || got[4].OldTermKnown || got[4].Term != 4 || !got[4].TermKnown {
		t.Fatalf("term transition = %#v", got[4])
	}
	if got[5].Type != InstrumentationRoleChanged || got[5].Role != Leader ||
		!got[5].LeadershipEpochKnown || got[5].LeadershipEpoch != 8 {
		t.Fatalf("leader role transition = %#v", got[5])
	}
	if got[6].Type != InstrumentationLeaderChanged || !got[6].LeaderKnown || got[6].LeaderID != "node-1" {
		t.Fatalf("known leader transition = %#v", got[6])
	}
	if got[7].Type != InstrumentationLeaderChanged || got[7].LeaderKnown {
		t.Fatalf("lost leader transition = %#v", got[7])
	}
	if got[8].Type != InstrumentationRoleChanged || got[8].Role != Follower || got[8].LeadershipEpochKnown {
		t.Fatalf("follower role transition = %#v", got[8])
	}
}

func TestInstrumentationEntryMetadataUsesProcessedLog(t *testing.T) {
	events := make(chan InstrumentationEvent, 4)
	store := NewInmemStore()
	logs := []*Log{
		{Index: 1, Term: 2, Type: LogNoop},
		{Index: 2, Term: 2, Type: LogCommand, Data: []byte("command")},
	}
	if err := store.StoreLogs(logs); err != nil {
		t.Fatalf("store logs: %v", err)
	}

	runtime := &Raft{
		protocolVersion: 3,
		logs:            store,
		fsmMutateCh:     make(chan interface{}, 1),
		shutdownCh:      make(chan struct{}),
		instrumentation: newInstrumentation(events),
	}
	runtime.conf.Store(Config{MaxAppendEntries: 64})
	runtime.processLogs(2, nil, InstrumentationOriginRecovery)

	first := <-events
	second := <-events
	if first.Type != InstrumentationEntryMetadata || first.EntryIndex != 1 ||
		first.EntryTerm != 2 || first.EntryType != LogNoop || first.Origin != InstrumentationOriginRecovery {
		t.Fatalf("no-op metadata = %#v", first)
	}
	if second.EntryIndex != 2 || second.EntryTerm != 2 || second.EntryType != LogCommand {
		t.Fatalf("command metadata = %#v", second)
	}
	batch := (<-runtime.fsmMutateCh).([]*commitTuple)
	if len(batch) != 1 || batch[0].log.InstrumentationOrigin() != InstrumentationOriginRecovery {
		t.Fatalf("FSM application origin = %#v, want one recovery command", batch)
	}
	if logs[0].InstrumentationOrigin() != "" || logs[1].InstrumentationOrigin() != "" {
		t.Fatalf("stored logs gained ephemeral origins: %#v", logs)
	}

	appendedAt := time.Unix(1_764_365_000, 123)
	future := &logFuture{log: Log{
		Index:      3,
		Term:       2,
		Type:       LogCommand,
		Data:       []byte("future command"),
		Extensions: []byte("future extension"),
		AppendedAt: appendedAt,
	}}
	if err := store.StoreLog(&future.log); err != nil {
		t.Fatalf("store future log: %v", err)
	}
	runtime.processLogs(3, map[uint64]*logFuture{3: future}, InstrumentationOriginLive)
	third := <-events
	if third.EntryIndex != 3 || third.Origin != InstrumentationOriginLive {
		t.Fatalf("future metadata = %#v", third)
	}
	futureBatch := (<-runtime.fsmMutateCh).([]*commitTuple)
	if len(futureBatch) != 1 || futureBatch[0].future != future {
		t.Fatalf("future FSM batch = %#v, want original future", futureBatch)
	}
	fsmLog := futureBatch[0].log
	if fsmLog == &future.log {
		t.Fatal("FSM log aliases the future and stored log")
	}
	if fsmLog.InstrumentationOrigin() != InstrumentationOriginLive || future.log.InstrumentationOrigin() != "" {
		t.Fatalf("FSM/future origins = %q/%q, want live/empty", fsmLog.InstrumentationOrigin(), future.log.InstrumentationOrigin())
	}
	if fsmLog.Index != future.log.Index || fsmLog.Term != future.log.Term || fsmLog.Type != future.log.Type ||
		!bytes.Equal(fsmLog.Data, future.log.Data) || !bytes.Equal(fsmLog.Extensions, future.log.Extensions) ||
		!fsmLog.AppendedAt.Equal(future.log.AppendedAt) {
		t.Fatalf("FSM-local copy changed replicated fields: got %#v, want %#v", fsmLog, future.log)
	}

	runtime.emitEntryMetadata(&Log{Index: 7, Term: 3, Type: LogNoop}, InstrumentationOriginLive)
	runtime.emitEntryMetadata(&Log{Index: 7, Term: 4, Type: LogCommand}, InstrumentationOriginLive)
	conflictingFirst := <-events
	conflictingSecond := <-events
	if conflictingFirst.EntryIndex != conflictingSecond.EntryIndex ||
		conflictingFirst.EntryTerm == conflictingSecond.EntryTerm ||
		conflictingFirst.EntryType == conflictingSecond.EntryType {
		t.Fatalf("conflicting suffix metadata was conflated: %#v / %#v", conflictingFirst, conflictingSecond)
	}
}
func TestInstrumentationOriginIsNotPersisted(t *testing.T) {
	want := &Log{
		Index:                 7,
		Term:                  3,
		Type:                  LogCommand,
		Data:                  []byte("command"),
		Extensions:            []byte("extension"),
		instrumentationOrigin: InstrumentationOriginRecovery,
	}

	encoded, err := encodeMsgPack(want)
	if err != nil {
		t.Fatalf("encode log: %v", err)
	}
	if bytes.Contains(encoded.Bytes(), []byte("recovery")) {
		t.Fatalf("ephemeral instrumentation origin was encoded: %x", encoded.Bytes())
	}

	var got Log
	if err := decodeMsgPack(encoded.Bytes(), &got); err != nil {
		t.Fatalf("decode log: %v", err)
	}
	if got.InstrumentationOrigin() != "" {
		t.Fatalf("decoded instrumentation origin = %q, want empty", got.InstrumentationOrigin())
	}
	if got.Index != want.Index || got.Term != want.Term || got.Type != want.Type ||
		!bytes.Equal(got.Data, want.Data) || !bytes.Equal(got.Extensions, want.Extensions) {
		t.Fatalf("persisted log changed: got %#v, want %#v", got, want)
	}
}

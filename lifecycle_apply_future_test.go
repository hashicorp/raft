// Copyright IBM Corp. 2013, 2025
// SPDX-License-Identifier: MPL-2.0

package raft

import (
	"errors"
	"io"
	"testing"
	"time"
)

// These regressions cover only the public Apply/ApplyLog future lifecycle.
// They deliberately avoid the Raft protocol loops: shutdown may race with a
// later FSM response, but the first result observed through Error must remain
// stable and every admitted Apply future must become waitable on shutdown.
func TestApplyLogFutureCompletesOnShutdown(t *testing.T) {
	t.Parallel()

	runtime := &Raft{
		applyCh:    make(chan *logFuture, 1),
		shutdownCh: make(chan struct{}),
	}

	future := runtime.ApplyLog(Log{Data: []byte("command")}, 0)
	accepted := <-runtime.applyCh
	if accepted != future {
		t.Fatal("ApplyLog returned a future different from the admitted request")
	}

	close(runtime.shutdownCh)

	result := make(chan error, 1)
	go func() { result <- future.Error() }()

	var err error
	select {
	case err = <-result:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("ApplyLog future did not complete after shutdown")
	}
	if !errors.Is(err, ErrRaftShutdown) {
		t.Fatalf("Error() = %v, want %v", err, ErrRaftShutdown)
	}
}

func TestDeferErrorPreservesSuccessfulResultAcrossShutdown(t *testing.T) {
	t.Parallel()

	shutdownCh := make(chan struct{})
	future := deferError{ShutdownCh: shutdownCh}
	future.init()
	future.respond(nil)
	close(shutdownCh)

	if err := future.Error(); err != nil {
		t.Fatalf("first Error() = %v, want nil", err)
	}
	if err := future.Error(); err != nil {
		t.Fatalf("second Error() = %v, want stable nil", err)
	}
}

func TestDeferErrorPreservesShutdownResultAfterLateCompletion(t *testing.T) {
	t.Parallel()

	shutdownCh := make(chan struct{})
	future := deferError{ShutdownCh: shutdownCh}
	future.init()
	close(shutdownCh)

	if err := future.Error(); !errors.Is(err, ErrRaftShutdown) {
		t.Fatalf("first Error() = %v, want %v", err, ErrRaftShutdown)
	}

	// A committed command may still be applied after its caller has observed
	// shutdown. That late response must not turn the earlier unknown outcome
	// into a success acknowledgement.
	future.respond(nil)
	if err := future.Error(); !errors.Is(err, ErrRaftShutdown) {
		t.Fatalf("second Error() = %v, want stable %v", err, ErrRaftShutdown)
	}
}

func TestDeferErrorCompletionShutdownRaceHasStableFirstResult(t *testing.T) {
	t.Parallel()

	for range 1_000 {
		shutdownCh := make(chan struct{})
		future := deferError{ShutdownCh: shutdownCh}
		future.init()
		start := make(chan struct{})
		completed := make(chan struct{})

		go func() {
			<-start
			future.respond(nil)
			close(completed)
		}()

		close(start)
		close(shutdownCh)
		first := future.Error()
		<-completed
		second := future.Error()

		if !errors.Is(first, second) {
			t.Fatalf("Error result changed from %v to %v", first, second)
		}
		if first != nil && !errors.Is(first, ErrRaftShutdown) {
			t.Fatalf("Error() = %v, want nil or %v", first, ErrRaftShutdown)
		}
	}
}

func TestQueuedCommittedApplyFutureCompletesWhileFSMIsDelayed(t *testing.T) {
	t.Parallel()

	applyStarted := make(chan struct{}, 1)
	releaseApply := make(chan struct{})
	runtime := &Raft{
		applyCh:       make(chan *logFuture, 2),
		fsm:           delayedFSM{started: applyStarted, release: releaseApply},
		fsmMutateCh:   make(chan interface{}, 128),
		fsmSnapshotCh: make(chan *reqSnapshotFuture),
		shutdownCh:    make(chan struct{}),
	}

	first := runtime.Apply([]byte("first"), 0)
	firstLog := <-runtime.applyCh
	if firstLog != first {
		t.Fatal("first Apply returned a future different from the admitted request")
	}
	firstLog.log.Index = 1
	second := runtime.Apply([]byte("second"), 0)
	secondLog := <-runtime.applyCh
	secondLog.log.Index = 2

	runDone := make(chan struct{})
	go func() {
		runtime.runFSM()
		close(runDone)
	}()

	runtime.fsmMutateCh <- []*commitTuple{{log: &firstLog.log, future: firstLog}}
	select {
	case <-applyStarted:
	case <-time.After(time.Second):
		t.Fatal("first committed command did not reach delayed FSM")
	}

	// The second committed batch is now buffered behind the delayed apply, the
	// exact state that previously left its future blocked after shutdown.
	runtime.fsmMutateCh <- []*commitTuple{{log: &secondLog.log, future: secondLog}}
	close(runtime.shutdownCh)

	result := make(chan error, 1)
	go func() { result <- second.Error() }()
	select {
	case err := <-result:
		if !errors.Is(err, ErrRaftShutdown) {
			t.Fatalf("queued future Error() = %v, want %v", err, ErrRaftShutdown)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("queued committed Apply future did not complete on shutdown")
	}

	close(releaseApply)
	select {
	case <-runDone:
	case <-time.After(time.Second):
		t.Fatal("FSM goroutine did not stop after delayed apply was released")
	}

	if err := second.Error(); !errors.Is(err, ErrRaftShutdown) {
		t.Fatalf("queued future changed result after FSM exit: %v", err)
	}
}

type delayedFSM struct {
	started chan<- struct{}
	release <-chan struct{}
}

func (fsm delayedFSM) Apply(*Log) interface{} {
	select {
	case fsm.started <- struct{}{}:
	default:
	}
	<-fsm.release

	return nil
}

func (delayedFSM) Snapshot() (FSMSnapshot, error) {
	return nil, nil
}

func (delayedFSM) Restore(io.ReadCloser) error {
	return nil
}

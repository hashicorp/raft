// Copyright IBM Corp. 2013, 2026
// SPDX-License-Identifier: MPL-2.0

package raft

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/hashicorp/go-hclog"
	"github.com/stretchr/testify/require"
)

// Snapshot metadata replaces an absent boundary row, never an arbitrary
// storage failure or an existing row. Keep a divergent uncommitted suffix to
// exercise the path that getLastEntry cannot validate from its latest entry.
func TestSnapshotBoundaryRegression(t *testing.T) {
	storageFailure := errors.New("injected storage read failure")
	cases := map[string]struct {
		boundaryTerm  uint64
		readError     error
		previousIndex uint64
		previousTerm  uint64
		success       bool
	}{
		"missing_boundary":            {readError: ErrLogNotFound, previousIndex: 12, previousTerm: 3, success: true},
		"wrapped_missing_boundary":    {readError: fmt.Errorf("wrapped: %w", ErrLogNotFound), previousIndex: 12, previousTerm: 3, success: true},
		"matching_stored_boundary":    {boundaryTerm: 3, previousIndex: 12, previousTerm: 3, success: true},
		"mismatching_snapshot_term":   {readError: ErrLogNotFound, previousIndex: 12, previousTerm: 4},
		"mismatching_stored_boundary": {boundaryTerm: 2, previousIndex: 12, previousTerm: 3},
		"missing_before_boundary":     {readError: ErrLogNotFound, previousIndex: 11, previousTerm: 3},
		"storage_error_at_boundary":   {readError: storageFailure, previousIndex: 12, previousTerm: 3},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := NewInmemStore()
			if tc.boundaryTerm > 0 {
				require.NoError(t, store.StoreLog(&Log{Index: 12, Term: tc.boundaryTerm, Type: LogNoop}))
			}
			require.NoError(t, store.StoreLog(&Log{Index: 13, Term: 3, Type: LogNoop}))
			// Inject only the predecessor read; all writes use the real store.
			logs := &snapshotBoundaryLogStore{
				InmemStore: store, index: tc.previousIndex, err: tc.readError,
			}
			addr, trans := NewInmemTransport("follower")
			defer trans.Close()
			var diagnostics bytes.Buffer
			r := &Raft{logs: logs, stable: store, trans: trans, localAddr: addr, logger: hclog.New(&hclog.LoggerOptions{Output: &diagnostics})}
			cfg := DefaultConfig()
			cfg.LocalID = "follower"
			r.conf.Store(*cfg)
			r.raftState.setState(Follower)
			r.raftState.setCurrentTerm(4)
			r.setLastSnapshot(12, 3)
			r.setLastLog(13, 3)
			r.setCommitIndex(12)
			r.setLastApplied(12)
			replies := make(chan RPCResponse, 1)
			r.appendEntries(RPC{RespChan: replies}, &AppendEntriesRequest{
				RPCHeader: RPCHeader{ID: []byte("leader"), Addr: []byte("leader")}, Term: 4,
				PrevLogEntry: tc.previousIndex, PrevLogTerm: tc.previousTerm, LeaderCommitIndex: 12,
				Entries: []*Log{{Index: 13, Term: 4, Type: LogNoop}},
			})
			reply := <-replies
			require.NoError(t, reply.Error)
			require.Equal(t, tc.success, reply.Response.(*AppendEntriesResponse).Success)
			var suffix Log
			require.NoError(t, store.GetLog(13, &suffix))
			expectedTerm := uint64(3)
			if tc.success {
				expectedTerm = 4
			}
			require.Equal(t, expectedTerm, suffix.Term)
			require.Equal(t, uint64(12), r.getCommitIndex())
			if errors.Is(tc.readError, storageFailure) {
				require.Contains(t, diagnostics.String(), storageFailure.Error())
			}
		})
	}
}

// snapshotBoundaryLogStore preserves real storage behavior except for the
// selected read error, including errors wrapping ErrLogNotFound.
type snapshotBoundaryLogStore struct {
	*InmemStore
	index uint64
	err   error
}

func (s *snapshotBoundaryLogStore) GetLog(index uint64, entry *Log) error {
	if index == s.index && s.err != nil {
		return s.err
	}
	return s.InmemStore.GetLog(index, entry)
}

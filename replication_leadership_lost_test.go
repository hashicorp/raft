// Copyright IBM Corp. 2013, 2026
// SPDX-License-Identifier: MPL-2.0

package raft

import "testing"

// TestSetupAppendEntriesRejectsLostLeadership makes sure a replication request
// that was built from log reads is dropped when the server is no longer the
// leader in the term the request was built for. Otherwise the request can mix
// entries from the old log with entries written by a newer leader.
func TestSetupAppendEntriesRejectsLostLeadership(t *testing.T) {
	conf := inmemConfig(t)
	c := MakeCluster(1, t, conf)
	defer c.Close()

	leader := c.Leader()
	s := &followerReplication{currentTerm: leader.CurrentTerm()}
	req := new(AppendEntriesRequest)

	if err := leader.setupAppendEntries(s, req, 1, 0); err != nil {
		t.Fatalf("setupAppendEntries on the leader returned %v", err)
	}
	if req.Term != s.currentTerm {
		t.Fatalf("expected term %d, got %d", s.currentTerm, req.Term)
	}

	// A request built for a term the server no longer holds must not be sent.
	stale := &followerReplication{currentTerm: leader.CurrentTerm() + 1}
	if err := leader.setupAppendEntries(stale, new(AppendEntriesRequest), 1, 0); err != ErrLeadershipLost {
		t.Fatalf("expected %v for a stale term, got %v", ErrLeadershipLost, err)
	}

	// A server that is not a leader must not build a request at all, even in
	// the term it holds.
	c2 := MakeClusterNoBootstrap(1, t, inmemConfig(t))
	defer c2.Close()
	follower := c2.rafts[0]
	sameTerm := &followerReplication{currentTerm: follower.CurrentTerm()}
	if err := follower.setupAppendEntries(sameTerm, new(AppendEntriesRequest), 1, 0); err != ErrLeadershipLost {
		t.Fatalf("expected %v for a follower, got %v", ErrLeadershipLost, err)
	}
}

// Copyright IBM Corp. 2013, 2025
// SPDX-License-Identifier: MPL-2.0

package raft

import (
	"sync/atomic"
	"testing"
)

func TestUpdateLastAppendedConcurrentPeerUpdate(t *testing.T) {
	t.Parallel()

	peer := Server{Suffrage: Voter, ID: "follower", Address: "old-address"}
	c := newCommitment(make(chan struct{}, 1), Configuration{Servers: []Server{peer}}, 1)
	s := &followerReplication{peer: peer, commitment: c}

	const iterations = 1000
	start := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-start
		for i := 0; i < iterations; i++ {
			updated := peer
			if i%2 == 0 {
				updated.Address = "new-address"
			}
			// Address updates replace the entire Server in startStopReplication.
			s.peerLock.Lock()
			s.peer = updated
			s.peerLock.Unlock()
		}
	}()

	close(start)
	for index := uint64(1); index <= iterations; index++ {
		updateLastAppended(s, &AppendEntriesRequest{Entries: []*Log{{Index: index}}})
	}
	<-done

	if got := atomic.LoadUint64(&s.nextIndex); got != iterations+1 {
		t.Fatalf("next index: got %d, want %d", got, iterations+1)
	}
	if got := c.getCommitIndex(); got != iterations {
		t.Fatalf("commit index: got %d, want %d", got, iterations)
	}
}

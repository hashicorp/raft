package raft

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A candidate that gets a snapshot from the leader of its own term has to become a
// follower. Otherwise it remembers that leader for good, and refuses to vote for others.
func TestRaft_InstallSnapshot_CandidateStepsDown(t *testing.T) {
	servers := Configuration{Servers: []Server{
		{ID: "leader", Address: "leader"},
		{ID: "behind", Address: "behind"},
		{ID: "current", Address: "current"},
	}}
	start := func(id ServerID, commands ...*Log) (*Raft, *InmemTransport) {
		conf := inmemConfig(t)
		conf.LocalID = id
		store, snaps := NewInmemStore(), NewInmemSnapshotStore()
		_, trans := NewInmemTransport(ServerAddress(id))
		require.NoError(t, BootstrapCluster(conf, store, store, snaps, trans, servers))
		require.NoError(t, store.StoreLogs(commands))
		r, err := NewRaft(conf, &MockFSM{}, store, store, snaps, trans)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, r.Shutdown().Error()) })
		return r, trans
	}

	// This server hears from nobody, so it starts an election.
	behind, behindTrans := start("behind")
	require.Eventually(t, func() bool { return behind.State() == Candidate },
		5*time.Second, time.Millisecond)

	// The leader of the same term sends it a snapshot, and is gone after that.
	_, leaderTrans := NewInmemTransport("leader")
	leaderTrans.Connect("behind", behindTrans)
	data := []byte{0x90} // MockFSM without any data
	req := &InstallSnapshotRequest{
		RPCHeader:          RPCHeader{ProtocolVersion: ProtocolVersionMax, ID: []byte("leader"), Addr: []byte("leader")},
		SnapshotVersion:    SnapshotVersionMax,
		Term:               1,
		LastLogIndex:       2,
		LastLogTerm:        1,
		Configuration:      EncodeConfiguration(servers),
		ConfigurationIndex: 1,
		Size:               int64(len(data)),
	}
	var resp InstallSnapshotResponse
	require.NoError(t, leaderTrans.InstallSnapshot("behind", "behind", req, &resp, bytes.NewReader(data)))
	require.True(t, resp.Success)

	// Two of three servers run. Only this one can win, because its log is longer.
	current, currentTrans := start("current",
		&Log{Index: 2, Term: 1, Type: LogCommand}, &Log{Index: 3, Term: 1, Type: LogCommand})
	behindTrans.Connect("current", currentTrans)
	currentTrans.Connect("behind", behindTrans)
	require.Eventually(t, func() bool { return current.State() == Leader },
		10*time.Second, 5*time.Millisecond, "no leader, although two of three servers run")
}

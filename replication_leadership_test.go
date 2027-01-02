package raft

import (
	"testing"

	"github.com/stretchr/testify/require"
)

type stepdownOnGetLog struct {
	LogStore
	index  uint64
	onRead func()
}

func (s *stepdownOnGetLog) GetLog(index uint64, log *Log) error {
	if index == s.index {
		s.onRead()
	}
	return s.LogStore.GetLog(index, log)
}

// A leader that steps down while an AppendEntries request is being assembled
// must not send a request mixing its old predecessor with rewritten log entries.
func TestSetupAppendEntriesDropsRequestAfterLeadershipLoss(t *testing.T) {
	conf := inmemConfig(t)
	conf.LocalID = "s1"
	store := NewInmemStore()
	snaps := NewInmemSnapshotStore()
	_, trans := NewInmemTransport("s1")

	logs := make([]*Log, 4)
	for i := range logs {
		logs[i] = &Log{Index: uint64(i + 1), Term: 2, Type: LogCommand, Data: []byte{byte(i)}}
	}
	require.NoError(t, store.StoreLogs(logs))

	r, err := NewRaft(conf, &MockFSM{}, store, store, snaps, trans)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, r.Shutdown().Error()) })

	r.setState(Leader)
	r.setCurrentTerm(2)
	r.logs = &stepdownOnGetLog{
		LogStore: store,
		index:    4,
		onRead: func() {
			r.setState(Follower)
			r.setCurrentTerm(3)
		},
	}

	s := &followerReplication{currentTerm: 2}
	req := new(AppendEntriesRequest)
	require.ErrorIs(t, r.setupAppendEntries(s, req, 2, 4), ErrLeadershipLost)
}

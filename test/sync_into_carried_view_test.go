// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package test

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// TestSyncIntoACarriedViewFromSyncedAndViewChangedNodes makes sure that a node that syncs into a view at the sequence
// of a carried proposal learns the proposal also when f+1 of the nodes that answer it are a mix of nodes that entered
// the view by the view change and a node that entered it by a sync.
// With 10 nodes f is 3 and the quorum is 7. Nothing is decided in view 0, the leader goes away, and nodes 2 to 8 carry
// the proposal into view 1, where it isn't decided either. Nodes 9 and 10 get no new view message, so they sync once
// their view change times out. Node 9 syncs first. Then nodes 3 to 6 go away, and node 10 syncs, with only nodes 2, 7
// and 8, which changed the view, and node 9, which synced, to answer it.
func TestSyncIntoACarriedViewFromSyncedAndViewChangedNodes(t *testing.T) {
	t.Parallel()
	network := NewNetwork()
	defer network.Shutdown()

	testDir := t.TempDir()

	numberOfNodes := 10
	nodes := make([]*App, 0, numberOfNodes)
	var prepared, carried sync.WaitGroup
	prepared.Add(7)
	carried.Add(7)
	var othersGone atomic.Bool
	syncedNine := make(chan struct{})
	syncedTen := make(chan bool, 1) // whether nodes 3 to 6 were gone by then
	for i := 1; i <= numberOfNodes; i++ {
		n := newNode(uint64(i), network, t.Name(), testDir, false, 0)
		n.Consensus.Config.SyncOnStart = false
		n.Consensus.Config.LeaderHeartbeatTimeout = 5 * time.Second // the others find out soon that the leader is gone
		n.Consensus.Config.RequestForwardTimeout = 5 * time.Minute  // no other view change in the test
		n.Consensus.Config.RequestComplainTimeout = 10 * time.Minute
		n.Consensus.Config.RequestAutoRemoveTimeout = 20 * time.Minute
		nodes = append(nodes, n)

		id := n.ID
		var preparedOnce, carriedOnce, syncedOnce sync.Once
		n.Consensus.Logger = n.logger.Desugar().WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
			switch {
			case strings.Contains(entry.Message, "collected 6 prepares") && id != 1 && id < 9:
				preparedOnce.Do(prepared.Done)
			case strings.Contains(entry.Message, "starts view 1 at sequence 1 with a carried proposal") && id != 1 && id < 9:
				carriedOnce.Do(carried.Done)
			case strings.Contains(entry.Message, "collected a valid state: view - 1, seq - 1, carried - true") && id == 9:
				syncedOnce.Do(func() { close(syncedNine) })
			case strings.Contains(entry.Message, "collected a valid state: view - 1, seq - 1, carried - true") && id == 10:
				syncedOnce.Do(func() { syncedTen <- othersGone.Load() })
			}
			return nil
		})).Sugar()

		// Nothing is decided in view 0, and in view 1 the commits of nodes 7 and 8 are lost, so that the view stays
		// at the sequence of the carried proposal.
		n.LoseMessages(func(msg *smartbftprotos.Message) bool {
			commit := msg.GetCommit()
			if commit == nil {
				return false
			}
			signer := commit.GetSignature().GetSigner()
			return commit.GetView() == 0 || signer == 7 || signer == 8
		})
	}
	// Nodes 9 and 10 take part in the view change, but get no proposal and no new view message, so they sync into
	// view 1 when their view change times out, node 9 first.
	for _, n := range nodes[8:] {
		n.LoseMessages(func(msg *smartbftprotos.Message) bool {
			return msg.GetPrePrepare() != nil || msg.GetPrepare() != nil || msg.GetCommit() != nil || msg.GetNewView() != nil
		})
	}
	nodes[8].Consensus.Config.ViewChangeTimeout = 5 * time.Second
	nodes[9].Consensus.Config.ViewChangeTimeout = 15 * time.Second

	startNodes(nodes, network)

	nodes[0].Submit(Request{ID: "first request", ClientID: "alice"})
	// the leader goes away once the proposal is prepared, so the others carry it into view 1
	prepared.Wait()
	nodes[0].Disconnect()
	carried.Wait()

	select {
	case <-syncedNine:
	case <-time.After(time.Minute):
		t.Fatal("node 9 did not sync into view 1 with the carried proposal")
	}
	for _, n := range nodes[2:6] {
		n.Disconnect()
	}
	othersGone.Store(true)

	select {
	case gone := <-syncedTen:
		require.True(t, gone, "node 10 synced before nodes 3 to 6 went away")
	case <-time.After(time.Minute):
		t.Fatal("node 10 did not sync into view 1 with the carried proposal")
	}
	require.Eventually(t, func() bool { return nodes[9].Consensus.GetLeaderID() == 2 }, time.Minute, 100*time.Millisecond,
		"node 10 is not in view 1")

	// Node 10 saved the pre-prepare of the carried proposal in view 1, which is the record of the view, so after a
	// restart without a sync it is in view 1 again, in the middle of the carried proposal, and sends its prepare again.
	preparedAgain := make(chan struct{})
	var preparedAgainOnce sync.Once
	nodes[9].MutateSend(2, func(_ uint64, msg *smartbftprotos.Message) {
		if prepare := msg.GetPrepare(); prepare != nil && prepare.GetView() == 1 && prepare.GetSeq() == 1 {
			preparedAgainOnce.Do(func() { close(preparedAgain) })
		}
	})
	nodes[9].RestartSync(false)
	require.Equal(t, uint64(2), nodes[9].Consensus.GetLeaderID(), "node 10 is not in view 1 after a restart")
	select {
	case <-preparedAgain:
	case <-time.After(time.Minute):
		t.Fatal("node 10 did not send its prepare of the carried proposal after a restart")
	}
}

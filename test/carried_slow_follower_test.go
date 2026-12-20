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

// TestCarriedProposalIsDecidedWithASlowFollower makes sure that a view that carries a proposal decides it, even if a
// follower starts the view after the others have sent it their prepares. Node 4 is down, so every quorum needs nodes
// 1, 2 and 3. The commits of view 0 are lost, so the proposal is prepared but not decided, and view 1 (leader 2)
// carries it. Node 3 starts view 1 a second after it gets the new view message, through that message or through a
// sync, so the prepares of nodes 1 and 2 for view 1 reach it while it is still changing the view.
func TestCarriedProposalIsDecidedWithASlowFollower(t *testing.T) {
	t.Parallel()
	network := NewNetwork()
	defer network.Shutdown()

	testDir := t.TempDir()

	numberOfNodes := 4
	nodes := make([]*App, 0, numberOfNodes)
	leaderCarried := make(chan struct{})
	for i := 1; i <= numberOfNodes; i++ {
		n := newNode(uint64(i), network, t.Name(), testDir, false, 0)
		n.Consensus.Config.SyncOnStart = false
		n.Consensus.Config.LeaderHeartbeatTimeout = 5 * time.Second // the view changes soon after the request times out
		nodes = append(nodes, n)

		id := n.ID
		if id == 2 {
			var carriedOnce sync.Once
			n.Consensus.Logger = n.logger.Desugar().WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
				if strings.Contains(entry.Message, "starts view 1 at sequence 1 with a carried proposal") {
					carriedOnce.Do(func() { close(leaderCarried) })
				}
				return nil
			})).Sugar()
		}

		var delayedNewView atomic.Bool
		n.LoseMessages(func(msg *smartbftprotos.Message) bool {
			if msg.GetCommit() != nil && msg.GetCommit().GetView() == 0 {
				return true // the proposal of view 0 is prepared but not decided
			}
			if id != 3 || msg.GetNewView() == nil || !delayedNewView.CompareAndSwap(false, true) {
				return false
			}
			// node 3 gets the new view message of view 1 from its leader, node 2, now, and handles it later. The
			// heartbeats of view 1 that follow it make node 3 sync into view 1, so the sync is held until then too.
			release := make(chan struct{})
			n.DelaySync(release)
			c := n.Consensus
			go func() {
				time.Sleep(time.Second)
				close(release)
				c.HandleMessage(2, msg)
			}()
			return true
		})
	}
	nodes[3].Disconnect() // node 4 is down
	startNodes(nodes, network)

	// the request times out, the nodes complain, and view 1 carries the proposal
	nodes[0].Submit(Request{ID: "1", ClientID: "alice"})
	select {
	case <-leaderCarried:
	case <-time.After(time.Minute):
		t.Fatal("node 2 did not start view 1 with a carried proposal")
	}

	for _, n := range nodes[:3] {
		delivered(t, n)
		n.lock.Lock()
		commitView := n.lastDecision.CommitView
		n.lock.Unlock()
		require.NotNil(t, commitView, "node %d delivered a decision without a commit view", n.ID)
		require.Equal(t, uint64(1), *commitView, "node %d decided the carried proposal in another view than the one that carried it", n.ID)
	}
}

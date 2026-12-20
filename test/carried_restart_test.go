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

// TestRestartDecidedCarriedProposalKeepsVote makes sure that a node that decided a proposal in the view it was proposed
// in, and votes for it in the next view, where the others carry it, still votes for it there after a restart.
// Node 3 decides sequence 1 in view 0, and nodes 1, 2 and 4 don't. The view data of node 3 doesn't reach node 2, the
// next leader, so all four carry the proposal into view 1. The commits of node 4 in view 1 don't reach nodes 1 and 2, so
// they need the commit of node 3, which doesn't reach them before node 3 restarts.
func TestRestartDecidedCarriedProposalKeepsVote(t *testing.T) {
	t.Parallel()
	network := NewNetwork()
	defer network.Shutdown()

	testDir := t.TempDir()

	numberOfNodes := 4
	nodes := make([]*App, 0, numberOfNodes)
	var carried sync.WaitGroup
	carried.Add(3)                  // nodes 1, 2 and 4 start view 1 with the carried proposal
	prepared := make(chan struct{}) // node 3 prepares the carried proposal in view 1
	var preparedOnce sync.Once
	var inView1, restarted atomic.Bool

	for i := 1; i <= numberOfNodes; i++ {
		n := newNode(uint64(i), network, t.Name(), testDir, false, 0)
		n.Consensus.Config.SyncOnStart = false
		n.Consensus.Config.LeaderHeartbeatTimeout = 5 * time.Second
		// A node that starts view 1 after the others may lose their prepares for the carried proposal, and then
		// complains alone. It catches up with a sync once its view change times out, well before the test does.
		n.Consensus.Config.ViewChangeTimeout = 10 * time.Second
		nodes = append(nodes, n)

		id := n.ID
		var carriedOnce sync.Once
		n.Consensus.Logger = n.logger.Desugar().WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
			switch {
			case strings.Contains(entry.Message, "starts view 1 at sequence 1 with a carried proposal"):
				if id == 3 {
					inView1.Store(true)
				} else {
					carriedOnce.Do(carried.Done)
				}
			case strings.Contains(entry.Message, "Processed prepares for proposal with seq 1") && id == 3 && inView1.Load():
				preparedOnce.Do(func() { close(prepared) })
			}
			return nil
		})).Sugar()

		n.LoseMessages(func(msg *smartbftprotos.Message) bool {
			commit := msg.GetCommit()
			switch {
			case commit == nil:
				return false
			case id == 3:
				return commit.GetView() == 1 // node 3 decides in view 0, but not again in view 1
			case commit.GetView() == 0:
				return true // the others don't decide in view 0
			case commit.GetSignature().GetSigner() == 4:
				return true // nodes 1 and 2 need the commit of node 3 in view 1
			default:
				return commit.GetSignature().GetSigner() == 3 && !restarted.Load()
			}
		})
	}

	nodes[2].DisconnectFrom(2) // the view data of node 3 doesn't reach the next leader
	startNodes(nodes, network)

	nodes[0].Submit(Request{ID: "1", ClientID: "alice"})
	decidedInView0 := delivered(t, nodes[2])

	allCarried := make(chan struct{})
	go func() {
		carried.Wait()
		close(allCarried)
	}()
	waitForSignal(t, allCarried, "nodes 1, 2 and 4 to start view 1 with the carried proposal")
	waitForSignal(t, prepared, "node 3 to prepare the carried proposal in view 1")

	nodes[2].ConnectTo(2)

	restarted.Store(true)
	nodes[2].RestartSync(false)

	for _, n := range []*App{nodes[0], nodes[1]} {
		require.Equal(t, decidedInView0, delivered(t, n), "node %d decided another proposal than node 3 decided in view 0", n.ID)
	}
}

// TestRestartAfterDecidingTheCarriedProposal makes sure that a node that decided a carried proposal in the view it was
// carried into, and restarts at its sequence again, since its write ahead log is the same as that of a node that votes
// for it there after deciding it earlier, catches up with the others and votes for the next request in that view.
// No node decides in view 0, so all of them carry the proposal into view 1 and decide it there. Then a node restarts,
// and node 4 goes away, so the others need the vote of the restarted node for the next request. A follower catches up
// with the votes the others send it again for its sequence. The leader doesn't get them, and catches up with a sync.
func TestRestartAfterDecidingTheCarriedProposal(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		description string
		restarts    int // the index of the node that restarts
		votesAgain  bool
	}{
		{description: "a follower", restarts: 0, votesAgain: true},
		{description: "the leader", restarts: 1},
	} {
		t.Run(test.description, func(t *testing.T) {
			t.Parallel()
			network := NewNetwork()
			defer network.Shutdown()

			testDir := t.TempDir()

			numberOfNodes := 4
			nodes := make([]*App, 0, numberOfNodes)
			var restarted atomic.Bool
			for i := 1; i <= numberOfNodes; i++ {
				n := newNode(uint64(i), network, t.Name(), testDir, false, 0)
				n.Consensus.Config.SyncOnStart = false
				n.Consensus.Config.LeaderHeartbeatTimeout = 5 * time.Second
				// A node that starts view 1 after the others may lose their prepares for the carried proposal, and then
				// complains alone. It catches up with a sync once its view change times out, well before the test does.
				n.Consensus.Config.ViewChangeTimeout = 10 * time.Second
				nodes = append(nodes, n)

				restarts := i-1 == test.restarts
				n.LoseMessages(func(msg *smartbftprotos.Message) bool {
					if msg.GetCommit() != nil && msg.GetCommit().GetView() == 0 {
						return true // nothing is decided in view 0
					}
					// the others don't send their votes for the carried proposal to the restarted node again
					return restarts && restarted.Load() && !test.votesAgain && proposalSequence(msg) == 1
				})
			}
			startNodes(nodes, network)

			nodes[0].Submit(Request{ID: "1", ClientID: "alice"})
			sameDecision(t, nodes)

			nodes[3].Disconnect()
			restarted.Store(true)
			nodes[test.restarts].RestartSync(false)

			nodes[1].Submit(Request{ID: "2", ClientID: "alice"})
			sameDecision(t, nodes[:3])
			for _, n := range nodes[:3] {
				require.Equal(t, uint64(2), n.Consensus.GetLeaderID(), "node %d is not in view 1", n.ID)
			}
		})
	}
}

// proposalSequence returns the sequence of a prepare or a commit, or 0 for other messages.
func proposalSequence(msg *smartbftprotos.Message) uint64 {
	if prepare := msg.GetPrepare(); prepare != nil {
		return prepare.GetSeq()
	}
	return msg.GetCommit().GetSeq()
}

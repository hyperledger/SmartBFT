// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package test

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// TestCarriedProposalIsTheOneDecidedInTheEarlierView makes sure that the nodes that decide a carried proposal in the
// next view deliver the same proposal as a node that decided it in the view it was proposed in, with no faulty node.
// Node 3 gets the commits of view 0 and decides the proposal there, and the others don't. The view changes, and the
// view data of node 3 doesn't reach node 2, the next leader, so nodes 1, 2 and 4 carry the proposal into view 1 and
// decide it there, and node 3, which decided it, votes for it there too.
func TestCarriedProposalIsTheOneDecidedInTheEarlierView(t *testing.T) {
	t.Parallel()
	network := NewNetwork()
	defer network.Shutdown()

	testDir := t.TempDir()

	numberOfNodes := 4
	nodes := make([]*App, 0, numberOfNodes)
	var carried sync.WaitGroup
	carried.Add(3)
	for i := 1; i <= numberOfNodes; i++ {
		n := newNode(uint64(i), network, t.Name(), testDir, false, 0)
		n.Consensus.Config.SyncOnStart = false
		n.Consensus.Config.LeaderHeartbeatTimeout = 5 * time.Second // the view changes soon after the request times out
		// A node that starts view 1 after the others may lose their prepares for the carried proposal, and then
		// complains alone. It catches up with a sync once its view change times out, well before the test does.
		n.Consensus.Config.ViewChangeTimeout = 10 * time.Second
		nodes = append(nodes, n)

		id := n.ID
		var carriedOnce sync.Once
		n.Consensus.Logger = n.logger.Desugar().WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
			if strings.Contains(entry.Message, "starts view 1 at sequence 1 with a carried proposal") && id != 3 {
				carriedOnce.Do(carried.Done)
			}
			return nil
		})).Sugar()

		if id == 3 {
			continue
		}
		// only node 3 gets the commits of view 0
		n.LoseMessages(func(msg *smartbftprotos.Message) bool {
			return msg.GetCommit() != nil && msg.GetCommit().GetView() == 0
		})
	}
	nodes[2].DisconnectFrom(2) // the view data of node 3 doesn't reach the next leader
	startNodes(nodes, network)

	// node 3 decides the request in view 0, and the others complain once it times out, which changes the view
	nodes[0].Submit(Request{ID: "1", ClientID: "alice"})
	decidedInView0 := delivered(t, nodes[2])
	carried.Wait()
	nodes[2].ConnectTo(2)

	for _, n := range []*App{nodes[0], nodes[1], nodes[3]} {
		require.Equal(t, decidedInView0, delivered(t, n), "node %d decided another proposal than node 3", n.ID)
	}

	// all of them, also node 3, decide the next request in view 1
	nodes[1].Submit(Request{ID: "2", ClientID: "alice"})
	sameDecision(t, nodes)
}

// TestCatchUpAfterLosingThePreparesOfTheCarriedProposal makes sure that a node that loses the prepares of the others
// for a carried proposal still decides it. No node decides in view 0, so all of them carry the proposal into view 1, and
// node 1 doesn't get any prepare there. It can't prepare, so it complains alone, and the others don't join its view
// change. It catches up with a sync once its view change times out.
func TestCatchUpAfterLosingThePreparesOfTheCarriedProposal(t *testing.T) {
	t.Parallel()
	network := NewNetwork()
	defer network.Shutdown()

	testDir := t.TempDir()

	numberOfNodes := 4
	nodes := make([]*App, 0, numberOfNodes)
	for i := 1; i <= numberOfNodes; i++ {
		n := newNode(uint64(i), network, t.Name(), testDir, false, 0)
		n.Consensus.Config.SyncOnStart = false
		n.Consensus.Config.LeaderHeartbeatTimeout = 5 * time.Second
		n.Consensus.Config.ViewChangeTimeout = 10 * time.Second
		nodes = append(nodes, n)

		id := n.ID
		n.LoseMessages(func(msg *smartbftprotos.Message) bool {
			if msg.GetCommit() != nil && msg.GetCommit().GetView() == 0 {
				return true // nothing is decided in view 0
			}
			prepare := msg.GetPrepare()
			return id == 1 && prepare != nil && prepare.GetView() == 1 // node 1 doesn't prepare in view 1
		})
	}
	startNodes(nodes, network)

	nodes[0].Submit(Request{ID: "1", ClientID: "alice"})
	sameDecision(t, nodes)
}

// TestCarriedProposalOfAnEarlierVerificationSequenceIsDecided makes sure that the nodes decide a carried proposal
// after the application moved on to a later verification sequence while the proposal was in flight. The nodes prepare
// a proposal in view 0, and each of them advances its verification sequence once it prepared it, as an application
// does when it revokes something outside a decision. The commits of view 0 are lost, so nobody decides the proposal
// there, the request times out and the view changes. The nodes carry the proposal into view 1 and decide it there,
// and then decide the next request too.
func TestCarriedProposalOfAnEarlierVerificationSequenceIsDecided(t *testing.T) {
	t.Parallel()
	network := NewNetwork()
	defer network.Shutdown()

	testDir := t.TempDir()

	numberOfNodes := 4
	nodes := make([]*App, 0, numberOfNodes)
	for i := 1; i <= numberOfNodes; i++ {
		n := newNode(uint64(i), network, t.Name(), testDir, false, 0)
		n.Consensus.Config.SyncOnStart = false
		n.Consensus.Config.LeaderHeartbeatTimeout = 5 * time.Second // the view changes soon after the request times out
		n.Consensus.Config.ViewChangeTimeout = 10 * time.Second
		nodes = append(nodes, n)

		var advanceOnce sync.Once
		n.Consensus.Logger = n.logger.Desugar().WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
			if strings.Contains(entry.Message, "Processed prepares for proposal with seq 1") {
				advanceOnce.Do(func() { n.verificationSeq.Add(1) })
			}
			return nil
		})).Sugar()

		n.LoseMessages(func(msg *smartbftprotos.Message) bool {
			return msg.GetCommit() != nil && msg.GetCommit().GetView() == 0
		})
	}
	startNodes(nodes, network)

	nodes[0].Submit(Request{ID: "1", ClientID: "alice"})
	sameDecision(t, nodes)
	for _, n := range nodes {
		require.Equal(t, uint64(1), n.verificationSeq.Load(), "node %d didn't advance its verification sequence", n.ID)
	}

	nodes[1].Submit(Request{ID: "2", ClientID: "alice"})
	sameDecision(t, nodes)
}

// sameDecision makes sure that the nodes deliver the same next decision.
func sameDecision(t *testing.T, nodes []*App) {
	t.Helper()
	decision := delivered(t, nodes[0])
	for _, n := range nodes[1:] {
		require.Equal(t, decision, delivered(t, n), "node %d delivered another decision than node %d", n.ID, nodes[0].ID)
	}
}

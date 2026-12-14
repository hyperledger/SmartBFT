// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package test

import (
	"strconv"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/pkg/types"
	"github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// TestRestartAtADecisionWithoutCommitView makes sure that a cluster that is stopped and restarted at a last decision
// whose signatures don't include a view, as one decided before commit signatures covered the view, keeps deciding, with
// leader rotation. The previous commit signatures in the next proposal can't be verified, so the nodes don't verify
// them, and the leader and the followers keep the blacklist.
func TestRestartAtADecisionWithoutCommitView(t *testing.T) {
	t.Parallel()
	network := NewNetwork()
	defer network.Shutdown()

	testDir := t.TempDir()

	numberOfNodes := 4
	nodes := make([]*App, 0, numberOfNodes)
	for i := 1; i <= numberOfNodes; i++ {
		nodes = append(nodes, newNode(uint64(i), network, t.Name(), testDir, true, 1))
	}
	startNodes(nodes, network)

	submitAndDeliver(t, nodes, 1)
	upgrade(nodes)
	submitAndDeliver(t, nodes, 2) // the previous commit signatures have no view
	submitAndDeliver(t, nodes, 3) // the previous commit signatures have a view again
}

// TestSyncAfterTheUpgradeReturnsTheCommitView makes sure that a node that syncs decisions made after the upgrade gets
// their commit view, so that it doesn't take them for decisions made before it.
func TestSyncAfterTheUpgradeReturnsTheCommitView(t *testing.T) {
	t.Parallel()
	network := NewNetwork()
	defer network.Shutdown()

	testDir := t.TempDir()

	numberOfNodes := 4
	nodes := make([]*App, 0, numberOfNodes)
	for i := 1; i <= numberOfNodes; i++ {
		nodes = append(nodes, newNode(uint64(i), network, t.Name(), testDir, false, 0))
	}
	startNodes(nodes, network)

	submitAndDeliver(t, nodes, 1)
	upgrade(nodes)

	lagging := nodes[3]
	lagging.Disconnect()
	for id := 2; id <= 5; id++ {
		submitAndDeliver(t, nodes[:3], id)
	}
	lagging.Connect()

	// The others keep deciding until the lagging node syncs and catches up.
	caughtUp := false
	for id := 6; id < 100 && !caughtUp; id++ {
		submitAndDeliver(t, nodes[:3], id)
		caughtUp = waitForCatchup(id, lagging.Delivered)
	}
	require.True(t, caughtUp, "the lagging node didn't catch up")

	// Sync delivers the records before it returns the decision.
	require.Eventually(t, func() bool { return len(lagging.SyncedDecisions()) > 0 }, 10*time.Second, 10*time.Millisecond,
		"the lagging node didn't sync")
	for _, decision := range lagging.SyncedDecisions() {
		require.NotNil(t, decision.CommitView, "a synced decision has no commit view")
	}
}

// TestUpgradeWithNodesAtDifferentDecisions makes sure that a cluster that is upgraded while two of its nodes haven't
// delivered the last decision of the others keeps deciding. The signatures of that decision have no view, so the two
// can't verify it, and they sync it instead. Rotation is on, so that the leader sends the previous commit signatures,
// which the two don't verify after the sync, but the leader is the same throughout.
func TestUpgradeWithNodesAtDifferentDecisions(t *testing.T) {
	t.Parallel()
	network := NewNetwork()
	defer network.Shutdown()

	testDir := t.TempDir()

	numberOfNodes := 4
	nodes := make([]*App, 0, numberOfNodes)
	for i := 1; i <= numberOfNodes; i++ {
		nodes = append(nodes, newNode(uint64(i), network, t.Name(), testDir, true, 10))
	}
	behind := nodes[2:]
	for _, n := range behind {
		n.LoseMessages(func(msg *smartbftprotos.Message) bool {
			return msg.GetCommit().GetSeq() == 2
		})
	}
	startNodes(nodes, network)

	submitAndDeliver(t, nodes, 1)
	// Only nodes 1 and 2 get the commits of the second decision, so only they deliver it before the upgrade.
	for _, n := range nodes[:2] {
		n.Submit(Request{ID: "2", ClientID: "alice"})
	}
	second := delivered(t, nodes[0])
	require.Equal(t, second, delivered(t, nodes[1]))
	upgrade(nodes)

	for _, n := range nodes {
		n.Submit(Request{ID: "3", ClientID: "alice"})
	}
	for _, n := range behind {
		require.Equal(t, second, delivered(t, n), "node %d didn't sync the second decision", n.ID)
	}
	third := delivered(t, nodes[0])
	for _, n := range nodes[1:] {
		require.Equal(t, third, delivered(t, n))
	}
	submitAndDeliver(t, nodes, 4)

	for _, n := range behind {
		synced := n.SyncedDecisions()
		require.NotEmpty(t, synced, "node %d didn't sync", n.ID)
		for _, decision := range synced {
			md := &smartbftprotos.ViewMetadata{}
			require.NoError(t, proto.Unmarshal(decision.Proposal.Metadata, md))
			if md.GetLatestSequence() <= 2 {
				require.Nil(t, decision.CommitView, "node %d synced a decision made before the upgrade with a view", n.ID)
			} else {
				require.NotNil(t, decision.CommitView, "node %d synced a decision made after the upgrade without a view", n.ID)
			}
		}
	}
}

// submitAndDeliver submits a request to the given nodes, and makes sure that they all deliver the same record.
func submitAndDeliver(t *testing.T, nodes []*App, id int) {
	for _, n := range nodes {
		n.Submit(Request{ID: strconv.Itoa(id), ClientID: "alice"})
	}
	data := make([]*AppRecord, 0, len(nodes))
	for _, n := range nodes {
		data = append(data, <-n.Delivered)
	}
	for i := range len(nodes) - 1 {
		require.Equal(t, data[i], data[i+1])
	}
}

// upgrade stops every node and restarts it upgraded: the decisions so far, both the last one of each node and those in
// the ledger the nodes sync from, have signatures without a view.
func upgrade(nodes []*App) {
	for _, n := range nodes {
		n.Consensus.Stop()
	}
	nodes[0].Node.cb.dropCommitViews() // the nodes share the ledger
	for _, n := range nodes {
		signatures := make([]types.Signature, 0, len(n.lastDecision.Signatures))
		for _, signature := range n.lastDecision.Signatures {
			signature.Value = nil
			signatures = append(signatures, signature)
		}
		n.lastDecision.CommitView = nil
		n.lastDecision.Signatures = signatures
	}
	for _, n := range nodes {
		n.Restart()
	}
}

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
	"github.com/stretchr/testify/require"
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
	upgradeAtTheLastDecision(nodes)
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
	upgradeAtTheLastDecision(nodes)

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

// upgradeAtTheLastDecision stops every node at the same last decision and restarts it upgraded: the signatures of that
// decision have no view.
func upgradeAtTheLastDecision(nodes []*App) {
	for _, n := range nodes {
		n.Consensus.Stop()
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

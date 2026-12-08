// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package test

import (
	"strconv"
	"testing"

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

	submitAndDeliver := func(id int) {
		for _, n := range nodes {
			n.Submit(Request{ID: strconv.Itoa(id), ClientID: "alice"})
		}
		data := make([]*AppRecord, 0, numberOfNodes)
		for _, n := range nodes {
			data = append(data, <-n.Delivered)
		}
		for i := range numberOfNodes - 1 {
			require.Equal(t, data[i], data[i+1])
		}
	}
	submitAndDeliver(1)

	// Every node stops at the same last decision, and is upgraded: the signatures of that decision have no view.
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

	submitAndDeliver(2) // the previous commit signatures have no view
	submitAndDeliver(3) // the previous commit signatures have a view again
}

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

	"github.com/hyperledger/SmartBFT/pkg/types"
	"github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// TestCarriedReconfigContinuesInTheView makes sure that a reconfiguration that is carried into the next view and
// decided there leaves the nodes in that view, although the decision keeps the metadata of the view it was proposed
// in: they don't change to that view again, and decide the next request in it.
// Nothing is decided in view 0, where the reconfiguration is prepared, and the leader goes away, so nodes 2 to 4 carry
// the reconfiguration into view 1.
func TestCarriedReconfigContinuesInTheView(t *testing.T) {
	t.Parallel()
	network := NewNetwork()
	defer network.Shutdown()

	testDir := t.TempDir()

	numberOfNodes := 4
	nodes := make([]*App, 0, numberOfNodes)
	var prepared, carried sync.WaitGroup
	prepared.Add(3)
	carried.Add(3)
	var reconfigured [4]atomic.Bool
	var viewDataAfterReconfig atomic.Int32
	for i := 1; i <= numberOfNodes; i++ {
		n := newNode(uint64(i), network, t.Name(), testDir, false, 0)
		n.Consensus.Config.SyncOnStart = false
		n.Consensus.Config.ViewChangeTimeout = 10 * time.Second
		n.Consensus.Config.LeaderHeartbeatTimeout = 5 * time.Second // the others find out soon that the leader is gone
		n.Consensus.Config.RequestForwardTimeout = 25 * time.Second
		n.Consensus.Config.RequestComplainTimeout = 30 * time.Second
		nodes = append(nodes, n)

		id := n.ID
		var preparedOnce, carriedOnce sync.Once
		n.Consensus.Logger = n.logger.Desugar().WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
			switch {
			case strings.Contains(entry.Message, "collected 2 prepares") && id != 1:
				preparedOnce.Do(prepared.Done)
			case strings.Contains(entry.Message, "starts view 1 at sequence 1 with a carried proposal") && id != 1:
				carriedOnce.Do(carried.Done)
			case strings.Contains(entry.Message, "Reconfig is done"):
				reconfigured[id-1].Store(true)
			case strings.Contains(entry.Message, "sent view data msg, with next view 1,") && reconfigured[id-1].Load():
				viewDataAfterReconfig.Add(1)
			}
			return nil
		})).Sugar()

		// nothing is decided in view 0
		n.LoseMessages(func(msg *smartbftprotos.Message) bool {
			return msg.GetCommit() != nil && msg.GetCommit().GetView() == 0
		})
	}
	startNodes(nodes, network)

	newConfig := nodes[0].Consensus.Config
	newConfig.SelfID = 0
	newConfig.CollectTimeout *= 2
	nodes[0].Submit(Request{
		ClientID: "reconfig",
		ID:       "1",
		Reconfig: Reconfig{
			InLatestDecision: true,
			CurrentNodes:     nodesToInt(nodes[0].Node.Nodes()),
			CurrentConfig:    recconfigToInt(types.Reconfig{CurrentConfig: newConfig}).CurrentConfig,
		},
	})

	// the leader goes away once the reconfiguration is prepared, and the others carry it into view 1 and decide it
	prepared.Wait()
	nodes[0].Disconnect()
	carried.Wait()
	sameDecision(t, nodes[1:])
	require.Eventually(t, func() bool {
		return reconfigured[1].Load() && reconfigured[2].Load() && reconfigured[3].Load()
	}, time.Minute, 100*time.Millisecond)

	// the nodes stay in view 1 and decide the next request there
	nodes[1].Submit(Request{ID: "2", ClientID: "alice"})
	sameDecision(t, nodes[1:])
	for _, n := range nodes[1:] {
		require.Equal(t, uint64(2), n.Consensus.GetLeaderID(), "node %d is not in view 1", n.ID)
	}
	require.Zero(t, viewDataAfterReconfig.Load(), "a node changed to view 1 again after the reconfiguration")
}

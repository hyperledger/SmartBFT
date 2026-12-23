// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package test

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// TestFollowerKeepsThePrePrepareOfAViewItStartsLate makes sure that a follower that gets the new leader's pre-prepare
// before it starts the view keeps it, and votes on it once it starts the view. Node 1, the leader of view 0, is down,
// so view 1 (leader 2) needs the votes of nodes 2, 3 and 4. Node 3 handles the new view message of view 1 only after
// it handled the pre-prepare of view 1 and another message after it. The leader sends its pre-prepare only once, so if
// node 3 loses it, view 1 can't decide and the nodes decide in view 2.
func TestFollowerKeepsThePrePrepareOfAViewItStartsLate(t *testing.T) {
	t.Parallel()
	network := NewNetwork()
	defer network.Shutdown()

	testDir := t.TempDir()

	numberOfNodes := 4
	nodes := make([]*App, 0, numberOfNodes)
	for i := 1; i <= numberOfNodes; i++ {
		n := newNode(uint64(i), network, t.Name(), testDir, false, 0)
		n.Consensus.Config.SyncOnStart = false
		nodes = append(nodes, n)
	}

	node3 := nodes[2]
	// the heartbeats of view 1 would make node 3 sync into view 1, so the sync is held until it gets the new view
	// message too
	release := make(chan struct{})
	node3.DelaySync(release)
	var newView atomic.Pointer[smartbftprotos.Message]
	var gotPrePrepare atomic.Bool
	var releaseOnce sync.Once
	c := node3.Consensus
	node3.LoseMessages(func(msg *smartbftprotos.Message) bool {
		switch {
		case msg.GetNewView() != nil && newView.CompareAndSwap(nil, msg):
			return true // handled below
		case msg.GetPrePrepare().GetView() == 1:
			gotPrePrepare.Store(true)
		case gotPrePrepare.Load() && newView.Load() != nil:
			// node 3 handles its messages one at a time, so it handled the pre-prepare before this one, while
			// it was still changing the view
			releaseOnce.Do(func() {
				close(release)
				go c.HandleMessage(2, newView.Load())
			})
		}
		return false
	})

	nodes[0].Disconnect()
	startNodes(nodes, network)

	// the request times out, the nodes complain, and view 1 has no proposal to carry
	for _, n := range nodes[1:] {
		n.Submit(Request{ID: "1", ClientID: "alice"})
	}

	for _, n := range nodes[1:] {
		d := delivered(t, n)
		md := &smartbftprotos.ViewMetadata{}
		require.NoError(t, proto.Unmarshal(d.Metadata, md))
		require.Equal(t, uint64(1), md.GetLatestSequence())
		require.Equal(t, uint64(1), md.GetViewId(), "node %d delivered a proposal of another view", n.ID)
		require.Equal(t, uint64(1), commitView(t, n), "node %d decided in another view", n.ID)
	}
}

// commitView returns the view in which the given node decided its last decision.
func commitView(t *testing.T, n *App) uint64 {
	t.Helper()
	n.lock.Lock()
	defer n.lock.Unlock()
	require.NotNil(t, n.lastDecision.CommitView, "node %d delivered a decision without a commit view", n.ID)
	return *n.lastDecision.CommitView
}

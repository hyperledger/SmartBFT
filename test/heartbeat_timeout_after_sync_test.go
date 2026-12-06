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

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// TestHeartbeatTimeoutAfterSync makes sure that a heartbeat timeout of a view the controller left does not start a view
// change in the view the controller synced into. The timeout is held in the controller's log call while the node syncs
// to a later view, so the timeout passes the view check before the move and complains after it.
func TestHeartbeatTimeoutAfterSync(t *testing.T) {
	network := NewNetwork()
	defer network.Shutdown()

	testDir := t.TempDir()

	const numberOfNodes = 4
	nodes := make([]*App, 0, numberOfNodes)
	for i := 1; i <= numberOfNodes; i++ {
		nodes = append(nodes, newNode(uint64(i), network, t.Name(), testDir, false, 0))
	}

	target := nodes[1] // node 2, a follower in views 0 and 4
	// Node 1 leads both view 0 and view 4 of four nodes. The other nodes start in view 4, while the target starts in
	// view 0, so the target syncs into view 4.
	for _, n := range nodes {
		if n == target {
			continue
		}
		n.latestMD.ViewId = 4
		n.Consensus.Config.SyncOnStart = false
		n.Consensus.Config.LeaderHeartbeatTimeout = time.Hour // the leader of view 4 doesn't send heartbeats during the test
	}

	// Control the target's clocks, so that the test decides when the heartbeat times out and when the view changer
	// goes through its view change timeout.
	target.heartbeatTime = make(chan time.Time, 10)
	target.viewChangeTime = make(chan time.Time, 10)
	target.Setup()
	target.Consensus.Config.SyncOnStart = false
	target.Consensus.Config.LeaderHeartbeatTimeout = time.Second
	target.Consensus.Config.ViewChangeResendInterval = 10 * time.Millisecond
	target.Consensus.Config.ViewChangeTimeout = 100 * time.Millisecond
	target.Disconnect()

	startedView0 := make(chan struct{})
	complaining := make(chan struct{})
	releaseComplaint := make(chan struct{})
	controllerInView4 := make(chan struct{})
	informedView4 := make(chan struct{})
	startedViewChange0 := make(chan struct{})
	startedViewChange4 := make(chan struct{})
	oldViewComplaint := make(chan struct{})

	var startedView0Once, complainingOnce, controllerInView4Once, informedView4Once sync.Once
	var startedViewChange0Once, startedViewChange4Once, oldViewComplaintOnce, releaseComplaintOnce sync.Once

	target.Consensus.Logger = target.logger.Desugar().WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
		switch {
		case strings.Contains(entry.Message, "Starting view with number 0"):
			startedView0Once.Do(func() { close(startedView0) })
		case strings.Contains(entry.Message, "complaining about leader"):
			complainingOnce.Do(func() { close(complaining) })
			<-releaseComplaint
		case strings.Contains(entry.Message, "Starting view after setting decisions in view to 0"):
			controllerInView4Once.Do(func() { close(controllerInView4) })
		case strings.Contains(entry.Message, "was informed of a new view 4"):
			informedView4Once.Do(func() { close(informedView4) })
		case strings.Contains(entry.Message, "started view change, last view is 0"):
			startedViewChange0Once.Do(func() { close(startedViewChange0) })
		case strings.Contains(entry.Message, "started view change, last view is 4"):
			startedViewChange4Once.Do(func() { close(startedViewChange4) })
		case strings.Contains(entry.Message, "has a view change request with an old view 0"):
			oldViewComplaintOnce.Do(func() { close(oldViewComplaint) })
		}
		return nil
	})).Sugar()
	defer releaseComplaintOnce.Do(func() { close(releaseComplaint) })

	startNodes(nodes, network)
	waitForSignal(t, startedView0, "the target to start view 0")

	// Fire the heartbeat timeout of view 0. The controller logs the complaint after its view check and blocks in the
	// logger, which leaves the controller time to sync into view 4.
	heartbeatDeadline := time.After(10 * time.Second)
	heartbeatTicker := time.NewTicker(20 * time.Millisecond)
	defer heartbeatTicker.Stop()
	for waiting := true; waiting; {
		select {
		case <-complaining:
			waiting = false
		case <-heartbeatDeadline:
			t.Fatal("the heartbeat timeout did not expire")
		case <-heartbeatTicker.C:
			target.heartbeatTime <- time.Now().Add(2 * time.Second)
		}
	}

	// Make the target's view changer go through a view change timeout, whose sync moves the controller to view 4.
	target.viewChangeTime <- time.Now()
	target.Consensus.Complain(0, true)
	waitForSignal(t, startedViewChange0, "the target to start a view change in view 0")
	target.Connect()
	target.viewChangeTime <- time.Now().Add(time.Second)

	waitForSignal(t, controllerInView4, "the controller to set view 4")
	waitForSignal(t, informedView4, "the view changer to process view 4")
	target.Disconnect()

	releaseComplaintOnce.Do(func() { close(releaseComplaint) })

	select {
	case <-startedViewChange4:
		t.Fatal("the heartbeat timeout of view 0 started a view change in view 4")
	case <-oldViewComplaint:
		// The complaint names view 0, and the view changer is already in view 4.
	case <-time.After(10 * time.Second):
		t.Fatal("the complaint of view 0 did not reach the view changer")
	}
}

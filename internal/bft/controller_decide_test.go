// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"strings"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/pkg/api"
	"github.com/hyperledger/SmartBFT/pkg/metrics/disabled"
	"github.com/hyperledger/SmartBFT/pkg/types"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/protobuf/proto"
)

func TestControllerDecideViewBookkeeping(t *testing.T) {
	t.Run("view running", func(t *testing.T) {
		view := &View{abortChan: make(chan struct{})}
		controller := newDecidingController(t, view)

		controller.decide(newDecision(t, view))
		require.Equal(t, uint64(1), controller.getCurrentDecisionsInView())
		require.Len(t, controller.leaderToken, 1)
	})

	t.Run("view aborted", func(t *testing.T) {
		// The decision was made in the current view, so it counts in that view,
		// but the aborted view must not lead because of it.
		view := &View{abortChan: make(chan struct{})}
		controller := newDecidingController(t, view)
		view.stop()

		controller.decide(newDecision(t, view))
		require.Equal(t, uint64(1), controller.getCurrentDecisionsInView())
		require.Empty(t, controller.leaderToken)
	})

	t.Run("proposal carried from an earlier view", func(t *testing.T) {
		// The decision doesn't count in the view, so the leader doesn't rotate, and it proposes next.
		view := &View{Number: 2, LeaderID: 3, abortChan: make(chan struct{})}
		controller := newRotatingController(t, view)

		controller.decide(decisionInView(t, view, 1, 5))
		require.Equal(t, uint64(0), controller.getCurrentDecisionsInView())
		require.Equal(t, uint64(3), controller.leaderID())
		require.Len(t, controller.leaderToken, 1)
	})

	t.Run("proposal carried from an earlier view, view aborted", func(t *testing.T) {
		view := &View{Number: 2, LeaderID: 3, abortChan: make(chan struct{})}
		controller := newRotatingController(t, view)
		view.stop()

		controller.decide(decisionInView(t, view, 1, 5))
		require.Equal(t, uint64(0), controller.getCurrentDecisionsInView())
		require.Equal(t, uint64(3), controller.leaderID())
		require.Empty(t, controller.leaderToken)
	})

	t.Run("proposal of the view after a carried one", func(t *testing.T) {
		// The decision counts again, so the leader rotates after it.
		view := &View{Number: 2, LeaderID: 3, abortChan: make(chan struct{})}
		controller := newRotatingController(t, view)
		builder := &recordingProposerBuilder{}
		controller.ProposerBuilder = builder
		controller.LeaderMonitor = abortTestLeaderMonitor{}
		controller.RequestPool = &timersPool{}
		t.Cleanup(func() {
			for _, started := range builder.views {
				started.Abort()
			}
		})

		controller.decide(decisionInView(t, view, 1, 5))
		controller.decide(decisionInView(t, view, 2, 6))
		require.Equal(t, uint64(1), controller.getCurrentDecisionsInView())
		require.Equal(t, uint64(4), controller.leaderID())
		require.Equal(t, []uint64{2}, builder.started(), "the view must restart with the next leader")
		restarted := builder.views[0]
		require.Equal(t, uint64(4), restarted.LeaderID)
		require.Equal(t, uint64(7), restarted.ProposalSequence)
		require.Equal(t, uint64(1), restarted.DecisionsInView)
	})

	t.Run("proposal carried from an earlier view with a blacklist that changes the leader", func(t *testing.T) {
		// The carried proposal becomes the checkpoint, and with its blacklist node 4 leads view 2, so the view
		// restarts with node 4 as its leader, at the next sequence and with no decisions.
		view := &View{Number: 2, LeaderID: 3, abortChan: make(chan struct{})}
		controller := newRotatingController(t, view)
		controller.Deliver = applicationFunc(func(proposal types.Proposal, signatures []types.Signature) types.Reconfig {
			controller.Checkpoint.Set(proposal, signatures)
			return types.Reconfig{}
		})
		builder := &recordingProposerBuilder{}
		controller.ProposerBuilder = builder
		controller.LeaderMonitor = abortTestLeaderMonitor{}
		controller.RequestPool = &timersPool{}
		t.Cleanup(func() {
			for _, started := range builder.views {
				started.Abort()
			}
		})
		carried := decisionInView(t, view, 1, 5)
		metadata, err := proto.Marshal(&protos.ViewMetadata{ViewId: 1, LatestSequence: 5, BlackList: []uint64{3}})
		require.NoError(t, err)
		carried.proposal.Metadata = metadata

		controller.decide(carried)
		require.Equal(t, uint64(0), controller.getCurrentDecisionsInView())
		require.Equal(t, uint64(4), controller.leaderID())
		require.Len(t, builder.views, 1)
		restarted := builder.views[0]
		require.Equal(t, uint64(2), restarted.Number)
		require.Equal(t, uint64(4), restarted.LeaderID)
		require.Equal(t, uint64(6), restarted.ProposalSequence)
		require.Equal(t, uint64(0), restarted.DecisionsInView)
		require.Empty(t, controller.leaderToken)
	})

	t.Run("decision the checkpoint is past, with leader rotation", func(t *testing.T) {
		// The checkpoint is at sequence 9, the third decision of view 2, so the view restarts at 10 with four decisions.
		view := &View{Number: 2, LeaderID: 3, abortChan: make(chan struct{})}
		controller := newRotatingController(t, view)
		builder := restartsAfterTheCheckpoint(t, controller, &protos.ViewMetadata{ViewId: 2, LatestSequence: 9, DecisionsInView: 3})
		decided := decisionInView(t, view, 2, 6)
		controller.InFlight.StoreProposal(decided.proposal)

		controller.decide(decided)
		require.Nil(t, controller.InFlight.InFlightProposal(), "the stale in-flight proposal was kept")
		require.Equal(t, []uint64{2}, builder.started(), "the view must restart after the checkpoint")
		restarted := builder.views[0]
		require.Equal(t, uint64(10), restarted.ProposalSequence)
		require.Equal(t, uint64(4), restarted.DecisionsInView)
		require.Equal(t, controller.leaderID(), restarted.LeaderID)
	})

	t.Run("decision the checkpoint is past, delivered by MutuallyExclusiveDeliver", func(t *testing.T) {
		// The checkpoint is already at sequence 7, so MutuallyExclusiveDeliver syncs instead of delivering, and the sync
		// brings sequence 9, the third decision of view 2.
		view := &View{Number: 2, LeaderID: 3, abortChan: make(chan struct{})}
		controller := newRotatingController(t, view)
		controller.RequestPool = &timersPool{}
		controller.InFlight = &InFlightData{}
		builder := withRecordingBuilder(t, controller)
		var delivered int
		controller.Application = applicationFunc(func(types.Proposal, []types.Signature) types.Reconfig {
			delivered++
			return types.Reconfig{}
		})
		controller.Deliver = &MutuallyExclusiveDeliver{C: controller}
		synced, err := proto.Marshal(&protos.ViewMetadata{ViewId: 2, LatestSequence: 9, DecisionsInView: 3})
		require.NoError(t, err)
		controller.Synchronizer = &stubSynchronizer{response: types.SyncResponse{Latest: types.Decision{Proposal: types.Proposal{Metadata: synced}}}}
		checkpoint, err := proto.Marshal(&protos.ViewMetadata{ViewId: 2, LatestSequence: 7, DecisionsInView: 1})
		require.NoError(t, err)
		controller.Checkpoint.Set(types.Proposal{Metadata: checkpoint}, nil)

		controller.decide(decisionInView(t, view, 2, 6))
		require.Zero(t, delivered, "a decision behind the checkpoint was delivered")
		require.Equal(t, uint64(9), controller.latestSeq())
		require.Equal(t, []uint64{2}, builder.started(), "the view must restart after the checkpoint")
		restarted := builder.views[0]
		require.Equal(t, uint64(10), restarted.ProposalSequence)
		require.Equal(t, uint64(4), restarted.DecisionsInView)
		require.Equal(t, controller.leaderID(), restarted.LeaderID)
	})

	t.Run("decision the checkpoint is past, of a view stopped while MutuallyExclusiveDeliver syncs", func(t *testing.T) {
		// The view changer stops the view while MutuallyExclusiveDeliver syncs instead of delivering, so the view doesn't
		// restart after the decision. The next sync restarts it, with the decisions in the view up to the checkpoint.
		view := &View{Number: 2, LeaderID: 3, abortChan: make(chan struct{})}
		controller := newRotatingController(t, view)
		controller.InFlight = &InFlightData{}
		controller.Deliver = &MutuallyExclusiveDeliver{C: controller}
		synced, err := proto.Marshal(&protos.ViewMetadata{ViewId: 2, LatestSequence: 9, DecisionsInView: 3})
		require.NoError(t, err)
		response := types.SyncResponse{Latest: types.Decision{Proposal: types.Proposal{Metadata: synced}}}
		controller.Synchronizer = synchronizerFunc(func() types.SyncResponse {
			view.stop()
			return response
		})
		checkpoint, err := proto.Marshal(&protos.ViewMetadata{ViewId: 2, LatestSequence: 7, DecisionsInView: 1})
		require.NoError(t, err)
		controller.Checkpoint.Set(types.Proposal{Metadata: checkpoint}, nil)

		controller.decide(decisionInView(t, view, 2, 6))
		require.Equal(t, uint64(9), controller.latestSeq())

		controller.Comm = &stubComm{}
		controller.syncChan = make(chan struct{}, 1)
		collector := &StateCollector{SelfID: 3, N: 4, Logger: controller.Logger, CollectTimeout: time.Millisecond}
		collector.Start()
		t.Cleanup(collector.Stop)
		controller.Collector = collector
		viewNum, seq, decisions, _ := controller.sync()
		require.Equal(t, uint64(2), viewNum)
		require.Equal(t, uint64(10), seq)
		require.Equal(t, uint64(4), decisions, "the view restarts with the decisions up to the checkpoint")
	})

	t.Run("decision the checkpoint is past, of a controller a reconfiguration closes meanwhile", func(t *testing.T) {
		// The view changer delivers a reconfiguration through MutuallyExclusiveDeliver after decide checked whether the
		// controller is closed, when the node logs whether to rotate the leader, and before decide gets syncLock. The
		// controller closes, so decide doesn't restart the view or the request timers, and the leader doesn't propose.
		view := &View{abortChan: make(chan struct{})}
		controller := newDecidingController(t, view)
		builder := restartsAfterTheCheckpoint(t, controller, &protos.ViewMetadata{LatestSequence: 3, DecisionsInView: 2})
		controller.Application = applicationFunc(func(types.Proposal, []types.Signature) types.Reconfig {
			return types.Reconfig{InLatestDecision: true}
		})
		controller.MetricsView = api.NewMetricsView(&disabled.Provider{})
		reconfig, err := proto.Marshal(&protos.ViewMetadata{LatestSequence: 4, DecisionsInView: 3})
		require.NoError(t, err)
		var delivered bool
		basicLog, err := zap.NewDevelopment()
		require.NoError(t, err)
		controller.Logger = basicLog.WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
			if strings.Contains(entry.Message, "decisionsPerLeader(") && !delivered {
				delivered = true
				(&MutuallyExclusiveDeliver{C: controller}).Deliver(types.Proposal{Metadata: reconfig}, nil)
			}
			return nil
		})).Sugar()

		controller.decide(decisionInView(t, view, 0, 1))
		require.True(t, delivered)
		require.Empty(t, builder.started(), "a closed controller started a view")
		require.Zero(t, controller.RequestPool.(*timersPool).restarts, "a closed controller restarted the request timers")
		require.Empty(t, controller.leaderToken, "a closed controller took the leader token")
	})

	t.Run("decision the checkpoint is past, of a later view", func(t *testing.T) {
		// As a sync does, the node moves to the view of the checkpoint, with the decisions in that view.
		view := &View{Number: 2, LeaderID: 3, abortChan: make(chan struct{})}
		controller := newRotatingController(t, view)
		controller.ViewChanger = &ViewChanger{informChan: make(chan uint64, 1)}
		builder := restartsAfterTheCheckpoint(t, controller, &protos.ViewMetadata{ViewId: 3, LatestSequence: 9, DecisionsInView: 3})

		controller.decide(decisionInView(t, view, 2, 6))
		require.Equal(t, []uint64{3}, builder.started(), "the node must move to the view of the checkpoint")
		restarted := builder.views[0]
		require.Equal(t, uint64(10), restarted.ProposalSequence)
		require.Equal(t, uint64(4), restarted.DecisionsInView)
		require.Equal(t, controller.leaderID(), restarted.LeaderID)
		require.Equal(t, uint64(3), <-controller.ViewChanger.informChan, "the view changer wasn't told of the view")
	})

	t.Run("decision the checkpoint is past, in a view the node left", func(t *testing.T) {
		// No view starts, so the request timers, which the view change stopped, and the in-flight data stay as they are.
		view := &View{Number: 2, LeaderID: 3, abortChan: make(chan struct{})}
		controller := newRotatingController(t, view)
		builder := restartsAfterTheCheckpoint(t, controller, &protos.ViewMetadata{ViewId: 2, LatestSequence: 9, DecisionsInView: 3})
		controller.minStartView = 3
		decided := decisionInView(t, view, 2, 6)
		controller.InFlight.StoreProposal(decided.proposal)

		controller.decide(decided)
		require.Empty(t, builder.started())
		require.Zero(t, controller.RequestPool.(*timersPool).restarts, "the request timers were restarted")
		require.NotNil(t, controller.InFlight.InFlightProposal(), "the in-flight data was changed while the view may still write it")
	})

	t.Run("decision the checkpoint is past, of a view the view changer stops meanwhile", func(t *testing.T) {
		// The view changer may already have saved the next view, so the node doesn't move on, and leaves the rest as is.
		view := &View{Number: 2, LeaderID: 3, abortChan: make(chan struct{})}
		controller := newRotatingController(t, view)
		controller.ViewChanger = &ViewChanger{informChan: make(chan uint64, 1)}
		builder := restartsAfterTheCheckpoint(t, controller, &protos.ViewMetadata{ViewId: 3, LatestSequence: 9, DecisionsInView: 3})
		// The view stops when the node logs that the checkpoint is past the decision, before it checks the view again.
		basicLog, err := zap.NewDevelopment()
		require.NoError(t, err)
		controller.Logger = basicLog.WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
			if strings.Contains(entry.Message, "but the checkpoint is at") {
				view.stop()
			}
			return nil
		})).Sugar()
		decided := decisionInView(t, view, 2, 6)
		controller.InFlight.StoreProposal(decided.proposal)

		controller.decide(decided)
		require.Empty(t, builder.started(), "a view the view changer stopped was started again")
		require.NotNil(t, controller.InFlight.InFlightProposal(), "the in-flight data was changed while the view may still write it")
		require.Zero(t, controller.RequestPool.(*timersPool).restarts, "the request timers were restarted")
		require.Empty(t, controller.ViewChanger.informChan, "the view changer was told of a view the node didn't move to")
	})

	t.Run("decision the checkpoint is past, and the view changer delivers while the view restarts", func(t *testing.T) {
		// When the node logs that the checkpoint is past the decision, the view changer delivers through
		// MutuallyExclusiveDeliver. The delivery waits for syncLock, so the view restarts after the checkpoint the node read.
		view := &View{Number: 2, LeaderID: 3, abortChan: make(chan struct{})}
		controller := newRotatingController(t, view)
		builder := restartsAfterTheCheckpoint(t, controller, &protos.ViewMetadata{ViewId: 2, LatestSequence: 9, DecisionsInView: 3})
		controller.Application = applicationFunc(func(types.Proposal, []types.Signature) types.Reconfig {
			return types.Reconfig{}
		})
		controller.MetricsView = api.NewMetricsView(&disabled.Provider{})
		later, err := proto.Marshal(&protos.ViewMetadata{ViewId: 2, LatestSequence: 12, DecisionsInView: 6})
		require.NoError(t, err)
		var syncLockHeld, timersRestartedWithoutLock bool
		delivered := make(chan struct{})
		basicLog, err := zap.NewDevelopment()
		require.NoError(t, err)
		controller.Logger = basicLog.WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
			if strings.Contains(entry.Message, "Restarting timers in request pool") {
				if controller.syncLock.TryLock() {
					controller.syncLock.Unlock()
					timersRestartedWithoutLock = true
				}
			}
			if strings.Contains(entry.Message, "but the checkpoint is at") {
				if controller.syncLock.TryLock() {
					controller.syncLock.Unlock()
				} else {
					syncLockHeld = true
				}
				go func() {
					defer close(delivered)
					(&MutuallyExclusiveDeliver{C: controller}).Deliver(types.Proposal{Metadata: later}, nil)
				}()
			}
			return nil
		})).Sugar()

		controller.decide(decisionInView(t, view, 2, 6))
		require.True(t, syncLockHeld, "the view changer could deliver between the checkpoint read and the restart")
		require.False(t, timersRestartedWithoutLock, "a reconfiguration could close the controller before the timers restart")
		<-delivered
		require.Equal(t, []uint64{2}, builder.started())
		restarted := builder.views[0]
		require.Equal(t, uint64(10), restarted.ProposalSequence)
		require.Equal(t, uint64(4), restarted.DecisionsInView)
		require.Equal(t, uint64(12), controller.latestSeq(), "the view changer's delivery was lost")
	})

	t.Run("decision the checkpoint is past, without leader rotation", func(t *testing.T) {
		view := &View{abortChan: make(chan struct{})}
		controller := newDecidingController(t, view)
		builder := restartsAfterTheCheckpoint(t, controller, &protos.ViewMetadata{LatestSequence: 3, DecisionsInView: 2})

		controller.decide(decisionInView(t, view, 0, 1))
		require.Equal(t, []uint64{0}, builder.started(), "the view must restart after the checkpoint")
		restarted := builder.views[0]
		require.Equal(t, uint64(4), restarted.ProposalSequence)
		require.Equal(t, uint64(3), restarted.DecisionsInView)
		require.Len(t, controller.leaderToken, 1)
	})

	t.Run("view replaced", func(t *testing.T) {
		view := &View{abortChan: make(chan struct{})}
		view.stop()
		controller := newDecidingController(t, &View{abortChan: make(chan struct{})})

		controller.decide(newDecision(t, view))
		require.Equal(t, uint64(0), controller.getCurrentDecisionsInView())
		require.Empty(t, controller.leaderToken)
	})
}

// TestDecideDoesNotDropDecisionOnAbortedView covers the hand-off between the view
// and the controller: a view that is being aborted must not stay blocked on a full
// decision channel, but the committed decision must still reach the controller.
func TestDecideDoesNotDropDecisionOnAbortedView(t *testing.T) {
	view := &View{abortChan: make(chan struct{})}
	controller := &Controller{
		currView:     view,
		decisionChan: make(chan decision, 1),
		stopChan:     make(chan struct{}),
	}
	controller.decisionChan <- decision{proposal: types.Proposal{Payload: []byte("queued")}}

	decided := make(chan struct{})
	go func() {
		controller.Decide(types.Proposal{Payload: []byte("committed")}, nil, nil)
		close(decided)
	}()

	select {
	case <-decided:
		t.Fatal("Decide returned before the view was aborted")
	case <-time.After(50 * time.Millisecond):
	}

	view.stop()

	select {
	case <-decided:
	case <-time.After(time.Second):
		t.Fatal("Decide did not return after the view was aborted")
	}

	queued := <-controller.decisionChan
	require.Equal(t, []byte("queued"), queued.proposal.Payload)

	select {
	case committed := <-controller.decisionChan:
		require.Equal(t, []byte("committed"), committed.proposal.Payload)
	case <-time.After(time.Second):
		t.Fatal("the committed decision was dropped")
	}
}

// newDecidingController returns a controller whose current view is the given view,
// and whose own ID is the leader of the current view, so that a delivered decision
// would normally acquire the leader token.
func newDecidingController(t *testing.T, currView Proposer) *Controller {
	metadata, err := proto.Marshal(&protos.ViewMetadata{})
	require.NoError(t, err)

	checkpoint := &types.Checkpoint{}
	checkpoint.Set(types.Proposal{Metadata: metadata}, nil)

	return &Controller{
		ID:          1,
		N:           4,
		NodesList:   []uint64{1, 2, 3, 4},
		Logger:      zap.NewNop().Sugar(),
		Deliver:     applicationFunc(func(types.Proposal, []types.Signature) types.Reconfig { return types.Reconfig{} }),
		Verifier:    noopVerifier{},
		Checkpoint:  checkpoint,
		currView:    currView,
		stopChan:    make(chan struct{}),
		leaderToken: make(chan struct{}, 1),
	}
}

// newRotatingController returns a controller in view 2 that rotates the leader after every decision, and whose own ID
// is the leader of view 2 before any decision in it.
func newRotatingController(t *testing.T, currView Proposer) *Controller {
	controller := newDecidingController(t, currView)
	controller.LeaderRotation = true
	controller.DecisionsPerLeader = 1
	controller.currViewNumber = 2
	controller.ID = 3

	return controller
}

// decisionInView returns a decision of the given view on a proposal of the given view and sequence.
func decisionInView(t *testing.T, view Proposer, proposedInView, seq uint64) decision {
	metadata, err := proto.Marshal(&protos.ViewMetadata{ViewId: proposedInView, LatestSequence: seq})
	require.NoError(t, err)
	d := newDecision(t, view)
	d.proposal.Metadata = metadata

	return d
}

// restartsAfterTheCheckpoint makes delivering a decision bring the checkpoint to a later decision with the given
// metadata instead, as MutuallyExclusiveDeliver does with a sync when the checkpoint is past the decision, and returns
// the builder of the views the controller restarts.
func restartsAfterTheCheckpoint(t *testing.T, controller *Controller, checkpoint *protos.ViewMetadata) *recordingProposerBuilder {
	metadata, err := proto.Marshal(checkpoint)
	require.NoError(t, err)
	controller.Deliver = applicationFunc(func(types.Proposal, []types.Signature) types.Reconfig {
		controller.Checkpoint.Set(types.Proposal{Metadata: metadata}, nil)
		return types.Reconfig{}
	})
	controller.RequestPool = &timersPool{}
	controller.InFlight = &InFlightData{}

	return withRecordingBuilder(t, controller)
}

// removingPool is a request pool that records the requests removed from it.
type removingPool struct {
	timersPool
	removed []types.RequestInfo
}

func (p *removingPool) RemoveRequest(request types.RequestInfo) error {
	p.removed = append(p.removed, request)
	return nil
}

func isClosed(c chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// timersPool is a request pool that only restarts its timers, and counts how often it does.
type timersPool struct {
	RequestPool
	restarts int
}

func (p *timersPool) RestartTimers() { p.restarts++ }

func newDecision(t *testing.T, view Proposer) decision {
	metadata, err := proto.Marshal(&protos.ViewMetadata{})
	require.NoError(t, err)

	return decision{
		proposal:  types.Proposal{Metadata: metadata},
		view:      view,
		delivered: make(chan struct{}),
	}
}

// These tests live in package bft to reach the unexported decide, so they
// cannot use internal/bft/mocks without creating an import cycle.

type applicationFunc func(types.Proposal, []types.Signature) types.Reconfig

func (f applicationFunc) Deliver(proposal types.Proposal, signatures []types.Signature) types.Reconfig {
	return f(proposal, signatures)
}

type noopVerifier struct{}

func (noopVerifier) VerificationSequence() uint64 {
	return 0
}

func (noopVerifier) VerifyProposal(types.Proposal) ([]types.RequestInfo, error) {
	panic("unexpected VerifyProposal call")
}

func (noopVerifier) VerifyRequest([]byte) (types.RequestInfo, error) {
	panic("unexpected VerifyRequest call")
}

func (noopVerifier) VerifyConsenterSig(types.Signature, types.Proposal) (uint64, []byte, error) {
	panic("unexpected VerifyConsenterSig call")
}

func (noopVerifier) VerifySignature(types.Signature) error {
	panic("unexpected VerifySignature call")
}

func (noopVerifier) RequestsFromProposal(types.Proposal) []types.RequestInfo {
	panic("unexpected RequestsFromProposal call")
}

func (noopVerifier) AuxiliaryData([]byte) []byte {
	panic("unexpected AuxiliaryData call")
}

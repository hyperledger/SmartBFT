// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/pkg/api"
	"github.com/hyperledger/SmartBFT/pkg/metrics/disabled"
	"github.com/hyperledger/SmartBFT/pkg/types"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// TestStartViewWithACarriedProposal makes sure that a view that starts with a carried proposal is built with it, and
// that its leader doesn't take the leader token, since the view starts with that proposal instead of one from the
// leader.
func TestStartViewWithACarriedProposal(t *testing.T) {
	carried := newCarriedProposal(5, 1)

	for _, test := range []struct {
		description string
		carried     *types.Proposal
		used        bool
	}{
		{description: "with a carried proposal", carried: carried, used: true},
		{description: "without one"},
		{description: "with a proposal carried for another sequence", carried: newCarriedProposal(6, 1)},
	} {
		t.Run(test.description, func(t *testing.T) {
			controller, builder := newCarryingController(t)
			controller.ID = 1 // the leader of view 0

			controller.startView(5, test.carried)
			require.Equal(t, []*types.Proposal{test.carried}, builder.carriedProposals())
			require.Equal(t, []uint64{0}, builder.started())
			require.Equal(t, !test.used, len(controller.leaderToken) == 1, "the leader takes the token if the view doesn't use a carried proposal")
			require.Equal(t, test.used, controller.carriedAt(5) != nil)
		})
	}
}

// TestViewChangedPassesTheCarriedProposal makes sure that the carried proposal of a view change reaches the view that
// the controller starts for it.
func TestViewChangedPassesTheCarriedProposal(t *testing.T) {
	controller, builder := newCarryingController(t)
	controller.ID = 3
	controller.viewChange = make(chan viewInfo, 1)
	stop := startRunLoop(t, controller)

	carried := newCarriedProposal(5, 1)
	controller.ViewChanged(1, 5, carried)
	require.Eventually(t, func() bool { return len(builder.carriedProposals()) == 1 }, time.Minute, 10*time.Millisecond)
	stop()
	require.Equal(t, []uint64{1}, builder.started())
	require.Equal(t, []*types.Proposal{carried}, builder.carriedProposals())
}

// newCarriedProposal returns a proposal for the given sequence, to carry.
func newCarriedProposal(seq uint64, payload byte) *types.Proposal {
	return &types.Proposal{Payload: []byte{payload}, Metadata: MarshalOrPanic(&protos.ViewMetadata{LatestSequence: seq})}
}

// newCarryingController returns a controller in view 0 whose own ID leads view 1, with a view builder that records
// what it built and publishes where each view starts, as ProposalMaker does.
func newCarryingController(t *testing.T) (*Controller, *recordingProposerBuilder) {
	controller := newDecidingController(t, &View{abortChan: make(chan struct{})})
	controller.ID = 2
	builder := withRecordingBuilder(t, controller)
	controller.ViewSequences.Store(ViewSequence{ViewActive: true, ProposalSeq: 5})

	return controller, builder
}

// withRecordingBuilder gives the controller a view builder that records what it built and publishes where each view
// starts, as ProposalMaker does, and the fakes that the views need.
func withRecordingBuilder(t *testing.T, controller *Controller) *recordingProposerBuilder {
	controller.Batcher = abortTestBatcher{}
	controller.LeaderMonitor = abortTestLeaderMonitor{}
	controller.ViewSequences = &atomic.Value{}
	builder := &recordingProposerBuilder{viewSequences: controller.ViewSequences}
	controller.ProposerBuilder = builder
	t.Cleanup(builder.abortAll)

	return builder
}

// startRunLoop runs the run loop of the controller, and returns a function that stops it and waits for it.
func startRunLoop(t *testing.T, controller *Controller) (stop func()) {
	done := make(chan struct{})
	go func() {
		controller.run()
		close(done)
	}()
	stop = sync.OnceFunc(func() {
		close(controller.stopChan)
		<-done
	})
	t.Cleanup(stop)

	return stop
}

// TestRestartKeepsTheCarriedProposal makes sure that a view that started with a carried proposal starts with it again
// when it is restarted at its sequence, so that its leader doesn't propose another proposal there, and that a restart
// at a later sequence doesn't.
func TestRestartKeepsTheCarriedProposal(t *testing.T) {
	controller, builder := newCarryingController(t)
	carried := newCarriedProposal(5, 1)

	controller.changeView(1, 5, 0, carried)
	builder.views[0].Abort() // the view stops, and a sync that found nothing newer restarts it
	controller.changeView(1, 5, 0, nil)
	require.Equal(t, []*types.Proposal{carried, carried}, builder.carriedProposals())
	require.Empty(t, controller.leaderToken)

	// the carried proposal was decided
	builder.views[1].Abort()
	controller.changeView(1, 6, 1, nil)
	require.Equal(t, []*types.Proposal{carried, carried, nil}, builder.carriedProposals())
	require.Len(t, controller.leaderToken, 1)
}

// TestCarriedProposalDoesNotReplaceWhatTheViewStartedWith makes sure that a view isn't restarted at the sequence it
// started at with a carried proposal, if it started there without one or with another one, also after it stopped: it
// may have voted for another proposal there, or proposed one.
func TestCarriedProposalDoesNotReplaceWhatTheViewStartedWith(t *testing.T) {
	controller, builder := newCarryingController(t)
	carried := newCarriedProposal(5, 1)
	other := newCarriedProposal(5, 2)

	controller.changeView(1, 5, 0, nil) // for example, a sync started the view without the carried proposal
	controller.changeView(1, 5, 0, carried)
	require.Equal(t, []*types.Proposal{nil}, builder.carriedProposals())

	controller.changeView(2, 5, 0, carried)
	builder.views[1].Abort()
	controller.changeView(2, 5, 0, other)
	require.Equal(t, []*types.Proposal{nil, carried}, builder.carriedProposals())
}

// TestViewIsNotAbortedForARefusedCarriedProposal makes sure that the view changer can't abort a running view for a
// carried proposal that the controller would refuse, as when a sync started the view at that sequence without it: the
// view keeps running, instead of the node having no running view.
func TestViewIsNotAbortedForARefusedCarriedProposal(t *testing.T) {
	controller, builder := newCarryingController(t) // node 2, the leader of view 1
	batcher := &openingBatcher{}
	controller.Batcher = batcher
	carried := newCarriedProposal(5, 1)

	controller.changeView(1, 5, 0, nil) // a sync started the view without the carried proposal
	require.False(t, controller.AbortViewAndHold(1, carried, nil), "the view was aborted for a carried proposal the controller refuses")
	require.False(t, builder.views[0].Stopped(), "the view stopped")
	require.False(t, batcher.Closed(), "the leader of the running view can't propose")

	// with the proposal the view started with, or none, the view is aborted as before
	require.True(t, controller.AbortViewAndHold(1, nil, nil))
	require.True(t, builder.views[0].Stopped())
	controller.ReleaseViewWrite()

	controller.changeView(2, 5, 0, carried)
	builder.views[len(builder.views)-1].Abort() // the view stopped, so the view changer restarts it with the proposal
	require.True(t, controller.AbortViewAndHold(2, carried, nil))
	controller.ReleaseViewWrite()

	// a view that a sync already moved past the carried sequence isn't aborted to go back to it
	controller.changeView(3, 6, 0, nil)
	require.False(t, controller.AbortViewAndHold(3, carried, nil), "the view was aborted to go back to the carried sequence")
	require.False(t, builder.views[len(builder.views)-1].Stopped())
}

// TestViewRunningWithTheCarriedProposalIsNotAborted makes sure that the view changer doesn't abort a view that a sync
// already started with the carried proposal, before the view changer acted on the new view message for it. Restarting
// the view would lose the votes it collected, which the others sent only once.
func TestViewRunningWithTheCarriedProposalIsNotAborted(t *testing.T) {
	controller, builder := newCarryingController(t) // node 2, the leader of view 1
	batcher := &openingBatcher{}
	controller.Batcher = batcher
	carried := newCarriedProposal(5, 1)

	controller.changeView(1, 5, 0, carried) // a sync started the view with the carried proposal
	copied := *carried
	require.False(t, controller.AbortViewAndHold(1, &copied, nil), "the view was aborted to start it again with the same carried proposal")
	require.False(t, builder.views[0].Stopped(), "the view stopped")
	require.False(t, batcher.Closed(), "the leader of the running view can't propose")
	require.Len(t, builder.views, 1)
}

// TestDecidedCarriedProposal makes sure that the controller carries a proposal that it already decided, so that the view
// votes for it, and that it doesn't carry one that it decided past, or decided another proposal at its sequence, since
// the view changer asked for it, as the decisions of the view the view changer stopped: then it starts the view after
// them, and writes the new view record, which the view changer didn't write for a carried proposal.
func TestDecidedCarriedProposal(t *testing.T) {
	carried := newCarriedProposal(5, 1)
	for _, test := range []struct {
		description string
		decided     *types.Proposal
		startsWith  *types.Proposal
		startSeq    uint64
		newView     *protos.ViewMetadata
	}{
		{description: "decided it", decided: carried, startsWith: carried, startSeq: 5},
		{
			description: "decided another proposal", decided: newCarriedProposal(5, 2), startSeq: 6,
			newView: &protos.ViewMetadata{ViewId: 1, LatestSequence: 5},
		},
		{
			description: "decided past it", decided: newCarriedProposal(6, 2), startSeq: 7,
			newView: &protos.ViewMetadata{ViewId: 1, LatestSequence: 6},
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			controller, builder := newCarryingController(t)
			state := &StateRecorder{}
			controller.State = state
			controller.Checkpoint.Set(*test.decided, nil)

			controller.changeView(1, 5, 0, carried)
			require.Equal(t, []*types.Proposal{test.startsWith}, builder.carriedProposals())
			require.Equal(t, test.startSeq, builder.views[0].ProposalSequence)
			if test.newView == nil {
				require.Empty(t, state.SavedMessages)
				return
			}
			require.Len(t, state.SavedMessages, 1)
			require.True(t, proto.Equal(test.newView, state.SavedMessages[0].GetNewView()))
		})
	}

	// A view that votes for the carried proposal keeps it while it is at its sequence, also after it decided it: it
	// keeps running, and when it stopped, it starts there again with it.
	t.Run("decided it, in the view at it", func(t *testing.T) {
		controller, builder := newCarryingController(t)
		controller.State = &StateRecorder{}
		controller.Checkpoint.Set(*carried, nil)
		controller.changeView(1, 5, 0, carried)
		controller.changeView(1, 5, 0, carried)
		require.Equal(t, []*types.Proposal{carried}, builder.carriedProposals(), "the view was restarted")
		builder.views[0].Abort()
		controller.changeView(1, 5, 0, carried)
		require.Equal(t, []*types.Proposal{carried, carried}, builder.carriedProposals(), "the view lost the carried proposal")
		require.Equal(t, uint64(5), builder.views[1].ProposalSequence)
	})

	// A decided carried proposal for the view the controller is already in, past it, after a sync, doesn't move the
	// view back, also when the view stopped.
	t.Run("decided it, in a view past it", func(t *testing.T) {
		controller, builder := newCarryingController(t)
		controller.State = &StateRecorder{}
		controller.Checkpoint.Set(*carried, nil)
		controller.changeView(1, 6, 0, nil) // a sync moved the node to view 1 after the decision
		builder.views[0].Abort()
		controller.changeView(1, 5, 0, carried)
		require.Equal(t, []*types.Proposal{nil, nil}, builder.carriedProposals(), "the view was moved back")
		require.Equal(t, uint64(6), builder.views[1].ProposalSequence)
	})
}

// TestDecidedProposalIsNotDeliveredAgain makes sure that the controller doesn't deliver a decision it already has, as a
// node does that votes again in a later view for a proposal it decided in an earlier one, and that the decision doesn't
// count in the later view, so the leader doesn't rotate. Other decisions are delivered as before, and after one behind
// the checkpoint the view restarts after the checkpoint.
func TestDecidedProposalIsNotDeliveredAgain(t *testing.T) {
	view := &View{Number: 2, LeaderID: 3, abortChan: make(chan struct{})}
	controller := newRotatingController(t, view)
	var delivered int
	controller.Deliver = applicationFunc(func(types.Proposal, []types.Signature) types.Reconfig {
		delivered++
		return types.Reconfig{}
	})

	pool := &removingPool{}
	controller.RequestPool = pool
	builder := withRecordingBuilder(t, controller)
	controller.InFlight = &InFlightData{}

	decided := decisionInView(t, view, 1, 5)
	decided.requests = []types.RequestInfo{{ID: "1", ClientID: "alice"}}
	controller.Checkpoint.Set(decided.proposal, nil)
	controller.decide(decided)
	require.Zero(t, delivered, "the decision was delivered again")
	require.True(t, isClosed(decided.delivered), "Decide waits for a delivery that doesn't happen")
	require.Equal(t, decided.requests, pool.removed, "a sync that brought the decision didn't remove its requests")
	require.Zero(t, controller.getCurrentDecisionsInView(), "the decision counted in the view")
	require.Equal(t, uint64(3), controller.leaderID(), "the leader rotated")
	require.Len(t, controller.leaderToken, 1)

	controller.decide(decisionInView(t, view, 1, 6))
	require.Equal(t, 1, delivered, "a new decision was not delivered")

	// a decision behind the checkpoint goes to Deliver, which in a node syncs for it (MutuallyExclusiveDeliver)
	controller.Checkpoint.Set(decisionInView(t, view, 1, 8).proposal, nil)
	controller.decide(decisionInView(t, view, 1, 7))
	require.Equal(t, 2, delivered, "a decision behind the checkpoint wasn't passed to Deliver")
	require.Len(t, builder.views, 1)
	require.Equal(t, uint64(9), builder.views[0].ProposalSequence, "the view didn't restart after the checkpoint")
}

// TestCarriedViewKeepsVotingAfterASync makes sure that a view that votes for its carried proposal keeps running when a
// sync brings that proposal as decided, or the node decided it before, while the others are still at its sequence in
// this view, which may need its vote, and that the in flight data keeps the proposal, for the votes the view saves.
// Once the others moved on, the sync moves the node on too, and the next sync drops the proposal from the in flight
// data.
func TestCarriedViewKeepsVotingAfterASync(t *testing.T) {
	for _, decidedAlready := range []bool{false, true} {
		for _, test := range []struct {
			description string
			othersAt    uint64 // the sequence the others are at in view 6
			keeps       bool
		}{
			{description: "the others still at its sequence", othersAt: 11, keeps: true},
			{description: "the others at its sequence without the proposal", othersAt: 11},
			{description: "the others moved on", othersAt: 12},
		} {
			t.Run(fmt.Sprintf("%s, decided already: %v", test.description, decidedAlready), func(t *testing.T) {
				// The node is in view 6 at sequence 11, after sequence 10, where it carries a proposal of view 5, which
				// it decided already, or which the synchronizer brings as decided.
				fixture := newSyncFixture(t, 10, 6, 11, 5)
				controller := fixture.controller
				controller.Verifier = noopVerifier{}
				decided := controller.Synchronizer.(*stubSynchronizer).response.Latest.Proposal
				controller.startSeq, controller.carried = 11, &decided
				controller.ViewSequences = &atomic.Value{}
				controller.ViewSequences.Store(ViewSequence{ViewActive: true, ViewNum: 6, ProposalSeq: 11, Carried: &decided})
				controller.currView = &View{Number: 6, abortChan: make(chan struct{})}
				controller.InFlight.StoreProposal(decided)
				if decidedAlready {
					controller.Checkpoint.Set(decided, nil)
				}
				comm := controller.Comm.(*stateRespondingComm)
				comm.view, comm.seq = 6, test.othersAt
				if test.keeps {
					comm.carried = proposalToProto(decided) // the others still carry it
				}

				view, seq, _, _ := controller.sync()
				if test.keeps {
					require.Zero(t, view, "the sync moved the view that votes for the carried proposal")
					require.Zero(t, seq)
				} else {
					require.Equal(t, uint64(6), view)
					require.Equal(t, uint64(12), seq)
				}
				// the view still runs until the controller changes it
				require.NotNil(t, controller.InFlight.InFlightProposal(), "the in flight data lost the proposal the view votes for")
				if test.keeps {
					return
				}

				// once the view moved on, the next sync drops the proposal from the in flight data
				controller.startSeq, controller.carried = 12, nil
				controller.ViewSequences.Store(ViewSequence{ViewActive: true, ViewNum: 6, ProposalSeq: 12})
				controller.sync()
				require.Nil(t, controller.InFlight.InFlightProposal(), "the in flight data kept a proposal the node decided")
			})
		}
	}
}

// openingBatcher is a batcher that is closed and opened again.
type openingBatcher struct {
	abortTestBatcher
	closed atomic.Bool
}

func (b *openingBatcher) Close()       { b.closed.Store(true) }
func (b *openingBatcher) Reset()       { b.closed.Store(false) }
func (b *openingBatcher) Closed() bool { return b.closed.Load() }

// TestCarriedProposalForALaterSequence makes sure that a carried proposal for a later sequence than the running view
// restarts the view with it, and that the view doesn't keep the carried proposal of the earlier sequence.
func TestCarriedProposalForALaterSequence(t *testing.T) {
	controller, builder := newCarryingController(t)
	carried := newCarriedProposal(5, 1)
	later := newCarriedProposal(6, 2)

	controller.changeView(1, 5, 0, carried)
	controller.changeView(1, 6, 0, later)
	require.Equal(t, []*types.Proposal{carried, later}, builder.carriedProposals())
	require.Nil(t, controller.carriedAt(5))
	require.Same(t, later, controller.carriedAt(6))
}

// TestCarriedProposalIsNotUsedWhereTheViewDoesNotStart makes sure that when the restore from the write ahead log moves
// the view past the sequence of the carried proposal, the controller doesn't keep the carried proposal, and the leader
// takes the token, since the view waits for a pre-prepare.
func TestCarriedProposalIsNotUsedWhereTheViewDoesNotStart(t *testing.T) {
	controller, _ := newCarryingController(t)
	controller.ID = 1 // the leader of view 0
	controller.ProposerBuilder = &ProposalMaker{
		Checkpoint:    controller.Checkpoint,
		State:         &restoringState{seq: 6},
		Logger:        controller.Logger,
		MetricsView:   api.NewMetricsView(&disabled.Provider{}),
		ViewSequences: controller.ViewSequences,
		N:             4,
	}

	controller.startView(5, newCarriedProposal(5, 1))
	t.Cleanup(controller.currView.Abort)
	require.Len(t, controller.leaderToken, 1)
	require.Nil(t, controller.carriedAt(5))
	require.Nil(t, controller.carriedAt(6))
}

// TestViewWithACarriedProposalIsNotRestartedForNothing makes sure that a view that started with a carried proposal is
// not restarted for a copy of that proposal, nor at a later sequence, where no proposal is carried.
func TestViewWithACarriedProposalIsNotRestartedForNothing(t *testing.T) {
	controller, builder := newCarryingController(t)
	carried := newCarriedProposal(5, 1)
	controller.changeView(1, 5, 0, carried)

	copied := *carried
	controller.changeView(1, 5, 0, &copied)
	require.Len(t, builder.views, 1, "the view already runs with that carried proposal")

	// the view decided the carried proposal, which doesn't count in it, and is at sequence 6
	controller.ViewSequences.Store(ViewSequence{ViewActive: true, ProposalSeq: 6})
	controller.changeView(1, 6, 0, nil)
	require.Len(t, builder.views, 1, "the view at sequence 6 already runs")
}

// acceptingVerifier accepts every proposal, which has no requests.
type acceptingVerifier struct {
	noopVerifier
}

func (acceptingVerifier) VerifyProposal(types.Proposal) ([]types.RequestInfo, error) { return nil, nil }

func (acceptingVerifier) RequestsFromProposal(types.Proposal) []types.RequestInfo { return nil }

func (acceptingVerifier) AuxiliaryData([]byte) []byte { return nil } // to sign a restored commit again

// TestRestoredCarriedProposalIsKeptOnRestart makes sure that the controller knows the carried proposal of a view that
// was restored from the write ahead log in the middle of it, so that a restart of the view at that sequence keeps it,
// and the leader doesn't propose another proposal there.
func TestRestoredCarriedProposalIsKeptOnRestart(t *testing.T) {
	for _, phase := range []Phase{PROPOSED, PREPARED} {
		t.Run(phase.String(), func(t *testing.T) {
			controller, _ := newCarryingController(t) // node 2 leads view 1
			controller.currViewNumber = 1
			controller.quorum = 3
			restored := newCarriedProposal(5, 0)
			controller.ProposerBuilder = &ProposalMaker{
				Checkpoint:    controller.Checkpoint,
				State:         &restoringState{seq: 5, proposal: restored, view: 1, phase: phase},
				Logger:        controller.Logger,
				Comm:          &stubComm{},
				Verifier:      acceptingVerifier{},
				MetricsView:   api.NewMetricsView(&disabled.Provider{}),
				ViewSequences: controller.ViewSequences,
				N:             4,
			}
			t.Cleanup(func() { controller.currView.Abort() })

			controller.startView(5, nil) // as Start does
			require.Same(t, restored, controller.carriedAt(5))
			require.Empty(t, controller.leaderToken)

			controller.currView.Abort() // the view stops, and a sync that found nothing newer restarts it
			controller.changeView(1, 5, 0, nil)
			require.Same(t, restored, controller.carriedAt(5))
			require.Empty(t, controller.leaderToken)
		})
	}
}

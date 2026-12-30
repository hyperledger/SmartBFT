// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"errors"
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
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

// stubSynchronizer returns a fixed SyncResponse.
type stubSynchronizer struct {
	response types.SyncResponse
}

func (s *stubSynchronizer) Sync() types.SyncResponse { return s.response }

// synchronizerFunc is a synchronizer that calls the function.
type synchronizerFunc func() types.SyncResponse

func (f synchronizerFunc) Sync() types.SyncResponse { return f() }

// stubComm is a no-op implementation of api.Comm.
type stubComm struct{}

func (s *stubComm) SendConsensus(targetID uint64, m *protos.Message) {}
func (s *stubComm) SendTransaction(targetID uint64, request []byte)  {}
func (s *stubComm) Nodes() []uint64                                  { return []uint64{1, 2, 3, 4} }
func (s *stubComm) BroadcastConsensus(m *protos.Message)             {}

// TestSyncDecisionsInView tests that the sync() method returns the correct
// DecisionsInView value in two scenarios:
//   - same height: sync returns the same sequence as the controller, so
//     newDecisionsInView comes from the checkpoint (+1), not remain
//     zero-initialized.
//   - higher height: sync returns a higher sequence, so newDecisionsInView
//     comes from the sync response metadata (+1).
func TestSyncDecisionsInView(t *testing.T) {
	const (
		controllerSeq       = uint64(2365908)
		controllerView      = uint64(782)
		controllerDecisions = uint64(9578)
	)

	// newController creates a minimal Controller with only the fields
	// needed by sync(). The checkpoint metadata sets the controller's
	// current sequence, and the synchronizer controls what sync returns.
	newController := func(t *testing.T, syncResponse types.SyncResponse) *Controller {
		t.Helper()

		basicLog, err := zap.NewDevelopment()
		require.NoError(t, err)
		log := basicLog.Sugar()

		// Checkpoint metadata determines latestSeq() return value.
		checkpoint := &types.Checkpoint{}
		checkpoint.Set(types.Proposal{
			Metadata: MarshalOrPanic(&protos.ViewMetadata{
				LatestSequence:  controllerSeq,
				ViewId:          controllerView,
				DecisionsInView: controllerDecisions,
			}),
		}, nil)

		// StateCollector with very short timeout so fetchState() returns nil
		// without needing real consensus broadcast responses.
		collector := &StateCollector{
			SelfID:         1,
			N:              4,
			Logger:         log,
			CollectTimeout: time.Millisecond,
		}
		collector.Start()
		t.Cleanup(collector.Stop)

		c := &Controller{
			ID:                  1,
			N:                   4,
			Logger:              log,
			Comm:                &stubComm{},
			Synchronizer:        &stubSynchronizer{response: syncResponse},
			Checkpoint:          checkpoint,
			Collector:           collector,
			InFlight:            &InFlightData{},
			ViewChanger:         &ViewChanger{},
			currViewNumber:      controllerView,
			currDecisionsInView: controllerDecisions + 1, // checkpoint stores N, decide() increments to N+1
		}
		// sync() uses grabSyncToken/relinquishSyncToken which need syncChan.
		c.syncChan = make(chan struct{}, 1)

		return c
	}

	t.Run("same_height_must_preserve_decisions", func(t *testing.T) {
		// Synchronizer returns the same sequence as the controller.
		// This simulates the "already at target height" scenario where
		// the orderer is not behind but sync was triggered anyway.
		c := newController(t, types.SyncResponse{
			Latest: types.Decision{
				Proposal: types.Proposal{
					Metadata: MarshalOrPanic(&protos.ViewMetadata{
						LatestSequence:  controllerSeq,
						ViewId:          controllerView,
						DecisionsInView: controllerDecisions,
					}),
					VerificationSequence: 0,
				},
			},
			Reconfig: types.ReconfigSync{InReplicatedDecisions: false},
		})

		viewNum, seq, decisions, _ := c.sync()

		require.Equal(t, controllerView, viewNum, "view number should be preserved")
		require.Equal(t, controllerSeq+1, seq, "proposal sequence should be controllerSeq+1")
		// newDecisionsInView comes from the checkpoint, which is controllerDecisions, +1.
		require.Equal(t, controllerDecisions+1, decisions,
			"DecisionsInView must continue after the checkpoint when sync returns same height")
	})

	t.Run("same_height_after_decisions_the_view_did_not_count", func(t *testing.T) {
		// A sync replaced the delivery of decisions while the view was stopped (MutuallyExclusiveDeliver), so the view
		// didn't count them, and the decisions in the view come from the checkpoint.
		c := newController(t, types.SyncResponse{
			Latest: types.Decision{
				Proposal: types.Proposal{
					Metadata: MarshalOrPanic(&protos.ViewMetadata{
						LatestSequence:  controllerSeq,
						ViewId:          controllerView,
						DecisionsInView: controllerDecisions,
					}),
				},
			},
		})
		c.currDecisionsInView = 1

		viewNum, seq, decisions, _ := c.sync()

		require.Equal(t, controllerView, viewNum)
		require.Equal(t, controllerSeq+1, seq)
		require.Equal(t, controllerDecisions+1, decisions)
	})

	t.Run("same_height_of_a_later_view_the_view_did_not_count", func(t *testing.T) {
		// As above, but the checkpoint is of a later view, and the synchronizer has only an earlier decision, of a view
		// between them, so the node continues in the view of the checkpoint.
		c := newController(t, types.SyncResponse{
			Latest: types.Decision{
				Proposal: types.Proposal{
					Metadata: MarshalOrPanic(&protos.ViewMetadata{LatestSequence: controllerSeq - 1, ViewId: controllerView + 1}),
				},
			},
		})
		c.Checkpoint.Set(types.Proposal{
			Metadata: MarshalOrPanic(&protos.ViewMetadata{LatestSequence: controllerSeq, ViewId: controllerView + 2, DecisionsInView: 3}),
		}, nil)
		c.ViewChanger = &ViewChanger{informChan: make(chan uint64, 1)}

		viewNum, seq, decisions, _ := c.sync()

		require.Equal(t, controllerView+2, viewNum)
		require.Equal(t, controllerSeq+1, seq)
		require.Equal(t, uint64(4), decisions)
		require.Equal(t, controllerView+2, <-c.ViewChanger.informChan)
	})

	t.Run("higher_height_overrides_decisions", func(t *testing.T) {
		// Synchronizer returns a higher sequence than the controller.
		// In this case newDecisionsInView is overridden from the sync response (+1).
		syncDecisions := controllerDecisions + 1
		c := newController(t, types.SyncResponse{
			Latest: types.Decision{
				Proposal: types.Proposal{
					Metadata: MarshalOrPanic(&protos.ViewMetadata{
						LatestSequence:  controllerSeq + 1,
						ViewId:          controllerView,
						DecisionsInView: syncDecisions,
					}),
					VerificationSequence: 0,
				},
			},
			Reconfig: types.ReconfigSync{InReplicatedDecisions: false},
		})

		viewNum, seq, decisions, _ := c.sync()

		require.Equal(t, controllerView, viewNum, "view number should be preserved")
		require.Equal(t, controllerSeq+2, seq, "proposal sequence should be syncSeq+1")
		require.Equal(t, syncDecisions+1, decisions,
			"DecisionsInView should be latestDecisionDecisions+1 when sync returns higher height")
	})

	t.Run("higher_height_of_an_earlier_view", func(t *testing.T) {
		// The decision was made before the view changed, or was carried into this view, so it doesn't count in the
		// view, which keeps its decisions, not the decision's.
		c := newController(t, types.SyncResponse{
			Latest: types.Decision{
				Proposal: types.Proposal{
					Metadata: MarshalOrPanic(&protos.ViewMetadata{
						LatestSequence:  controllerSeq + 1,
						ViewId:          controllerView - 1,
						DecisionsInView: 1,
					}),
				},
			},
		})

		viewNum, seq, decisions, _ := c.sync()

		require.Equal(t, controllerView, viewNum)
		require.Equal(t, controllerSeq+2, seq)
		require.Equal(t, controllerDecisions+1, decisions)
	})

	t.Run("same_height_of_an_earlier_view", func(t *testing.T) {
		// Nothing new to report.
		c := newController(t, types.SyncResponse{
			Latest: types.Decision{
				Proposal: types.Proposal{
					Metadata: MarshalOrPanic(&protos.ViewMetadata{
						LatestSequence:  controllerSeq,
						ViewId:          controllerView - 1,
						DecisionsInView: controllerDecisions,
					}),
				},
			},
		})

		viewNum, seq, decisions, _ := c.sync()

		require.Zero(t, viewNum)
		require.Zero(t, seq)
		require.Zero(t, decisions)
	})
}

// TestSyncOnStartPastADecisionOfAnEarlierView makes sure that the sync when the controller starts compares the decision
// it finds with the view the controller starts in, so a decision of an earlier view doesn't count in it.
func TestSyncOnStartPastADecisionOfAnEarlierView(t *testing.T) {
	// The node starts in view 6 at sequence 21. The others decided sequence 21, proposed in view 5, and are already
	// at sequence 23. Without the start view, the sync would take the view and decisions from the decision; if the
	// others were at 22, it would save a new view record for view 6 with no decisions, which hides that.
	fixture := newSyncFixture(t, 20, 6, 21, 5)
	controller := fixture.controller
	controller.currViewNumber = 0 // not started yet
	controller.currDecisionsInView = 0
	controller.Verifier = noopVerifier{}
	controller.Comm.(*stateRespondingComm).seq = 23

	view, seq, decisions, _ := controller.syncOnStart(6, 21, 0)
	require.Equal(t, uint64(6), view)
	require.Equal(t, uint64(22), seq)
	require.Zero(t, decisions)
	require.Empty(t, fixture.state.SavedMessages, "the sync must not save a new view record")
}

// TestSyncPastADecisionOfAnEarlierView makes sure that a node that syncs a decision it didn't have, made before its
// view or carried into it, restarts its view after that decision with the decisions the view already had, which is
// what the leader's next proposal expects.
func TestSyncPastADecisionOfAnEarlierView(t *testing.T) {
	for _, decisions := range []uint64{0, 2} {
		t.Run(fmt.Sprintf("%d decisions in the view", decisions), func(t *testing.T) {
			// The node is in view 6 at sequence 11. The others decided sequence 11, proposed in view 5, and are in
			// view 6 at sequence 12. The decision doesn't count in view 6, which keeps its decisions.
			controller, running, builder := newRunningSyncController(t, 11, decisions)

			syncView, syncSeq, syncDecisions, _ := controller.sync()
			controller.changeView(syncView, syncSeq, syncDecisions, nil)

			require.True(t, running.Stopped(), "the view at sequence 11 must not keep running")
			require.Len(t, builder.views, 1)
			restarted := builder.views[0]
			require.Equal(t, uint64(6), restarted.Number)
			require.Equal(t, uint64(3), restarted.LeaderID)
			require.Equal(t, uint64(12), restarted.ProposalSequence)
			require.Equal(t, decisions, restarted.DecisionsInView)
			require.Equal(t, ViewSequence{ViewActive: true, ViewNum: 6, ProposalSeq: 12, DecisionsInView: decisions}, controller.ViewSequences.Load())

			// the same sync result again finds the restarted view running
			controller.changeView(syncView, syncSeq, syncDecisions, nil)
			require.Len(t, builder.views, 1)
		})
	}
}

// TestSyncKeepsWhetherTheDecisionHasACommitView makes sure that the checkpoint a sync sets says whether the signatures
// of the synced decision include a view. They don't for a decision made before commit signatures covered the view.
func TestSyncKeepsWhetherTheDecisionHasACommitView(t *testing.T) {
	commitView := uint64(5)
	for _, test := range []struct {
		description string
		commitView  *uint64
	}{
		{description: "without a commit view"},
		{description: "with a commit view", commitView: &commitView},
	} {
		t.Run(test.description, func(t *testing.T) {
			controller, _, _ := newRunningSyncController(t, 11, 0)
			controller.Verifier = viewInValueVerifier{}
			synchronizer := controller.Synchronizer.(*stubSynchronizer)
			synchronizer.response.Latest.CommitView = test.commitView
			if test.commitView != nil {
				// the checkpoint starts at a decision without a commit view, so the sync has to change it
				checkpoint, _ := controller.Checkpoint.Get()
				controller.Checkpoint.SetDecision(types.Decision{Proposal: types.Proposal{Metadata: checkpoint.GetMetadata()}})
				require.True(t, controller.Checkpoint.WithoutCommitView())
			}

			controller.sync()

			require.Equal(t, test.commitView == nil, controller.Checkpoint.WithoutCommitView())
		})
	}
}

// TestSyncKeepsOnlyTheCertifiedSignatures makes sure that the checkpoint a sync sets keeps only the signatures that
// make the decision's certificate valid, as a node that served the decision can add others. A decision whose signatures
// have no view, or of another verification sequence, keeps its signatures. One whose signatures don't make a valid
// certificate, counting only the signers that are nodes, keeps none.
func TestSyncKeepsOnlyTheCertifiedSignatures(t *testing.T) {
	commitView := uint64(5)
	signatures, certified := dirtyCertificateOfView5()
	withSigner := func(id uint64) (withIt, certifiedWithIt []types.Signature) {
		sig := types.Signature{ID: id, Value: []byte{5}}
		return append(append([]types.Signature(nil), signatures...), sig), append(append([]types.Signature(nil), certified...), sig)
	}
	withNode5, certifiedWithNode5 := withSigner(5)
	withRemovedNode, _ := withSigner(9)
	for _, test := range []struct {
		description          string
		commitView           *uint64
		verificationSequence uint64
		quorum               int               // if not 3
		nodes                []uint64          // if not 1 to 5
		signatures           []types.Signature // if not the dirty certificate
		kept                 []types.Signature
	}{
		{description: "a decision made after the upgrade", commitView: &commitView, kept: certified},
		{description: "a decision whose signatures have no view", kept: signatures},
		{description: "a decision of another verification sequence", commitView: &commitView, verificationSequence: 1, kept: signatures},
		{
			// the node synced the decision itself, so the number of its signatures isn't bounded as when another node
			// sends them
			description: "a decision with more signatures than twice the nodes",
			commitView:  &commitView,
			signatures:  append(append([]types.Signature(nil), signatures...), signatures...),
			kept:        certified,
		},
		{
			// a reconfiguration made the quorum larger, but the verification sequence stayed
			description: "a decision with fewer signers than the quorum",
			commitView:  &commitView,
			quorum:      4,
		},
		{
			description: "a decision with as many signers as a larger quorum",
			commitView:  &commitView,
			quorum:      4,
			signatures:  withNode5,
			kept:        certifiedWithNode5,
		},
		{
			// a node it sends the certificate to drops a signer that isn't a node
			description: "a decision signed by a node that was removed",
			commitView:  &commitView,
			signatures:  withRemovedNode,
			kept:        certified,
		},
		{
			// a reconfiguration removed node 3, and the quorum stayed
			description: "a decision with a quorum only with a node that was removed",
			commitView:  &commitView,
			nodes:       []uint64{1, 2, 4, 5},
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			controller, _, _ := newRunningSyncController(t, 11, 0)
			controller.quorum = 3
			if test.quorum != 0 {
				controller.quorum = test.quorum
			}
			controller.NodesList = []uint64{1, 2, 3, 4, 5}
			if test.nodes != nil {
				controller.NodesList = test.nodes
			}
			controller.Verifier = viewInValueVerifier{verificationSequence: test.verificationSequence}
			synchronizer := controller.Synchronizer.(*stubSynchronizer)
			synchronizer.response.Latest.CommitView = test.commitView
			synchronizer.response.Latest.Signatures = signatures
			if test.signatures != nil {
				synchronizer.response.Latest.Signatures = test.signatures
			}

			controller.sync()

			_, sigs := controller.Checkpoint.Get()
			if test.kept == nil {
				require.Empty(t, sigs)
				return
			}
			require.Equal(t, test.kept, signaturesFromProto(sigs))
		})
	}
}

// TestStartKeepsOnlyTheCertifiedSignatures makes sure that the checkpoint the controller starts at keeps only the
// signatures that make the decision's certificate valid, as the application may restart at a decision it synced.
func TestStartKeepsOnlyTheCertifiedSignatures(t *testing.T) {
	controller := newSyncFixture(t, 10, 5, 10, 5).controller
	controller.Verifier = viewInValueVerifier{}
	controller.currView = &View{Number: 5, abortChan: make(chan struct{})}
	withRecordingBuilder(t, controller)
	signatures, certified := dirtyCertificateOfView5()
	controller.Checkpoint.Set(types.Proposal{Metadata: MarshalOrPanic(&protos.ViewMetadata{LatestSequence: 10, ViewId: 5})}, signatures)

	controller.StartedWG = &sync.WaitGroup{}
	controller.StartedWG.Add(1)
	controller.Start(5, 11, 0, 0, false)
	t.Cleanup(func() {
		controller.close()
		controller.controllerDone.Wait()
	})

	_, sigs := controller.Checkpoint.Get()
	require.Equal(t, certified, signaturesFromProto(sigs))
}

// dirtyCertificateOfView5 returns the signatures of a certificate of view 5 to which a node that served it added
// others, and the signatures that make it valid.
func dirtyCertificateOfView5() (signatures, certified []types.Signature) {
	signatures = []types.Signature{
		{ID: 1, Value: []byte{5}},
		{ID: 2, Value: []byte{5}},
		{ID: 2, Value: []byte{5, 1}}, // a repeated signer
		{ID: 3, Value: []byte{5}},
		{ID: 4, Value: []byte{6}}, // another view
		{ID: 4},                   // doesn't verify
	}
	return signatures, []types.Signature{signatures[0], signatures[1], signatures[3]}
}

// viewInValueVerifier verifies a signature whose value starts with the view it was made in, and rejects one with no
// value, which has no view.
type viewInValueVerifier struct {
	noopVerifier
	verificationSequence uint64
}

func (v viewInValueVerifier) VerificationSequence() uint64 {
	return v.verificationSequence
}

func (viewInValueVerifier) VerifyConsenterSig(signature types.Signature, _ types.Proposal) (uint64, []byte, error) {
	if len(signature.Value) == 0 {
		return 0, nil, errors.New("no commit view")
	}
	return uint64(signature.Value[0]), nil, nil
}

// TestDeliverOfASyncedDecisionKeepsWhetherItHasACommitView makes sure that when a view change delivers a decision the
// node already synced, the checkpoint it sets from the sync again tells a decision whose signatures don't include a
// view.
func TestDeliverOfASyncedDecisionKeepsWhetherItHasACommitView(t *testing.T) {
	decided := types.Proposal{Metadata: MarshalOrPanic(&protos.ViewMetadata{LatestSequence: 5, ViewId: 1})}
	checkpoint := &types.Checkpoint{}
	checkpoint.Set(decided, nil)
	controller := &Controller{
		Logger:       newQuietLogger(),
		Checkpoint:   checkpoint,
		Synchronizer: &stubSynchronizer{response: types.SyncResponse{Latest: types.Decision{Proposal: decided}}},
	}

	(&MutuallyExclusiveDeliver{C: controller}).Deliver(decided, nil)

	require.True(t, checkpoint.WithoutCommitView())
}

// TestDeliverOfASyncedDecisionKeepsOnlyTheCertifiedSignatures makes sure that when a view change delivers a decision
// the node already synced, the checkpoint it sets from the sync keeps only the signatures that make the decision's
// certificate valid.
func TestDeliverOfASyncedDecisionKeepsOnlyTheCertifiedSignatures(t *testing.T) {
	decided := types.Proposal{Metadata: MarshalOrPanic(&protos.ViewMetadata{LatestSequence: 5, ViewId: 5})}
	commitView := uint64(5)
	signatures, certified := dirtyCertificateOfView5()
	checkpoint := &types.Checkpoint{}
	checkpoint.Set(decided, nil)
	controller := &Controller{
		Logger:     newQuietLogger(),
		Checkpoint: checkpoint,
		Verifier:   viewInValueVerifier{},
		quorum:     3,
		NodesList:  []uint64{1, 2, 3, 4},
		Synchronizer: &stubSynchronizer{response: types.SyncResponse{Latest: types.Decision{
			Proposal:   decided,
			CommitView: &commitView,
			Signatures: signatures,
		}}},
	}

	(&MutuallyExclusiveDeliver{C: controller}).Deliver(decided, nil)

	_, sigs := checkpoint.Get()
	require.Equal(t, certified, signaturesFromProto(sigs))
}

// TestChangeViewDoesNotRestartAViewThatIsAhead makes sure that a sync doesn't move a running view back. The view moves
// to its next sequence, and counts its decision, before the controller delivers the decision, so it can be ahead of the
// checkpoint. A view past the sequence the sync returns keeps running, whatever the decisions or the leader. A view at
// that sequence restarts if its own decisions or its leader differ.
func TestChangeViewDoesNotRestartAViewThatIsAhead(t *testing.T) {
	// The checkpoint is at sequence 10, and the sync returns decision 11, so the view is to run at 12. The view at 12
	// or 13 already decided 11, or 11 and 12, but the controller didn't deliver them yet. The leader of view 6 is 3.
	for _, test := range []struct {
		description            string
		viewSeq, viewDecisions uint64
		leader                 uint64 // of the running view
		syncDecisions          uint64
		restarted              bool
	}{
		{description: "at the sequence", viewSeq: 12, leader: 3},
		{description: "at the sequence, other decisions", viewSeq: 12, leader: 3, syncDecisions: 1, restarted: true},
		{description: "at the sequence, a decision not delivered yet", viewSeq: 12, viewDecisions: 1, leader: 3, syncDecisions: 1},
		{description: "at the sequence, more decisions than the sync knows", viewSeq: 12, viewDecisions: 2, leader: 3, syncDecisions: 1},
		{description: "at the sequence, another leader", viewSeq: 12, leader: 4, restarted: true},
		{description: "past the sequence", viewSeq: 13, leader: 3},
		{description: "past the sequence, other decisions", viewSeq: 13, leader: 3, syncDecisions: 1},
		{description: "past the sequence, another leader", viewSeq: 13, leader: 4},
	} {
		t.Run(test.description, func(t *testing.T) {
			controller, running, builder := newRunningSyncController(t, test.viewSeq, 0)
			running.LeaderID = test.leader
			running.DecisionsInView = test.viewDecisions
			controller.ViewSequences.Store(ViewSequence{ViewActive: true, ProposalSeq: test.viewSeq, DecisionsInView: test.viewDecisions})

			controller.changeView(6, 12, test.syncDecisions, nil)

			require.Equal(t, test.restarted, running.Stopped())
			require.Equal(t, test.restarted, len(builder.views) == 1)
		})
	}
}

// TestSyncWithNothingNewKeepsAViewThatIsAhead makes sure that when a sync finds nothing new, restarting the current
// view as the run loop does doesn't restart a view that counted a decision the controller didn't deliver yet.
func TestSyncWithNothingNewKeepsAViewThatIsAhead(t *testing.T) {
	// The checkpoint is at sequence 10. The view decided 11 and is at 12 with 2 decisions, and the controller counted 1.
	// The synchronizer returns decision 10 from view 5, and the others are in view 6.
	controller := newSyncFixture(t, 10, 6, 10, 5).controller
	controller.currDecisionsInView = 1
	running := &View{Number: 6, LeaderID: 3, DecisionsInView: 2, abortChan: make(chan struct{})}
	controller.currView = running
	controller.ViewSequences = &atomic.Value{}
	controller.ViewSequences.Store(ViewSequence{ViewActive: true, ProposalSeq: 12, DecisionsInView: 2})
	builder := &recordingProposerBuilder{viewSequences: controller.ViewSequences}
	controller.ProposerBuilder = builder
	controller.LeaderMonitor = abortTestLeaderMonitor{}

	view, seq, decisions, _ := controller.sync()
	require.Zero(t, view)
	require.Zero(t, seq)
	require.Zero(t, decisions)

	// what the run loop does when the sync has nothing new
	controller.changeView(controller.getCurrentViewNumber(), controller.ViewSequences.Load().(ViewSequence).ProposalSeq, controller.getCurrentDecisionsInView(), nil)
	require.False(t, running.Stopped())
	require.Empty(t, builder.views)
}

// TestSyncOnStartPrunesAStaleInFlightProposal makes sure that the sync when the controller starts removes an in-flight
// proposal that is already decided, also when the decision is of an earlier view and the sync has nothing else to
// report.
func TestSyncOnStartPrunesAStaleInFlightProposal(t *testing.T) {
	// The node restarts in view 6 at sequence 11, and its write ahead log still has the proposal of sequence 10, from
	// view 5, in flight. The synchronizer returns that decision, and the others are in view 6.
	fixture := newSyncFixture(t, 10, 5, 10, 5)
	controller := fixture.controller
	controller.currViewNumber = 0 // not started yet
	controller.Verifier = noopVerifier{}
	controller.InFlight.StoreProposal(types.Proposal{
		Metadata: MarshalOrPanic(&protos.ViewMetadata{ViewId: 5, LatestSequence: 10}),
	})

	view, seq, decisions, _ := controller.syncOnStart(6, 11, 0)
	require.Equal(t, uint64(6), view)
	require.Equal(t, uint64(11), seq)
	require.Zero(t, decisions)
	require.Nil(t, controller.InFlight.InFlightProposal())
}

// newRunningSyncController returns the controller of newSyncFixture, in view 6 with the given decisions in it, at
// sequence 10, and the syncs it runs return sequence 11 from view 5. Its running view, led by node 3, is at the given
// sequence, and the views it starts are built by the returned builder.
func newRunningSyncController(t *testing.T, viewSeq, decisions uint64) (*Controller, *View, *recordingProposerBuilder) {
	controller := newSyncFixture(t, 10, 6, 11, 5).controller
	controller.currDecisionsInView = decisions
	running := &View{Number: 6, LeaderID: 3, DecisionsInView: decisions, abortChan: make(chan struct{})}
	controller.currView = running
	controller.ViewSequences = &atomic.Value{}
	controller.ViewSequences.Store(ViewSequence{ViewActive: true, ProposalSeq: viewSeq, DecisionsInView: decisions})
	builder := &recordingProposerBuilder{viewSequences: controller.ViewSequences}
	controller.ProposerBuilder = builder
	controller.LeaderMonitor = abortTestLeaderMonitor{}
	t.Cleanup(builder.abortAll)

	return controller, running, builder
}

// stateRespondingComm answers the state transfer request of sync() on behalf of
// every other node with the view and sequence the cluster claims to be at.
type stateRespondingComm struct {
	stubComm
	collector *StateCollector
	view      uint64
	seq       uint64
	carried   *protos.Proposal
}

func (c *stateRespondingComm) SendConsensus(targetID uint64, m *protos.Message) {
	if m.GetStateTransferRequest() == nil {
		return
	}

	c.collector.HandleMessage(targetID, &protos.Message{
		Content: &protos.Message_StateTransferResponse{
			StateTransferResponse: &protos.StateTransferResponse{
				ViewNum:  c.view,
				Sequence: c.seq,
				Carried:  c.carried,
			},
		},
	})
}

// syncState records what sync() saves and when.
type syncState struct {
	*StateRecorder
	proposer        *View
	savedAfterAbort bool
	beforeSave      func()
}

func (s *syncState) Save(msg *protos.SavedMessage, truncateTo bool) error {
	if s.proposer != nil && !s.proposer.Stopped() {
		s.savedAfterAbort = false
	}

	if s.beforeSave != nil {
		s.beforeSave()
	}

	return s.StateRecorder.Save(msg, truncateTo)
}

// syncFixture is a Controller whose sync() runs all the way to saving a record
// of the new view, together with the state the test can inspect.
type syncFixture struct {
	controller *Controller
	state      *syncState
}

// newSyncFixture builds a controller that sits at controllerView and
// controllerSeq, and whose synchronizer returns a confirmed decision at syncSeq
// and syncView. The state transfer request is answered with a view one higher
// than syncView and syncSeq+1 as its sequence, which is what makes sync() save a
// record of the new view.
func newSyncFixture(t *testing.T, controllerSeq, controllerView, syncSeq, syncView uint64) *syncFixture {
	t.Helper()

	log := newQuietLogger()

	checkpoint := &types.Checkpoint{}
	checkpoint.Set(types.Proposal{
		Metadata: MarshalOrPanic(&protos.ViewMetadata{
			LatestSequence:  controllerSeq,
			ViewId:          controllerView,
			DecisionsInView: 1,
		}),
	}, []types.Signature{{ID: 1}, {ID: 2}, {ID: 3}})

	collector := &StateCollector{
		SelfID:         1,
		N:              4,
		Logger:         log,
		CollectTimeout: 5 * time.Second,
	}
	collector.Start()
	t.Cleanup(collector.Stop)

	state := &syncState{
		StateRecorder:   &StateRecorder{},
		savedAfterAbort: true,
	}

	controller := &Controller{
		ID:        1,
		N:         4,
		NodesList: []uint64{1, 2, 3, 4},
		Logger:    log,
		Comm: &stateRespondingComm{
			collector: collector,
			view:      syncView + 1,
			seq:       syncSeq + 1,
		},
		Synchronizer: &stubSynchronizer{response: types.SyncResponse{
			Latest: types.Decision{
				Proposal: types.Proposal{
					Metadata: MarshalOrPanic(&protos.ViewMetadata{
						LatestSequence: syncSeq,
						ViewId:         syncView,
					}),
				},
				Signatures: []types.Signature{{ID: 1}, {ID: 2}, {ID: 3}},
			},
			Reconfig: types.ReconfigSync{InReplicatedDecisions: false},
		}},
		Checkpoint:          checkpoint,
		Collector:           collector,
		InFlight:            &InFlightData{},
		ViewChanger:         &ViewChanger{informChan: make(chan uint64, 1)},
		State:               state,
		currViewNumber:      controllerView,
		currDecisionsInView: 1,
	}
	controller.syncChan = make(chan struct{}, 1)

	return &syncFixture{controller: controller, state: state}
}

// TestSyncAbortsViewBeforeSavingNewView covers the write side of the record
// ordering: once the record of the new view is written, the view that was
// running when the sync started must not append anything after it.
func TestSyncAbortsViewBeforeSavingNewView(t *testing.T) {
	const (
		controllerSeq  = uint64(10)
		controllerView = uint64(5)
		syncSeq        = uint64(12)
		syncView       = uint64(6)
	)

	fixture := newSyncFixture(t, controllerSeq, controllerView, syncSeq, syncView)
	proposer := &View{Number: controllerView, abortChan: make(chan struct{})}
	fixture.controller.currView = proposer
	fixture.state.proposer = proposer

	fixture.controller.sync()

	require.True(t, proposer.Stopped(), "the view was not aborted before the new view was saved")
	require.True(t, fixture.state.savedAfterAbort, "the new view was saved before the view stopped")
	require.Len(t, fixture.state.SavedMessages, 1)
	require.NotNil(t, fixture.state.SavedMessages[0].GetNewView())
	require.Equal(t, []bool{false}, fixture.state.TruncateTo)
}

// TestSyncDoesNotMoveToALeftView makes sure that a sync that collects the state of a view the node left, since it sent
// its view data for a later one, neither stops the current view nor saves a record of the left view.
func TestSyncDoesNotMoveToALeftView(t *testing.T) {
	// the node is in view 5 after sequence 10, and the others are in view 6 at sequence 11
	fixture := newSyncFixture(t, 10, 5, 10, 5)
	running := &View{Number: 5, abortChan: make(chan struct{})}
	fixture.controller.currView = running
	fixture.controller.LeaveViewsBelow(7) // the node left views 5 and 6, and sent its view data for view 7

	view, seq, _, carried := fixture.controller.sync()
	require.Equal(t, uint64(5), view, "the sync moved the node to a view it left")
	require.Equal(t, uint64(11), seq)
	require.Nil(t, carried)
	require.False(t, running.Stopped(), "the sync stopped the current view")
	for _, saved := range fixture.state.SavedMessages {
		require.Nil(t, saved.GetNewView(), "the sync saved a record of a view the node left")
	}
}

// TestSyncHoldsViewTransitionLockUntilTheNewViewIsSaved covers the read side
// of the record ordering: while sync() is between the abort and the new view
// record, changeView must not start another view.
func TestSyncHoldsViewTransitionLockUntilTheNewViewIsSaved(t *testing.T) {
	const (
		controllerSeq  = uint64(10)
		controllerView = uint64(5)
		syncSeq        = uint64(12)
		syncView       = uint64(6)
	)

	fixture := newSyncFixture(t, controllerSeq, controllerView, syncSeq, syncView)
	proposer := &View{Number: controllerView, abortChan: make(chan struct{})}
	fixture.controller.currView = proposer
	fixture.state.proposer = proposer

	saveStarted := make(chan struct{})
	saveRelease := make(chan struct{})
	fixture.state.beforeSave = func() {
		close(saveStarted)
		<-saveRelease
	}

	synced := make(chan struct{})
	go func() {
		fixture.controller.sync()
		close(synced)
	}()

	select {
	case <-saveStarted:
	case <-time.After(time.Second):
		t.Fatal("sync did not reach the new view record")
	}

	changed := make(chan struct{})
	go func() {
		fixture.controller.changeView(0, 0, 0, nil)
		close(changed)
	}()

	select {
	case <-changed:
		t.Fatal("changeView returned while sync held the view transition lock")
	case <-time.After(50 * time.Millisecond):
	}

	close(saveRelease)

	select {
	case <-changed:
	case <-time.After(time.Second):
		t.Fatal("changeView did not continue after sync saved the new view")
	}

	select {
	case <-synced:
	case <-time.After(time.Second):
		t.Fatal("sync did not finish")
	}
}

// TestSyncIntoANewViewCarriesItsProposal makes sure that a node that enters a new view from the state of the other
// nodes starts it with the proposal they carried into it at that sequence.
func TestSyncIntoANewViewCarriesItsProposal(t *testing.T) {
	// The node is in view 5 at sequence 11, and the others are in view 6 at sequence 11, with a carried proposal.
	carried := newCarriedProposal(11, 1)
	newController := func(t *testing.T) (*Controller, *recordingProposerBuilder) {
		controller := newSyncFixture(t, 10, 5, 10, 5).controller
		controller.Comm.(*stateRespondingComm).carried = proposalToProto(*carried)
		controller.Verifier = viewInValueVerifier{}
		controller.currView = &View{Number: 5, abortChan: make(chan struct{})}
		return controller, withRecordingBuilder(t, controller)
	}

	t.Run("in the view of the node", func(t *testing.T) {
		controller, _ := newController(t)
		controller.Comm.(*stateRespondingComm).view = 5
		view, _, _, syncCarried := controller.sync()
		require.Equal(t, uint64(5), view)
		require.Nil(t, syncCarried, "only a node that enters a view from the state of the others takes its carried proposal")
	})

	t.Run("past the carried sequence", func(t *testing.T) {
		// the synchronizer returns a decision at sequence 10, while the node already decided 12
		controller := newSyncFixture(t, 12, 5, 10, 5).controller
		controller.Comm.(*stateRespondingComm).carried = proposalToProto(*carried)
		controller.Verifier = viewInValueVerifier{}
		controller.currView = &View{Number: 5, abortChan: make(chan struct{})}
		_, _, _, syncCarried := controller.sync()
		require.Nil(t, syncCarried, "the carried proposal is for a sequence the node already decided")
	})

	t.Run("on start past the carried sequence", func(t *testing.T) {
		controller, _ := newController(t)
		view, seq, _, syncCarried := controller.syncOnStart(5, 12, 0)
		require.Equal(t, uint64(6), view)
		require.Equal(t, uint64(12), seq)
		require.Nil(t, syncCarried, "the view doesn't start at the carried sequence")
	})

	t.Run("the run loop", func(t *testing.T) {
		controller, builder := newController(t)
		controller.leaderToken = make(chan struct{}, 1)
		controller.stopChan = make(chan struct{})
		stop := startRunLoop(t, controller)

		controller.syncChan <- struct{}{}
		require.Eventually(t, func() bool { return len(builder.carriedProposals()) == 1 }, time.Minute, 10*time.Millisecond)
		stop()
		require.Equal(t, []*types.Proposal{carried}, builder.carriedProposals())
		require.Equal(t, []uint64{6}, builder.started())
		require.Equal(t, carried, controller.ViewSequences.Load().(ViewSequence).Carried, "the node reports the carried proposal")
	})

	t.Run("Start", func(t *testing.T) {
		controller, builder := newController(t)
		controller.StartedWG = &sync.WaitGroup{}
		controller.StartedWG.Add(1)
		controller.Start(5, 11, 0, 0, true)
		t.Cleanup(func() {
			controller.close()
			controller.controllerDone.Wait()
		})

		require.Equal(t, []*types.Proposal{carried}, builder.carriedProposals(), "the view started on sync must start with the carried proposal")
		require.Equal(t, []uint64{6}, builder.started())
		require.Equal(t, ViewSequence{ViewActive: true, ViewNum: 6, ProposalSeq: 11, Carried: carried}, controller.ViewSequences.Load())
	})
}

// TestSyncIntoACarriedViewWritesNoNewViewRecord makes sure that a node that syncs into a view with a carried proposal
// writes no new view record, which doesn't hold the proposal, so that a restart doesn't start the view without it. The
// pre-prepare that the view saves for the carried proposal is the record of the new view.
func TestSyncIntoACarriedViewWritesNoNewViewRecord(t *testing.T) {
	for _, test := range []struct {
		description string
		carried     *types.Proposal
		newView     bool
	}{
		{description: "with a carried proposal", carried: newCarriedProposal(11, 1)},
		{description: "without one", newView: true},
	} {
		t.Run(test.description, func(t *testing.T) {
			// The node is in view 5 at sequence 11, and the others are in view 6 at sequence 11.
			fixture := newSyncFixture(t, 10, 5, 10, 5)
			if test.carried != nil {
				fixture.controller.Comm.(*stateRespondingComm).carried = proposalToProto(*test.carried)
			}
			fixture.controller.Verifier = noopVerifier{}
			fixture.controller.currView = &View{Number: 5, abortChan: make(chan struct{})}

			view, seq, _, carried := fixture.controller.sync()
			require.Equal(t, uint64(6), view)
			require.Equal(t, uint64(11), seq)
			require.Equal(t, test.carried, carried)

			var newViews int
			for _, saved := range fixture.state.SavedMessages {
				if saved.GetNewView() != nil {
					newViews++
				}
			}
			if test.newView {
				require.Equal(t, 1, newViews)
			} else {
				require.Zero(t, newViews, "the node wrote a new view record without the carried proposal")
			}
		})
	}
}

// TestASyncWithAReconfigKeepsTheView makes sure that a sync that brings a reconfiguration doesn't move the controller
// to the view it collected, from the run loop and on start, where the view starts at the checkpoint.
func TestASyncWithAReconfigKeepsTheView(t *testing.T) {
	// The node is in view 5 after sequence 10, and the synchronizer brings a reconfiguration decided at syncSeq in view
	// 5. The others are in view 6 at the next sequence, which they started with a carried proposal.
	newController := func(t *testing.T, syncSeq uint64) (*Controller, *syncState, *recordingProposerBuilder) {
		fixture := newSyncFixture(t, 10, 5, syncSeq, 5)
		controller := fixture.controller
		controller.Synchronizer.(*stubSynchronizer).response.Reconfig.InReplicatedDecisions = true
		controller.Comm.(*stateRespondingComm).carried = proposalToProto(*newCarriedProposal(syncSeq+1, 1))
		controller.Verifier = noopVerifier{}
		controller.currView = &View{Number: 5, abortChan: make(chan struct{})}
		controller.stopChan = make(chan struct{})
		controller.ViewChanger.stopChan = make(chan struct{})
		return controller, fixture.state, withRecordingBuilder(t, controller)
	}

	t.Run("sync", func(t *testing.T) {
		controller, state, _ := newController(t, 10)
		view, seq, _, carried := controller.sync()
		require.Equal(t, uint64(5), view)
		require.Equal(t, uint64(11), seq)
		require.Nil(t, carried)
		for _, saved := range state.SavedMessages {
			require.Nil(t, saved.GetNewView(), "the sync saved a new view record")
		}
	})

	t.Run("the run loop", func(t *testing.T) {
		controller, _, builder := newController(t, 10)
		controller.leaderToken = make(chan struct{}, 1)
		done := make(chan struct{})
		go func() {
			controller.run()
			close(done)
		}()

		controller.syncChan <- struct{}{}
		select {
		case <-done:
		case <-time.After(time.Minute):
			t.Fatal("the run loop did not stop after the sync closed the controller")
		}
		require.Empty(t, builder.built(), "the controller started a view after the sync closed it")
		require.Equal(t, uint64(5), controller.ViewNumber())
	})

	t.Run("on start", func(t *testing.T) {
		// the sync also brings decisions up to sequence 12, the third of view 5
		controller, _, _ := newController(t, 12)
		controller.Synchronizer.(*stubSynchronizer).response.Latest.Proposal.Metadata = MarshalOrPanic(&protos.ViewMetadata{
			LatestSequence: 12, ViewId: 5, DecisionsInView: 2,
		})
		view, seq, decisions, carried := controller.syncOnStart(5, 11, 1)
		require.Equal(t, uint64(5), view)
		require.Equal(t, uint64(13), seq, "the view starts at the sequence of the checkpoint")
		require.Equal(t, uint64(3), decisions, "with the decisions of the checkpoint")
		require.Nil(t, carried)
	})
}

// TestASyncWithAReconfigLeavesTheCheckpointToStart makes sure that neither sync path certifies a checkpoint synced past
// a reconfiguration with the nodes and the quorum from before it. The controller that starts next certifies it with
// the new ones.
func TestASyncWithAReconfigLeavesTheCheckpointToStart(t *testing.T) {
	signedBy := func(ids ...uint64) []types.Signature {
		signatures := make([]types.Signature, 0, len(ids))
		for _, id := range ids {
			signatures = append(signatures, types.Signature{ID: id, Value: []byte{5}})
		}
		return signatures
	}
	commitView := uint64(5)
	for _, test := range []struct {
		description string
		nodes       []uint64 // before the reconfiguration
		signatures  []types.Signature
	}{
		{description: "nodes were added", nodes: []uint64{1, 2, 3, 4}, signatures: signedBy(3, 4, 5, 6, 7)},
		{description: "nodes were removed", nodes: []uint64{1, 2, 3, 4, 5, 6, 7}, signatures: signedBy(1, 2, 3)},
	} {
		quorum, _ := computeQuorum(uint64(len(test.nodes)))
		t.Run(test.description+", sync", func(t *testing.T) {
			controller := newSyncFixture(t, 10, 5, 11, 5).controller
			synchronizer := controller.Synchronizer.(*stubSynchronizer)
			synchronizer.response.Reconfig.InReplicatedDecisions = true
			synchronizer.response.Latest.CommitView = &commitView
			synchronizer.response.Latest.Signatures = test.signatures
			controller.Verifier = viewInValueVerifier{}
			controller.NodesList, controller.quorum = test.nodes, quorum
			controller.currView = &View{Number: 5, abortChan: make(chan struct{})}
			controller.stopChan = make(chan struct{})
			controller.ViewChanger.stopChan = make(chan struct{})
			withRecordingBuilder(t, controller)

			controller.sync()

			_, sigs := controller.Checkpoint.Get()
			require.Equal(t, test.signatures, signaturesFromProto(sigs))
		})
		t.Run(test.description+", deliver of a synced decision", func(t *testing.T) {
			decided := types.Proposal{Metadata: MarshalOrPanic(&protos.ViewMetadata{LatestSequence: 5, ViewId: 5})}
			checkpoint := &types.Checkpoint{}
			checkpoint.Set(decided, nil)
			controller := &Controller{
				Logger:     newQuietLogger(),
				Checkpoint: checkpoint,
				Verifier:   viewInValueVerifier{},
				quorum:     quorum,
				NodesList:  test.nodes,
				Synchronizer: &stubSynchronizer{response: types.SyncResponse{
					Latest:   types.Decision{Proposal: decided, CommitView: &commitView, Signatures: test.signatures},
					Reconfig: types.ReconfigSync{InReplicatedDecisions: true},
				}},
				stopChan: make(chan struct{}),
			}

			(&MutuallyExclusiveDeliver{C: controller}).Deliver(decided, nil)

			_, sigs := checkpoint.Get()
			require.Equal(t, test.signatures, signaturesFromProto(sigs))
			require.True(t, controller.stopped(), "the reconfiguration didn't close the controller")
		})
	}
}

// recordingComm records the messages sent to other nodes.
type recordingComm struct {
	stubComm
	sent []*protos.Message
}

func (c *recordingComm) SendConsensus(_ uint64, m *protos.Message) { c.sent = append(c.sent, m) }

// TestDeliverOfAClosedControllerDoesNothing makes sure that a delivery that waited for syncLock while a reconfiguration
// closed the controller neither delivers nor syncs: a second reconfiguration would block the view changer on
// Consensus, which waits for the view changer to stop.
func TestDeliverOfAClosedControllerDoesNothing(t *testing.T) {
	for _, latest := range []uint64{4, 5} { // a delivery, and a sync, since the checkpoint is at sequence 5
		controller := &Controller{
			Logger:     newQuietLogger(),
			Checkpoint: &types.Checkpoint{},
			Application: applicationFunc(func(types.Proposal, []types.Signature) types.Reconfig {
				t.Fatal("a closed controller delivered")
				return types.Reconfig{}
			}),
			Synchronizer: synchronizerFunc(func() types.SyncResponse {
				t.Fatal("a closed controller synced")
				return types.SyncResponse{}
			}),
			stopChan: make(chan struct{}),
		}
		controller.Checkpoint.Set(types.Proposal{Metadata: MarshalOrPanic(&protos.ViewMetadata{LatestSequence: latest})}, nil)
		controller.close()

		reconfig := (&MutuallyExclusiveDeliver{C: controller}).Deliver(types.Proposal{Metadata: MarshalOrPanic(&protos.ViewMetadata{LatestSequence: 5})}, nil)
		require.False(t, reconfig.InLatestDecision)
	}
}

// TestStateTransferResponseCarriesTheProposal makes sure that a node answers a state request with the view and sequence
// its view published, and the proposal the view carried into that sequence, if any.
func TestStateTransferResponseCarriesTheProposal(t *testing.T) {
	carried := newCarriedProposal(11, 1)
	for _, test := range []struct {
		description string
		carried     *types.Proposal
	}{
		{description: "with a carried proposal", carried: carried},
		{description: "without one"},
	} {
		t.Run(test.description, func(t *testing.T) {
			comm := &recordingComm{}
			controller := &Controller{Comm: comm, ViewSequences: &atomic.Value{}, currViewNumber: 7} // the view changed since
			controller.ViewSequences.Store(ViewSequence{ViewActive: true, ViewNum: 6, ProposalSeq: 11, Carried: test.carried})

			controller.respondToStateTransferRequest(2)
			require.Len(t, comm.sent, 1)
			response := comm.sent[0].GetStateTransferResponse()
			require.Equal(t, uint64(6), response.GetViewNum())
			require.Equal(t, uint64(11), response.GetSequence())
			if test.carried == nil {
				require.Nil(t, response.GetCarried())
			} else {
				require.Equal(t, *test.carried, proposalFromProto(response.GetCarried()))
			}
		})
	}
}

// votingVerifier accepts every proposal, and every commit signature as one of view 1.
type votingVerifier struct {
	acceptingVerifier
}

func (votingVerifier) VerifyConsenterSig(types.Signature, types.Proposal) (uint64, []byte, error) {
	return 1, nil, nil
}

func (votingVerifier) AuxiliaryData([]byte) []byte { return nil }

// fixedSigner signs every proposal with the same signature of the given node.
type fixedSigner struct {
	noopSigner
	id uint64
}

func (s fixedSigner) SignProposal(types.ProposalInView, []byte) *types.Signature {
	return &types.Signature{ID: s.id, Value: []byte{byte(s.id)}}
}

// decisionRecorder passes every decision of a view to the test.
type decisionRecorder chan types.Proposal

func (d decisionRecorder) Decide(proposal types.Proposal, _ []types.Signature, _ []types.RequestInfo) {
	d <- proposal
}

// complaintRecorder passes every complaint of a view to the test, and its syncs do nothing.
type complaintRecorder chan uint64

func (c complaintRecorder) Complain(view uint64, _ bool) { c <- view }

func (complaintRecorder) Sync() {}

// newRestartingController returns a controller in view 1, led by node 2, whose views are built by a ProposalMaker that
// saves to a write ahead log and shares the in-flight data with them, as in a node, and the channels the views
// broadcast, decide and complain to.
func newRestartingController(t *testing.T, id uint64) (*Controller, chan *protos.Message, decisionRecorder, complaintRecorder) {
	controller, _ := newCarryingController(t)
	controller.ID = id
	controller.currViewNumber = 1
	controller.quorum = 3
	controller.InFlight = &InFlightData{}
	comm := &broadcastingComm{sent: make(chan *protos.Message, 100)}
	decisions := make(decisionRecorder, 10)
	complaints := make(complaintRecorder, 10)
	controller.ProposerBuilder = &ProposalMaker{
		Checkpoint:      controller.Checkpoint,
		State:           &PersistedState{InFlightProposal: controller.InFlight, Logger: controller.Logger, WAL: &appendingWAL{}},
		InFlight:        controller.InFlight,
		Logger:          controller.Logger,
		Comm:            comm,
		Verifier:        votingVerifier{},
		Signer:          fixedSigner{id: id},
		SelfID:          id,
		Decider:         decisions,
		FailureDetector: complaints,
		Sync:            complaints,
		MetricsView:     api.NewMetricsView(&disabled.Provider{}),
		ViewSequences:   controller.ViewSequences,
		N:               4,
		NodesList:       []uint64{1, 2, 3, 4},
		InMsqQSize:      100,
	}
	t.Cleanup(func() { controller.currView.Abort() })

	return controller, comm.sent, decisions, complaints
}

// proposalInView1 returns a proposal of view 1 at sequence 5 with the given payload.
func proposalInView1(payload byte) types.Proposal {
	return types.Proposal{
		Payload:  []byte{payload},
		Metadata: MarshalOrPanic(&protos.ViewMetadata{ViewId: 1, LatestSequence: 5}),
	}
}

func prePrepareInView1(proposal types.Proposal) *protos.Message {
	return &protos.Message{Content: &protos.Message_PrePrepare{
		PrePrepare: &protos.PrePrepare{View: 1, Seq: 5, Proposal: proposalToProto(proposal)},
	}}
}

func prepareInView1(proposal types.Proposal) *protos.Message {
	return &protos.Message{Content: &protos.Message_Prepare{
		Prepare: &protos.Prepare{View: 1, Seq: 5, Digest: proposal.Digest()},
	}}
}

func commitInView1(proposal types.Proposal, signer uint64) *protos.Message {
	return &protos.Message{Content: &protos.Message_Commit{
		Commit: &protos.Commit{
			View: 1, Seq: 5, Digest: proposal.Digest(),
			Signature: &protos.Signature{Signer: signer, Value: []byte{byte(signer)}},
		},
	}}
}

// nextVote returns the next prepare or commit that the view broadcasts.
func nextVote(t *testing.T, broadcast <-chan *protos.Message) *protos.Message {
	t.Helper()
	for {
		select {
		case m := <-broadcast:
			if m.GetPrepare() != nil || m.GetCommit() != nil {
				return m
			}
		case <-time.After(time.Minute):
			require.Fail(t, "the view sent no vote")
			return nil
		}
	}
}

// TestRestartedViewKeepsItsProposal makes sure that a view that is restarted at the view and sequence where it is in
// the middle of a proposal goes on with that proposal, as a view restored from the write ahead log does. The controller
// restarts a view like this when a view change it joined stopped the view and didn't complete, and the sync after its
// timeout found nothing newer. The view sends its vote for the proposal again, decides it, and doesn't vote for
// another proposal of the leader there.
func TestRestartedViewKeepsItsProposal(t *testing.T) {
	first, second := proposalInView1(1), proposalInView1(2)

	for _, phase := range []Phase{PROPOSED, PREPARED} {
		t.Run(phase.String(), func(t *testing.T) {
			controller, broadcast, decisions, complaints := newRestartingController(t, 3)
			controller.startView(5, nil)

			controller.currView.HandleMessage(2, prePrepareInView1(first))
			vote := nextVote(t, broadcast)
			require.Equal(t, prepareInView1(first).GetPrepare().GetDigest(), vote.GetPrepare().GetDigest())
			if phase == PREPARED {
				controller.currView.HandleMessage(1, prepareInView1(first))
				controller.currView.HandleMessage(2, prepareInView1(first))
				vote = nextVote(t, broadcast)
				require.NotNil(t, vote.GetCommit())
			}

			// The view change stops the view without leaving it, and the sync after its timeout finds nothing newer, so
			// the run loop restarts the view where it is.
			controller.AbortView(1, nil)
			controller.changeView(1, controller.runningViewSequence().ProposalSeq, controller.getCurrentDecisionsInView(), nil)

			controller.currView.HandleMessage(2, prePrepareInView1(second))
			for _, sender := range []uint64{1, 2} {
				controller.currView.HandleMessage(sender, prepareInView1(first))
				controller.currView.HandleMessage(sender, commitInView1(first, sender))
			}
			var voted bool
			for {
				select {
				case decided := <-decisions:
					require.True(t, sameProposal(first, decided), "the restarted view decided another proposal")
					// the view sent its votes before it decided, but the test may not have read them yet
					for len(broadcast) > 0 {
						m := <-broadcast
						require.NotEqual(t, second.Digest(), m.GetPrepare().GetDigest(), "the restarted view voted for another proposal")
						voted = voted || proto.Equal(vote, m)
					}
					require.True(t, voted, "the restarted view did not send its vote again")
					return
				case m := <-broadcast:
					require.NotEqual(t, second.Digest(), m.GetPrepare().GetDigest(), "the restarted view voted for another proposal")
					voted = voted || proto.Equal(vote, m)
				case <-complaints:
					require.Fail(t, "the restarted view complained about the leader")
				case <-time.After(time.Minute):
					require.Fail(t, "the restarted view did not decide its proposal")
				}
			}
		})
	}
}

// TestRestartedLeaderKeepsItsProposal makes sure that the leader of a view that is restarted at the view and sequence
// where it is in the middle of its own proposal doesn't take the leader token, so it doesn't propose another proposal
// there.
func TestRestartedLeaderKeepsItsProposal(t *testing.T) {
	controller, broadcast, _, _ := newRestartingController(t, 2)
	controller.startView(5, nil)
	require.Len(t, controller.leaderToken, 1)
	<-controller.leaderToken

	controller.currView.Propose(proposalInView1(1))
	require.NotNil(t, nextVote(t, broadcast).GetPrepare())

	controller.AbortView(1, nil)
	controller.changeView(1, controller.runningViewSequence().ProposalSeq, controller.getCurrentDecisionsInView(), nil)
	require.Empty(t, controller.leaderToken, "the restarted leader takes the token to propose again")
}

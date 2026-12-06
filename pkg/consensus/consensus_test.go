// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package consensus

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	algorithm "github.com/hyperledger/SmartBFT/internal/bft"
	"github.com/hyperledger/SmartBFT/internal/bft/mocks"
	bft "github.com/hyperledger/SmartBFT/pkg/api"
	"github.com/hyperledger/SmartBFT/pkg/metrics/disabled"
	"github.com/hyperledger/SmartBFT/pkg/types"
	"github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// TestComplainDoesNotBlockDuringReconfiguration covers the shutdown deadlock:
// a reconfiguration holds consensusLock and waits for the views to stop, while
// a view calls Complain and waits for that lock.
func TestComplainDoesNotBlockDuringReconfiguration(t *testing.T) {
	consensus := &Consensus{viewChanger: &algorithm.ViewChanger{}}

	consensus.consensusLock.Lock()
	defer consensus.consensusLock.Unlock()

	done := make(chan struct{})
	go func() {
		consensus.Complain(1, true)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Complain blocked while a reconfiguration held the lock")
	}
}

func TestSetViewAndSeqUsesTheTrailingProposalView(t *testing.T) {
	logger := zap.NewNop().Sugar()

	for _, testCase := range []struct {
		description       string
		proposalView      uint64
		proposalDecisions uint64
		carriedTo         uint64 // the view the proposal was carried into, if not 0
		expectedView      uint64
		expectedDecisions uint64
	}{
		{
			description:       "newer view in the proposal record",
			proposalView:      1,
			proposalDecisions: 5,
			expectedView:      1,
			expectedDecisions: 5,
		},
		{
			description:       "same view as the application metadata",
			proposalView:      0,
			proposalDecisions: 5,
			expectedView:      0,
			expectedDecisions: 3,
		},
		{
			description:       "proposal carried into a later view",
			proposalView:      1,
			proposalDecisions: 5,
			carriedTo:         2,
			expectedView:      2,
			expectedDecisions: 0,
		},
	} {
		t.Run(testCase.description, func(t *testing.T) {
			prePrepareView := testCase.proposalView
			if testCase.carriedTo != 0 {
				prePrepareView = testCase.carriedTo
			}
			proposal := &smartbftprotos.SavedMessage{
				Content: &smartbftprotos.SavedMessage_ProposedRecord{
					ProposedRecord: &smartbftprotos.ProposedRecord{
						PrePrepare: &smartbftprotos.PrePrepare{
							Seq:  11,
							View: prePrepareView,
							Proposal: &smartbftprotos.Proposal{
								Metadata: algorithm.MarshalOrPanic(&smartbftprotos.ViewMetadata{
									ViewId:          testCase.proposalView,
									LatestSequence:  11,
									DecisionsInView: testCase.proposalDecisions,
								}),
							},
						},
					},
				},
			}

			consensus := &Consensus{
				Logger: logger,
				state: &algorithm.PersistedState{
					Entries: [][]byte{algorithm.MarshalOrPanic(proposal)},
					Logger:  logger,
				},
			}

			// The application metadata is at sequence 10 with 2 decisions, so
			// setViewAndSeq starts with 3 decisions and the view from metadata.
			view, seq, dec, _ := consensus.setViewAndSeq(0, 10, 2)
			require.Equal(t, testCase.expectedView, view)
			require.Equal(t, uint64(10), seq)
			require.Equal(t, testCase.expectedDecisions, dec)
		})
	}
}

// TestSetViewAndSeqWithACarriedProposal makes sure that a node restarts in the view a proposal was carried into, which
// keeps the metadata of the view it was proposed in, whether the proposal is still in flight or already decided. The
// proposal doesn't count as a decision in that view, so the node restarts with none, but the next proposal of that
// view counts. A node whose last record is the decided proposal, carried into that view, restarts at its sequence, so
// that it votes for it there again.
func TestSetViewAndSeqWithACarriedProposal(t *testing.T) {
	logger := zap.NewNop().Sugar()
	// proposed at sequence 11 in view 5, after 5 decisions in it, and carried into view 6
	carried := &smartbftprotos.SavedMessage{
		Content: &smartbftprotos.SavedMessage_ProposedRecord{
			ProposedRecord: &smartbftprotos.ProposedRecord{
				PrePrepare: &smartbftprotos.PrePrepare{
					Seq:  11,
					View: 6,
					Proposal: &smartbftprotos.Proposal{
						Metadata: algorithm.MarshalOrPanic(&smartbftprotos.ViewMetadata{
							ViewId:          5,
							LatestSequence:  11,
							DecisionsInView: 5,
						}),
					},
				},
			},
		},
	}
	commit := &smartbftprotos.SavedMessage{
		Content: &smartbftprotos.SavedMessage_Commit{
			Commit: &smartbftprotos.Message{
				Content: &smartbftprotos.Message_Commit{Commit: &smartbftprotos.Commit{Seq: 11, View: 6}},
			},
		},
	}
	newView := &smartbftprotos.SavedMessage{
		Content: &smartbftprotos.SavedMessage_NewView{
			NewView: &smartbftprotos.ViewMetadata{ViewId: 6, LatestSequence: 10},
		},
	}
	// the first proposal of view 6, at sequence 12, after the carried one
	proposedInView6 := &smartbftprotos.SavedMessage{
		Content: &smartbftprotos.SavedMessage_ProposedRecord{
			ProposedRecord: &smartbftprotos.ProposedRecord{
				PrePrepare: &smartbftprotos.PrePrepare{
					Seq:  12,
					View: 6,
					Proposal: &smartbftprotos.Proposal{
						Metadata: algorithm.MarshalOrPanic(&smartbftprotos.ViewMetadata{ViewId: 6, LatestSequence: 12}),
					},
				},
			},
		},
	}
	commitInView6 := &smartbftprotos.SavedMessage{
		Content: &smartbftprotos.SavedMessage_Commit{
			Commit: &smartbftprotos.Message{
				Content: &smartbftprotos.Message_Commit{Commit: &smartbftprotos.Commit{Seq: 12, View: 6}},
			},
		},
	}

	carriedProposal := carried.GetProposedRecord().GetPrePrepare().GetProposal()

	for _, test := range []struct {
		description       string
		WALContent        []*smartbftprotos.SavedMessage
		view, seq         uint64 // of the last decision of the application
		decisions         uint64
		lastDecision      *smartbftprotos.Proposal // if it is the carried proposal
		restartsAtIt      bool                     // the node restarts at the sequence of its last decision
		expectedDecisions uint64
	}{
		{
			description:       "in flight",
			WALContent:        []*smartbftprotos.SavedMessage{carried},
			view:              5,
			seq:               10,
			decisions:         4,
			expectedDecisions: 0,
		},
		{
			description:       "decided",
			WALContent:        []*smartbftprotos.SavedMessage{carried, commit},
			view:              5,
			seq:               11,
			decisions:         5,
			lastDecision:      carriedProposal,
			restartsAtIt:      true,
			expectedDecisions: 0,
		},
		{
			description:       "decided, with only the pre-prepare in the view",
			WALContent:        []*smartbftprotos.SavedMessage{carried},
			view:              5,
			seq:               11,
			decisions:         5,
			lastDecision:      carriedProposal,
			restartsAtIt:      true,
			expectedDecisions: 0,
		},
		{
			description:       "decided, after a new view record that the write ahead log kept",
			WALContent:        []*smartbftprotos.SavedMessage{newView, carried, commit},
			view:              5,
			seq:               11,
			decisions:         5,
			lastDecision:      carriedProposal,
			restartsAtIt:      true,
			expectedDecisions: 0,
		},
		{
			description:       "the next proposal of the view decided",
			WALContent:        []*smartbftprotos.SavedMessage{proposedInView6, commitInView6},
			view:              6,
			seq:               12,
			decisions:         0,
			expectedDecisions: 1,
		},
		{
			description:       "decided through a sync after a new view record",
			WALContent:        []*smartbftprotos.SavedMessage{newView},
			view:              5,
			seq:               11,
			decisions:         5,
			lastDecision:      carriedProposal,
			expectedDecisions: 0,
		},
		{
			description:       "the next proposal of the view decided through a sync after a new view record",
			WALContent:        []*smartbftprotos.SavedMessage{newView},
			view:              6,
			seq:               12,
			decisions:         0,
			expectedDecisions: 1,
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			entries := make([][]byte, 0, len(test.WALContent))
			for _, record := range test.WALContent {
				entries = append(entries, algorithm.MarshalOrPanic(record))
			}
			consensus := &Consensus{
				Logger:     logger,
				state:      &algorithm.PersistedState{Entries: entries, Logger: logger},
				checkpoint: &types.Checkpoint{},
			}
			consensus.checkpoint.Set(types.Proposal{
				Header:   test.lastDecision.GetHeader(),
				Payload:  test.lastDecision.GetPayload(),
				Metadata: test.lastDecision.GetMetadata(),
			}, nil)

			view, seq, dec, _ := consensus.setViewAndSeq(test.view, test.seq, test.decisions)
			require.Equal(t, uint64(6), view)
			require.Equal(t, test.seq, seq)
			if test.restartsAtIt {
				require.Equal(t, seq-1, consensus.restartSequence(seq))
				require.Equal(t, seq-1, consensus.restartSequence(seq+1), "the node doesn't restart at its decision")
			} else {
				require.Equal(t, seq, consensus.restartSequence(seq))
			}
			require.Equal(t, test.expectedDecisions, dec)
		})
	}
}

// TestSetViewAndSeqDoesNotStartALeftView makes sure that a node whose write ahead log ends with a view change record
// starts in the view it left, restores the view change, and that the controller then doesn't run that view.
func TestSetViewAndSeqDoesNotStartALeftView(t *testing.T) {
	logger := zap.NewNop().Sugar()

	viewChange := &smartbftprotos.SavedMessage{
		Content: &smartbftprotos.SavedMessage_ViewChange{
			ViewChange: &smartbftprotos.ViewChange{NextView: 3}, // the view the node left
		},
	}
	// the view is built, but not started
	proposer := &mocks.Proposer{}
	proposer.On("Start").Maybe()
	proposer.On("Abort").Maybe() // if it was started, the controller aborts it when it stops
	builder := &mocks.ProposerBuilder{}
	builder.On("NewProposer", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(proposer, algorithm.Phase(algorithm.COMMITTED), (*types.Proposal)(nil))
	leaderMonitor := &mocks.LeaderMonitor{}
	leaderMonitor.On("ChangeRole", mock.Anything, mock.Anything, mock.Anything)
	leaderMonitor.On("Close")
	batcher := &mocks.Batcher{}
	batcher.On("Close")
	pool := &mocks.RequestPool{}
	pool.On("Close")
	var started sync.WaitGroup
	started.Add(1)

	consensus := &Consensus{
		Logger:      logger,
		viewChanger: &algorithm.ViewChanger{},
		controller: &algorithm.Controller{
			Logger:          logger,
			N:               4,
			NodesList:       []uint64{1, 2, 3, 4},
			Checkpoint:      &types.Checkpoint{},
			ProposerBuilder: builder,
			LeaderMonitor:   leaderMonitor,
			Batcher:         batcher,
			RequestPool:     pool,
			ViewSequences:   &atomic.Value{},
			StartedWG:       &started,
		},
		state: &algorithm.PersistedState{
			Entries: [][]byte{algorithm.MarshalOrPanic(viewChange)},
			Logger:  logger,
		},
	}

	view, seq, dec, restore := consensus.setViewAndSeq(2, 10, 2)
	require.Equal(t, uint64(3), view)
	require.True(t, restore, "the view change is not restored")

	consensus.controller.Start(view, seq+1, dec, 1, false)
	defer consensus.controller.Stop()
	builder.AssertNumberOfCalls(t, "NewProposer", 1)
	proposer.AssertNotCalled(t, "Start")
	leaderMonitor.AssertCalled(t, "ChangeRole", algorithm.Follower, uint64(3), mock.Anything)
}

// TestNewProposerWiresTheView makes sure that the views get the in-flight proposal that the persisted state and the
// view changer use, so that a view knows whether a proposal it gets is already prepared, and the proposal carried into
// them.
func TestNewProposerWiresTheView(t *testing.T) {
	logger := zap.NewNop().Sugar()
	inFlight := &algorithm.InFlightData{}
	consensus := &Consensus{
		Logger:     logger,
		Metrics:    bft.NewMetrics(&disabled.Provider{}),
		inFlight:   inFlight,
		checkpoint: &types.Checkpoint{},
		state:      &algorithm.PersistedState{InFlightProposal: inFlight, Logger: logger},
		controller: &algorithm.Controller{ViewSequences: &atomic.Value{}},
	}

	carried := &types.Proposal{Payload: []byte{1}, Metadata: algorithm.MarshalOrPanic(&smartbftprotos.ViewMetadata{LatestSequence: 1})}
	view, _, _ := consensus.proposalMaker().NewProposer(1, 1, 0, 0, 3, carried)
	require.Same(t, inFlight, view.(*algorithm.View).InFlight)
	require.Same(t, carried, view.(*algorithm.View).Carried)
}

func TestViewAfterReconfig(t *testing.T) {
	for _, test := range []struct {
		description                                   string
		view, decisions, controllerView, minStartView uint64
		restore                                       bool
		expectedView, expectedDecisions               uint64
		expectedRestore                               bool
	}{
		{
			description: "in the view of the checkpoint",
			view:        2, decisions: 3, controllerView: 2, minStartView: 2,
			expectedView: 2, expectedDecisions: 3,
		},
		{
			description: "a view change restored from the write ahead log",
			view:        2, decisions: 3, restore: true, controllerView: 2, minStartView: 2,
			expectedView: 2, expectedDecisions: 3, expectedRestore: true,
		},
		{
			description: "decided in an earlier view than the controller's",
			view:        1, decisions: 3, controllerView: 2, minStartView: 2,
			expectedView: 2, expectedDecisions: 0,
		},
		{
			description: "decided in an earlier view than the controller's, after a view change of the log",
			view:        1, decisions: 3, restore: true, controllerView: 2, minStartView: 2,
			expectedView: 2, expectedDecisions: 0,
		},
		{
			description: "the node left the view of the checkpoint",
			view:        2, decisions: 3, controllerView: 2, minStartView: 3,
			expectedView: 2, expectedDecisions: 3, expectedRestore: true,
		},
		{
			description: "the node left the view of the checkpoint and the next one",
			view:        1, decisions: 3, controllerView: 1, minStartView: 3,
			expectedView: 2, expectedDecisions: 0, expectedRestore: true,
		},
		{
			description: "the node left the view of the controller",
			view:        1, decisions: 3, controllerView: 2, minStartView: 3,
			expectedView: 2, expectedDecisions: 0, expectedRestore: true,
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			view, decisions, restore := viewAfterReconfig(test.view, test.decisions, test.restore, test.controllerView, test.minStartView)
			require.Equal(t, test.expectedView, view)
			require.Equal(t, test.expectedDecisions, decisions)
			require.Equal(t, test.expectedRestore, restore)
		})
	}
}

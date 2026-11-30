// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package consensus

import (
	"sync"
	"sync/atomic"
	"testing"

	algorithm "github.com/hyperledger/SmartBFT/internal/bft"
	"github.com/hyperledger/SmartBFT/internal/bft/mocks"
	bft "github.com/hyperledger/SmartBFT/pkg/api"
	"github.com/hyperledger/SmartBFT/pkg/metrics/disabled"
	"github.com/hyperledger/SmartBFT/pkg/types"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type stubWAL struct{}

func (stubWAL) Append([]byte, bool) error { return nil }

type stubRequestInspector struct{}

func (stubRequestInspector) RequestID([]byte) types.RequestInfo { return types.RequestInfo{} }

// TestReconfigContinuesInTheControllerView makes sure that a reconfiguration whose decision is in an earlier view than
// the controller's does not move the controller back to that view. The controller continues in its view with no
// decisions, unless it left that view, and then the view changer restores its view change.
func TestReconfigContinuesInTheControllerView(t *testing.T) {
	for _, test := range []struct {
		description     string
		minStartView    uint64
		expectedActive  bool
		expectedRestore bool
	}{
		{
			description:     "the node did not leave the controller's view",
			minStartView:    0,
			expectedActive:  true,
			expectedRestore: false,
		},
		{
			description:     "the node left the controller's view",
			minStartView:    4,
			expectedActive:  false,
			expectedRestore: true,
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			consensus := newReconfigTestConsensus(t, test.minStartView)

			consensus.reconfig(types.Reconfig{
				InLatestDecision: true,
				CurrentNodes:     []uint64{1, 2, 3, 4},
				CurrentConfig:    consensus.Config,
			})

			require.Equal(t, uint64(3), consensus.controller.ViewNumber())
			require.Equal(t, test.expectedRestore, consensus.viewChanger.Restore != nil)

			viewSequence, ok := consensus.controller.ViewSequences.Load().(algorithm.ViewSequence)
			require.True(t, ok)
			require.Equal(t, uint64(3), viewSequence.ViewNum)
			require.Equal(t, uint64(11), viewSequence.ProposalSeq)
			require.Zero(t, viewSequence.DecisionsInView, "the controller's view has no decisions")
			require.Equal(t, test.expectedActive, viewSequence.ViewActive)
		})
	}
}

// newReconfigTestConsensus returns a consensus whose old controller is in view 3 while its checkpoint is in view 1.
// The old controller starts at sequence 11, after the checkpoint at sequence 10.
func newReconfigTestConsensus(t *testing.T, oldMinStartView uint64) *Consensus {
	t.Helper()

	logger := zap.NewNop().Sugar()
	config := types.DefaultConfig
	config.SelfID = 1

	checkpoint := &types.Checkpoint{}
	checkpoint.Set(types.Proposal{
		Metadata: algorithm.MarshalOrPanic(&protos.ViewMetadata{
			ViewId:          1,
			LatestSequence:  10,
			DecisionsInView: 2,
		}),
	}, nil)

	inFlight := &algorithm.InFlightData{}
	state := &algorithm.PersistedState{
		InFlightProposal: inFlight,
		Logger:           logger,
		WAL:              stubWAL{},
	}

	proposer := mocks.NewProposer(t)
	proposer.On("Start").Maybe()
	proposer.On("Abort").Maybe()

	builder := mocks.NewProposerBuilder(t)
	builder.On("NewProposer", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(proposer, algorithm.Phase(algorithm.COMMITTED), (*types.Proposal)(nil))

	leaderMonitor := mocks.NewLeaderMonitor(t)
	leaderMonitor.On("ChangeRole", mock.Anything, mock.Anything, mock.Anything).Maybe()
	leaderMonitor.On("Close").Maybe()

	batcher := mocks.NewBatcher(t)
	batcher.On("Close").Maybe()

	requestPool := mocks.NewRequestPool(t)
	requestPool.On("StopTimers").Maybe()

	var oldControllerStarted sync.WaitGroup
	oldControllerStarted.Add(1)
	oldController := &algorithm.Controller{
		Logger:          logger,
		ID:              1,
		N:               4,
		NodesList:       []uint64{1, 2, 3, 4},
		Checkpoint:      checkpoint,
		ProposerBuilder: builder,
		LeaderMonitor:   leaderMonitor,
		Batcher:         batcher,
		RequestPool:     requestPool,
		ViewSequences:   &atomic.Value{},
		StartedWG:       &oldControllerStarted,
	}
	if oldMinStartView > 0 {
		oldController.LeaveView(oldMinStartView - 1)
	}
	oldController.Start(3, 11, 0, 0, false)

	oldViewChanger := &algorithm.ViewChanger{
		SelfID:    1,
		N:         4,
		NodesList: []uint64{1, 2, 3, 4},
		Logger:    logger,
	}
	oldViewChanger.Start(3)

	oldCollector := &algorithm.StateCollector{
		SelfID:         1,
		N:              4,
		Logger:         logger,
		CollectTimeout: config.CollectTimeout,
	}
	oldCollector.Start()

	pool := algorithm.NewPool(logger, stubRequestInspector{}, oldController, algorithm.PoolOptions{
		QueueSize:         100,
		ForwardTimeout:    config.RequestForwardTimeout,
		ComplainTimeout:   config.RequestComplainTimeout,
		AutoRemoveTimeout: config.RequestAutoRemoveTimeout,
		RequestMaxBytes:   config.RequestMaxBytes,
		SubmitTimeout:     config.RequestPoolSubmitTimeout,
	}, make(chan struct{}, 1))
	t.Cleanup(pool.Close)

	comm := mocks.NewCommMock(t)
	comm.On("SendConsensus", mock.Anything, mock.Anything).Maybe()
	comm.On("BroadcastConsensus", mock.Anything).Maybe()

	signer := mocks.NewSignerMock(t)
	signer.On("Sign", mock.Anything).Return([]byte(nil)).Maybe()

	verifier := mocks.NewVerifierMock(t)
	verifier.On("VerificationSequence").Return(uint64(0)).Maybe()

	consensus := &Consensus{
		Config:           config,
		WAL:              stubWAL{},
		Comm:             comm,
		Signer:           signer,
		Verifier:         verifier,
		RequestInspector: stubRequestInspector{},
		Logger:           logger,
		Metrics:          bft.NewMetrics(&disabled.Provider{}),
		checkpoint:       checkpoint,
		inFlight:         inFlight,
		state:            state,
		controller:       oldController,
		viewChanger:      oldViewChanger,
		collector:        oldCollector,
		Pool:             pool,
		submittedChan:    make(chan struct{}, 1),
	}
	t.Cleanup(func() {
		consensus.viewChanger.Stop()
		consensus.controller.Stop()
		consensus.collector.Stop()
	})

	return consensus
}

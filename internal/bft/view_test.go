// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/internal/bft"
	"github.com/hyperledger/SmartBFT/internal/bft/mocks"
	"github.com/hyperledger/SmartBFT/pkg/api"
	"github.com/hyperledger/SmartBFT/pkg/metrics/disabled"
	"github.com/hyperledger/SmartBFT/pkg/types"
	"github.com/hyperledger/SmartBFT/pkg/wal"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/protobuf/proto"
)

var (
	proposal = types.Proposal{
		Header:  []byte{0},
		Payload: []byte{1},
		Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
			LatestSequence: 0,
			ViewId:         1,
		}),
		VerificationSequence: 1,
	}

	digest = proposal.Digest()

	wrongProposal = types.Proposal{
		Header:               []byte{1},
		Payload:              []byte{2},
		Metadata:             []byte{3},
		VerificationSequence: 1,
	}

	wrongDigest = wrongProposal.Digest()

	prePrepare = &protos.Message{
		Version: types.ProtocolVersion,
		Content: &protos.Message_PrePrepare{
			PrePrepare: &protos.PrePrepare{
				View: 1,
				Seq:  0,
				Proposal: &protos.Proposal{
					Header:  []byte{0},
					Payload: []byte{1},
					Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
						LatestSequence: 0,
						ViewId:         1,
					}),
					VerificationSequence: 1,
				},
			},
		},
	}

	prepare = &protos.Message{
		Version: types.ProtocolVersion,
		Content: &protos.Message_Prepare{
			Prepare: &protos.Prepare{
				View:   1,
				Seq:    0,
				Digest: digest,
			},
		},
	}

	commit1 = &protos.Message{
		Version: types.ProtocolVersion,
		Content: &protos.Message_Commit{
			Commit: &protos.Commit{
				View:   1,
				Seq:    0,
				Digest: digest,
				Signature: &protos.Signature{
					Signer: 1,
					Value:  []byte{4},
				},
			},
		},
	}

	commit2 = &protos.Message{
		Version: types.ProtocolVersion,
		Content: &protos.Message_Commit{
			Commit: &protos.Commit{
				View:   1,
				Seq:    0,
				Digest: digest,
				Signature: &protos.Signature{
					Signer: 2,
					Value:  []byte{4},
				},
			},
		},
	}

	commit3 = &protos.Message{
		Version: types.ProtocolVersion,
		Content: &protos.Message_Commit{
			Commit: &protos.Commit{
				View:   1,
				Seq:    0,
				Digest: digest,
				Signature: &protos.Signature{
					Signer: 3,
					Value:  []byte{4},
				},
			},
		},
	}
)

func TestViewBasic(t *testing.T) {
	// A simple test that starts a view and aborts it
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	state := &bft.StateRecorder{}
	view := &bft.View{
		RetrieveCheckpoint: (&types.Checkpoint{}).Get,
		ViewSequences:      &atomic.Value{},
		State:              state,
		Logger:             log,
		N:                  4,
		NodesList:          []uint64{1, 2, 3, 4},
		LeaderID:           1,
		Quorum:             3,
		Number:             1,
		ProposalSequence:   0,
		InMsgQSize:         40,
		MetricsView:        api.NewMetricsView(&disabled.Provider{}),
	}
	view.Start()
	view.Abort()
}

func TestPrePrepareAndPrevCommits(t *testing.T) {
	for _, testCase := range []struct {
		description        string
		decisionsPerLeader uint64
		expectedCall       int
	}{
		{
			description:        "sent with leaderRotation is off",
			decisionsPerLeader: 0,
			expectedCall:       0,
		},
		{
			description:        "sent with leaderRotation is on",
			decisionsPerLeader: 1,
			expectedCall:       3,
		},
	} {
		t.Run(testCase.description, func(t *testing.T) {
			basicLog, err := zap.NewDevelopment()
			require.NoError(t, err)
			log := basicLog.Sugar()
			comm := &mocks.CommMock{}
			commWG := sync.WaitGroup{}
			comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
				commWG.Done()
			})
			decider := &mocks.Decider{}
			deciderWG := sync.WaitGroup{}
			decidedProposal := make(chan types.Proposal)
			decidedSigs := make(chan []types.Signature)
			decider.On("Decide", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				deciderWG.Done()
				proposal, _ := args.Get(0).(types.Proposal)
				decidedProposal <- proposal
				sigs, _ := args.Get(1).([]types.Signature)
				decidedSigs <- sigs
			})
			verifier := &mocks.VerifierMock{}
			verifier.On("VerificationSequence").Return(uint64(1))
			verifier.On("VerifyProposal", mock.Anything, mock.Anything).Return(nil, nil)
			verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(1), nil, nil)
			verifier.On("VerifySignature", mock.Anything).Return(nil)
			verifier.On("AuxiliaryData", mock.Anything).Return(nil)
			signer := &mocks.SignerMock{}
			signer.On("SignProposal", mock.Anything, mock.Anything).Return(&types.Signature{
				ID:    4,
				Value: []byte{4},
			})
			viewSeq := &atomic.Value{}
			state := &bft.StateRecorder{}
			cp := &types.Checkpoint{}
			view := &bft.View{
				RetrieveCheckpoint: cp.Get,
				DecisionsPerLeader: testCase.decisionsPerLeader,
				State:              state,
				Logger:             log,
				N:                  4,
				NodesList:          []uint64{1, 2, 3, 4},
				LeaderID:           1,
				SelfID:             1,
				Quorum:             3,
				Number:             1,
				ProposalSequence:   0,
				Comm:               comm,
				Decider:            decider,
				Verifier:           verifier,
				Signer:             signer,
				ViewSequences:      viewSeq,
				InMsgQSize:         40,
				MetricsView:        api.NewMetricsView(&disabled.Provider{}),
				MetricsBlacklist:   api.NewMetricsBlacklist(&disabled.Provider{}),
			}
			view.Start()

			commWG.Add(2)
			proposal1 := proposal
			proposal1.Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{
				LatestSequence:            0,
				ViewId:                    1,
				PrevCommitSignatureDigest: bft.CommitSignaturesDigest([]*protos.Signature{{Signer: 1}, {Signer: 2}, {Signer: 3}}),
			})
			cp.Set(proposal1, []types.Signature{{ID: 1}, {ID: 2}, {ID: 3}})
			view.Propose(proposal1)
			commWG.Wait()

			verifier.AssertNumberOfCalls(t, "VerifyConsenterSig", testCase.expectedCall)
			view.Abort()
		})
	}
}

func TestBadPrePrepare(t *testing.T) {
	// Ensure that a prePrepare with a wrong view number sent by the leader causes a view abort,
	// and that if the same message is from a follower then it is simply ignored.
	// Same goes to a proposal that doesn't pass the verifier.

	var synchronizer *mocks.Synchronizer
	var fd *mocks.FailureDetector
	var syncWG *sync.WaitGroup
	var fdWG *sync.WaitGroup

	for _, testCase := range []struct {
		description           string
		sender                uint64
		expectedErr           string
		setup                 func()
		corruptProposal       func(*protos.PrePrepare)
		assert                func()
		verifyProposalReturns error
	}{
		{
			description: "wrong view number",
			expectedErr: "from 1 of view 2, expected view 1",
			sender:      1,
			setup: func() {
				syncWG.Add(1)
				fdWG.Add(1)
			},
			corruptProposal: func(proposal *protos.PrePrepare) {
				proposal.View++
			},
			assert: func() {
				syncWG.Wait()
				synchronizer.AssertCalled(t, "Sync")
				fdWG.Wait()
				fd.AssertCalled(t, "Complain", uint64(1), false)
			},
		},
		{
			description: "sent from wrong node",
			expectedErr: "got pre-prepare from 2 but the leader is 1",
			sender:      2,
			setup: func() {
				syncWG.Add(1)
				fdWG.Add(1)
			},
			corruptProposal: func(proposal *protos.PrePrepare) {},
			assert:          func() {},
		},
		{
			description:           "bad proposal",
			expectedErr:           "received bad proposal from 1: unauthorized client",
			sender:                1,
			verifyProposalReturns: errors.New("unauthorized client"),
			setup: func() {
				syncWG.Add(1)
				fdWG.Add(1)
			},
			corruptProposal: func(proposal *protos.PrePrepare) {},
			assert: func() {
				syncWG.Wait()
				synchronizer.AssertCalled(t, "Sync")
				fdWG.Wait()
				fd.AssertCalled(t, "Complain", uint64(1), false)
			},
		},
		{
			description: "bad verification sequence",
			expectedErr: "Expected verification sequence 1 but got 2",
			sender:      1,
			setup: func() {
				syncWG.Add(1)
				fdWG.Add(1)
			},
			corruptProposal: func(proposal *protos.PrePrepare) {
				proposal.Proposal.VerificationSequence++
			},
			assert: func() {
				syncWG.Wait()
				synchronizer.AssertCalled(t, "Sync")
				fdWG.Wait()
				fd.AssertCalled(t, "Complain", uint64(1), false)
			},
		},
		{
			description: "nil proposal",
			expectedErr: "got pre-prepare from 1 with empty proposal",
			sender:      1,
			setup:       func() {},
			corruptProposal: func(proposal *protos.PrePrepare) {
				proposal.Proposal = nil
			},
			assert: func() {},
		},
		{
			description: "wrong view number in metadata",
			expectedErr: "received bad proposal from 1: invalid view number",
			sender:      1,
			setup: func() {
				syncWG.Add(1)
				fdWG.Add(1)
			},
			corruptProposal: func(proposal *protos.PrePrepare) {
				proposal.Proposal.Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{
					LatestSequence: 0,
					ViewId:         2,
				})
			},
			assert: func() {
				syncWG.Wait()
				synchronizer.AssertCalled(t, "Sync")
				fdWG.Wait()
				fd.AssertCalled(t, "Complain", uint64(1), false)
			},
		},
		{
			description: "wrong proposal sequence in metadata",
			expectedErr: "received bad proposal from 1: invalid proposal sequence",
			sender:      1,
			setup: func() {
				syncWG.Add(1)
				fdWG.Add(1)
			},
			corruptProposal: func(proposal *protos.PrePrepare) {
				proposal.Proposal.Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{
					LatestSequence: 1,
					ViewId:         1,
				})
			},
			assert: func() {
				syncWG.Wait()
				synchronizer.AssertCalled(t, "Sync")
				fdWG.Wait()
				fd.AssertCalled(t, "Complain", uint64(1), false)
			},
		},
		{
			description: "corrupt metadata in proposal",
			expectedErr: "received bad proposal from 1: proto:",
			sender:      1,
			setup: func() {
				syncWG.Add(1)
				fdWG.Add(1)
			},
			corruptProposal: func(proposal *protos.PrePrepare) {
				proposal.Proposal.Metadata = []byte{1, 2, 3}
			},
			assert: func() {
				syncWG.Wait()
				synchronizer.AssertCalled(t, "Sync")
				fdWG.Wait()
				fd.AssertCalled(t, "Complain", uint64(1), false)
			},
		},
	} {
		t.Run(testCase.description, func(t *testing.T) {
			basicLog, err := zap.NewDevelopment()
			require.NoError(t, err)
			var errorLogged sync.WaitGroup
			errorLogged.Add(1)

			log := basicLog.WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
				if strings.Contains(entry.Message, testCase.expectedErr) {
					errorLogged.Done()
				}
				return nil
			})).Sugar()
			synchronizer = &mocks.Synchronizer{}
			syncWG = &sync.WaitGroup{}
			synchronizer.On("Sync").Run(func(args mock.Arguments) {
				syncWG.Done()
			})
			fd = &mocks.FailureDetector{}
			fdWG = &sync.WaitGroup{}
			fd.On("Complain", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				fdWG.Done()
			})
			state := &bft.StateRecorder{}
			verifier := &mocks.VerifierMock{}
			verifier.On("VerifyProposal", mock.Anything).Return(nil, testCase.verifyProposalReturns)
			verifier.On("VerificationSequence").Return(uint64(1))
			signer := &mocks.SignerMock{}
			signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
			view := &bft.View{
				Signer:           signer,
				Verifier:         verifier,
				SelfID:           3,
				State:            state,
				Logger:           log,
				N:                4,
				NodesList:        []uint64{1, 2, 3, 4},
				LeaderID:         1,
				Quorum:           3,
				Number:           1,
				ProposalSequence: 0,
				Sync:             synchronizer,
				FailureDetector:  fd,
				ViewSequences:    &atomic.Value{},
				InMsgQSize:       40,
				MetricsView:      api.NewMetricsView(&disabled.Provider{}),
			}
			view.Start()

			proposalSentByLeader := proto.Clone(prePrepare).(*protos.Message)
			testCase.corruptProposal(proposalSentByLeader.GetPrePrepare())

			testCase.setup()
			view.HandleMessage(testCase.sender, proposalSentByLeader)
			errorLogged.Wait()
			testCase.assert()
			view.Abort()
		})
	}
}

// TestViewRefusesAnotherProposalAtTheSequenceInFlight makes sure that a view that already has a proposal in flight that
// the node pre-prepared at the view's number and sequence, and may have voted for, doesn't vote for another proposal of
// the leader there, nor for another proposal carried into the view there, and complains. This holds also for a proposal
// in flight that was carried, which keeps the metadata of an earlier view, and for a carried proposal of an earlier
// verification sequence than the node's. A proposal in flight from an earlier view, or of an earlier configuration than
// both the proposal and the node, doesn't stop the view.
func TestViewRefusesAnotherProposalAtTheSequenceInFlight(t *testing.T) {
	inFlightProposal := func(metadata *protos.ViewMetadata, verificationSequence int64) types.Proposal {
		return types.Proposal{Payload: []byte{9}, Metadata: bft.MarshalOrPanic(metadata), VerificationSequence: verificationSequence}
	}
	prePrepared := func(view uint64, proposal types.Proposal) *bft.InFlightData {
		inFlight := &bft.InFlightData{}
		state := &bft.PersistedState{InFlightProposal: inFlight, Logger: zap.NewNop().Sugar(), WAL: &recordingWAL{}}
		record := &protos.SavedMessage{Content: &protos.SavedMessage_ProposedRecord{ProposedRecord: &protos.ProposedRecord{
			PrePrepare: &protos.PrePrepare{View: view, Seq: 0, Proposal: &protos.Proposal{
				Payload: proposal.Payload, Metadata: proposal.Metadata, VerificationSequence: uint64(proposal.VerificationSequence),
			}},
		}}}
		require.NoError(t, state.Save(record, true))
		return inFlight
	}
	stored := func(proposal types.Proposal) *bft.InFlightData {
		inFlight := &bft.InFlightData{}
		inFlight.StoreProposal(proposal)
		return inFlight
	}

	for _, test := range []struct {
		description string
		inFlight    *bft.InFlightData
		carried     bool // the view starts with the proposal carried into it, instead of getting a pre-prepare
		refused     bool
		// verificationSequence is the node's; the proposal's is 1
		verificationSequence uint64
	}{
		{
			description:          "a proposal of the view",
			inFlight:             stored(inFlightProposal(&protos.ViewMetadata{ViewId: 1}, 1)),
			refused:              true,
			verificationSequence: 1,
		},
		{
			description:          "a proposal carried into the view",
			inFlight:             prePrepared(1, inFlightProposal(&protos.ViewMetadata{ViewId: 0}, 1)),
			refused:              true,
			verificationSequence: 1,
		},
		{
			description:          "a proposal of an earlier view",
			inFlight:             prePrepared(0, inFlightProposal(&protos.ViewMetadata{ViewId: 0}, 1)),
			verificationSequence: 1,
		},
		{
			description:          "a proposal of an earlier configuration",
			inFlight:             stored(inFlightProposal(&protos.ViewMetadata{ViewId: 1}, 0)),
			verificationSequence: 1,
		},
		{
			description:          "a proposal of the view, and another one carried into it",
			inFlight:             stored(inFlightProposal(&protos.ViewMetadata{ViewId: 1}, 1)),
			carried:              true,
			refused:              true,
			verificationSequence: 1,
		},
		{
			description:          "a proposal of an earlier view, and another one carried into the view",
			inFlight:             prePrepared(0, inFlightProposal(&protos.ViewMetadata{ViewId: 0}, 1)),
			carried:              true,
			verificationSequence: 1,
		},
		{
			description:          "a proposal of the view, and another one carried into it, both of an earlier verification sequence",
			inFlight:             stored(inFlightProposal(&protos.ViewMetadata{ViewId: 1}, 1)),
			carried:              true,
			refused:              true,
			verificationSequence: 2,
		},
		{
			description:          "a proposal of the view, and another one carried into it of an earlier verification sequence",
			inFlight:             stored(inFlightProposal(&protos.ViewMetadata{ViewId: 1}, 2)),
			carried:              true,
			refused:              true,
			verificationSequence: 2,
		},
		{
			description:          "a proposal of an earlier configuration, and another one carried into the view of a later one",
			inFlight:             stored(inFlightProposal(&protos.ViewMetadata{ViewId: 1}, 0)),
			carried:              true,
			verificationSequence: 2,
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			complained := make(chan struct{}, 1)
			fd := &mocks.FailureDetector{}
			fd.On("Complain", uint64(1), false).Run(func(mock.Arguments) { complained <- struct{}{} })
			synchronizer := &mocks.Synchronizer{}
			synchronizer.On("Sync")
			verifier := &mocks.VerifierMock{}
			verifier.On("VerifyProposal", mock.Anything).Return(nil, nil)
			verifier.On("RequestsFromProposal", mock.Anything).Return(nil)
			verifier.On("VerificationSequence").Return(test.verificationSequence)
			sent := make(chan *protos.Message, 10)
			comm := &mocks.CommMock{}
			comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) { sent <- args.Get(0).(*protos.Message) })

			view := &bft.View{
				RetrieveCheckpoint: (&types.Checkpoint{}).Get,
				Comm:               comm,
				Verifier:           verifier,
				SelfID:             3,
				State:              &bft.StateRecorder{},
				InFlight:           test.inFlight,
				Logger:             zap.NewNop().Sugar(),
				N:                  4,
				NodesList:          []uint64{1, 2, 3, 4},
				LeaderID:           1,
				Quorum:             3,
				Number:             1,
				ProposalSequence:   0,
				Sync:               synchronizer,
				FailureDetector:    fd,
				ViewSequences:      &atomic.Value{},
				InMsgQSize:         40,
				MetricsView:        api.NewMetricsView(&disabled.Provider{}),
			}
			if test.carried {
				carried := proposal
				view.Carried = &carried
			}
			view.Start()
			defer view.Abort()

			if !test.carried {
				view.HandleMessage(1, prePrepare)
			}
			select {
			case <-complained:
				require.True(t, test.refused, "the view refused the proposal")
			case m := <-sent:
				require.False(t, test.refused, "the view voted for another proposal: it sent %v", m)
				require.Equal(t, digest, m.GetPrepare().GetDigest())
			case <-time.After(time.Minute):
				require.Fail(t, "the view neither voted nor complained")
			}
		})
	}
}

func TestBadPrepare(t *testing.T) {
	for _, test := range []struct {
		description            string
		expectedMessageLogged  string
		mutatePrepare          func(*protos.Prepare)
		shouldComplainAndSync  bool
		verifySignatureReturns error
	}{
		{
			description:           "wrong view number",
			expectedMessageLogged: " from 1 of view 2, expected view 1",
			mutatePrepare: func(prepare *protos.Prepare) {
				prepare.View = 2
			},
			shouldComplainAndSync: true,
		},
		{
			description:           "wrong digest",
			expectedMessageLogged: "Got wrong digest at processPrepares for prepare with seq 0",
			mutatePrepare: func(prepare *protos.Prepare) {
				prepare.Digest = wrongDigest
			},
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			basicLog, err := zap.NewDevelopment()
			require.NoError(t, err)
			var warningMsgLogged sync.WaitGroup
			warningMsgLogged.Add(1)
			log := basicLog.WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
				if strings.Contains(entry.Message, test.expectedMessageLogged) {
					warningMsgLogged.Done()
				}
				return nil
			})).Sugar()
			synchronizer := &mocks.Synchronizer{}
			syncWG := &sync.WaitGroup{}
			synchronizer.On("Sync", mock.Anything).Run(func(args mock.Arguments) {
				syncWG.Done()
			}).Return(protos.ViewMetadata{}, uint64(0))
			fd := &mocks.FailureDetector{}
			fdWG := &sync.WaitGroup{}
			fd.On("Complain", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				fdWG.Done()
			})
			comm := &mocks.CommMock{}
			commWG := sync.WaitGroup{}
			comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
				commWG.Done()
			})
			verifier := &mocks.VerifierMock{}
			verifier.On("VerifySignature", mock.Anything).Return(test.verifySignatureReturns)
			verifier.On("VerificationSequence").Return(uint64(1))
			verifier.On("VerifyProposal", mock.Anything).Return(nil, nil)
			signer := &mocks.SignerMock{}
			signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
			signer.On("SignProposal", mock.Anything, mock.Anything).Return(&types.Signature{
				ID:    4,
				Value: []byte{4},
			})
			state := &bft.StateRecorder{}
			view := &bft.View{
				RetrieveCheckpoint: (&types.Checkpoint{}).Get,
				State:              state,
				Logger:             log,
				N:                  4,
				NodesList:          []uint64{1, 2, 3, 4},
				LeaderID:           1,
				Quorum:             3,
				Number:             1,
				ProposalSequence:   0,
				Sync:               synchronizer,
				FailureDetector:    fd,
				Comm:               comm,
				Verifier:           verifier,
				Signer:             signer,
				ViewSequences:      &atomic.Value{},
				InMsgQSize:         40,
				MetricsView:        api.NewMetricsView(&disabled.Provider{}),
			}
			view.Start()

			commWG.Add(1)
			view.HandleMessage(1, prePrepare)
			commWG.Wait()

			badPrepare := proto.Clone(prepare).(*protos.Message)
			test.mutatePrepare(badPrepare.GetPrepare())

			if test.shouldComplainAndSync {
				syncWG.Add(1)
				fdWG.Add(1)
			}

			view.HandleMessage(1, badPrepare)
			warningMsgLogged.Wait()

			syncWG.Wait()
			fdWG.Wait()
			view.Abort()
		})
	}
}

func TestBadCommit(t *testing.T) {
	// Ensure that a commit with a wrong digest or a bad signature doesn't pass inspection.

	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	digestLog := make(chan struct{})
	verifyLog := make(chan struct{})
	log := basicLog.WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
		if strings.Contains(entry.Message, "Got wrong digest") {
			digestLog <- struct{}{}
		}
		if strings.Contains(entry.Message, "Couldn't verify 2's signature:") {
			verifyLog <- struct{}{}
		}
		return nil
	})).Sugar()
	comm := &mocks.CommMock{}
	comm.On("BroadcastConsensus", mock.Anything)
	verifier := &mocks.VerifierMock{}
	verifier.On("VerificationSequence").Return(uint64(1))
	verifier.On("VerifyProposal", mock.Anything).Return(nil, nil)
	verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, errors.New(""))
	signer := &mocks.SignerMock{}
	signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
	signer.On("SignProposal", mock.Anything, mock.Anything).Return(&types.Signature{
		ID:    4,
		Value: []byte{4},
	})
	state := &bft.StateRecorder{}
	view := &bft.View{
		RetrieveCheckpoint: (&types.Checkpoint{}).Get,
		State:              state,
		Logger:             log,
		N:                  4,
		NodesList:          []uint64{1, 2, 3, 4},
		LeaderID:           1,
		Quorum:             3,
		Number:             1,
		ProposalSequence:   0,
		Comm:               comm,
		Verifier:           verifier,
		Signer:             signer,
		ViewSequences:      &atomic.Value{},
		InMsgQSize:         40,
		MetricsView:        api.NewMetricsView(&disabled.Provider{}),
	}
	view.Start()

	view.HandleMessage(1, prePrepare)

	view.HandleMessage(1, prepare)
	view.HandleMessage(2, prepare)

	// commit with wrong digest
	commitWrongDigest := proto.Clone(commit1).(*protos.Message)
	commitWrongDigestGet := commitWrongDigest.GetCommit()
	commitWrongDigestGet.Digest = wrongDigest

	view.HandleMessage(1, commitWrongDigest)
	<-digestLog

	view.HandleMessage(2, commit2)
	<-verifyLog

	view.Abort()
}

func TestNormalPath(t *testing.T) {
	// A test that takes a view through all 3 phases (prePrepare, prepare, and commit) until it reaches a decision.

	prePrepareNext := proto.Clone(prePrepare).(*protos.Message)
	prePrepareNextGet := prePrepareNext.GetPrePrepare()
	prePrepareNextGet.Seq = 1
	prePrepareNextGet.GetProposal().Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{
		DecisionsInView: 1,
		LatestSequence:  1,
		ViewId:          1,
	})

	nextProp := types.Proposal{
		Header:               prePrepareNextGet.GetProposal().GetHeader(),
		Payload:              prePrepareNextGet.GetProposal().GetPayload(),
		Metadata:             prePrepareNextGet.GetProposal().GetMetadata(),
		VerificationSequence: 1,
	}

	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	comm := &mocks.CommMock{}
	commWG := sync.WaitGroup{}
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		fmt.Println("Sending", args.Get(0))
		commWG.Done()
	})
	decider := &mocks.Decider{}
	deciderWG := sync.WaitGroup{}
	decidedProposal := make(chan types.Proposal)
	decidedSigs := make(chan []types.Signature)
	decider.On("Decide", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		deciderWG.Done()
		proposal, _ := args.Get(0).(types.Proposal)
		decidedProposal <- proposal
		sigs, _ := args.Get(1).([]types.Signature)
		decidedSigs <- sigs
	})
	verifier := &mocks.VerifierMock{}
	verifier.On("VerificationSequence").Return(uint64(1))
	verifier.On("VerifyProposal", mock.Anything, mock.Anything).Return(nil, nil)
	verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(1), nil, nil)
	verifier.On("VerifySignature", mock.Anything).Return(nil)
	signer := &mocks.SignerMock{}
	signer.On("SignProposal", mock.Anything, mock.Anything).Return(&types.Signature{
		ID:    4,
		Value: []byte{4},
	})
	viewSeq := &atomic.Value{}
	state := &bft.StateRecorder{}
	view := &bft.View{
		RetrieveCheckpoint: (&types.Checkpoint{}).Get,
		State:              state,
		Logger:             log,
		N:                  4,
		NodesList:          []uint64{1, 2, 3, 4},
		LeaderID:           1,
		SelfID:             1,
		Quorum:             3,
		Number:             1,
		ProposalSequence:   0,
		Comm:               comm,
		Decider:            decider,
		Verifier:           verifier,
		Signer:             signer,
		ViewSequences:      viewSeq,
		InMsgQSize:         40,
		MetricsView:        api.NewMetricsView(&disabled.Provider{}),
	}
	view.Start()

	commWG.Add(2)
	view.Propose(proposal)
	commWG.Wait()

	commWG.Add(1)
	view.HandleMessage(2, prepare)
	view.HandleMessage(3, prepare)
	commWG.Wait()

	deciderWG.Add(1)
	view.HandleMessage(2, commit2)
	view.HandleMessage(3, commit3)
	deciderWG.Wait()
	dProp := <-decidedProposal
	require.Equal(t, proposal, dProp)
	// The proposal was proposed in this view, so its commit view is the view in its metadata.
	signer.AssertCalled(t, "SignProposal", types.ProposalInView{Proposal: proposal, CommitView: 1}, mock.Anything)
	dSigs := <-decidedSigs
	require.Len(t, dSigs, 3)
	for _, sig := range dSigs {
		if sig.ID != 2 && sig.ID != 3 && sig.ID != 4 {
			require.Fail(t, "signatures is from a different node with id", sig.ID)
		}
	}

	commWG.Add(2)
	view.HandleMessage(1, prePrepareNext)
	commWG.Wait()

	prepareNext := proto.Clone(prepare).(*protos.Message)
	prepareNextGet := prepareNext.GetPrepare()
	prepareNextGet.Seq = 1
	prepareNextGet.Digest = nextProp.Digest()
	commWG.Add(1)
	view.HandleMessage(2, prepareNext)
	view.HandleMessage(3, prepareNext)
	commWG.Wait()

	commit2Next := proto.Clone(commit2).(*protos.Message)
	commit2NextGet := commit2Next.GetCommit()
	commit2NextGet.Seq = 1
	commit2NextGet.Digest = nextProp.Digest()

	commit3Next := proto.Clone(commit3).(*protos.Message)
	commit3NextGet := commit3Next.GetCommit()
	commit3NextGet.Seq = 1
	commit3NextGet.Digest = nextProp.Digest()

	deciderWG.Add(1)
	view.HandleMessage(2, commit2Next)
	view.HandleMessage(3, commit3Next)
	deciderWG.Wait()
	// after deciding sequence 1 the view advertises the sequence it proposes next, which
	// is the one followers compare their own sequence against
	require.Equal(t, bft.ViewSequence{ViewActive: true, ViewNum: 1, ProposalSeq: 2, DecisionsInView: 2}, viewSeq.Load().(bft.ViewSequence))
	dProp = <-decidedProposal
	secondProposal := proposal
	secondProposal.Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{
		DecisionsInView: 1,
		LatestSequence:  1,
		ViewId:          1,
	})
	require.Equal(t, secondProposal, dProp)
	dSigs = <-decidedSigs
	require.Len(t, dSigs, 3)
	for _, sig := range dSigs {
		if sig.ID != 2 && sig.ID != 3 && sig.ID != 4 {
			require.Fail(t, "signatures is from a different node with id", sig.ID)
		}
	}

	view.Abort()
}

func TestTwoSequences(t *testing.T) {
	// A test that takes a view through all 3 phases of two consecutive sequences,
	// when all messages are sent in advanced for both sequences.

	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	comm := &mocks.CommMock{}
	commWG := sync.WaitGroup{}
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		commWG.Done()
	})
	decider := &mocks.Decider{}
	deciderWG := sync.WaitGroup{}
	decidedProposal := make(chan types.Proposal, 1)
	decidedSigs := make(chan []types.Signature, 1)
	decider.On("Decide", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		deciderWG.Done()
		proposal, _ := args.Get(0).(types.Proposal)
		decidedProposal <- proposal
		sigs, _ := args.Get(1).([]types.Signature)
		decidedSigs <- sigs
	})
	verifier := &mocks.VerifierMock{}
	verifier.On("VerificationSequence").Return(uint64(1))
	verifier.On("VerifySignature", mock.Anything).Return(nil)
	verifier.On("VerifyProposal", mock.Anything, mock.Anything).Return(nil, nil)
	verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(1), nil, nil)
	signer := &mocks.SignerMock{}
	signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
	signer.On("SignProposal", mock.Anything, mock.Anything).Return(&types.Signature{
		ID:    4,
		Value: []byte{4},
	})
	state := &bft.StateRecorder{}
	view := &bft.View{
		RetrieveCheckpoint: (&types.Checkpoint{}).Get,
		State:              state,
		Logger:             log,
		N:                  4,
		NodesList:          []uint64{1, 2, 3, 4},
		LeaderID:           1,
		Quorum:             3,
		Number:             1,
		ProposalSequence:   0,
		Comm:               comm,
		Decider:            decider,
		Verifier:           verifier,
		Signer:             signer,
		ViewSequences:      &atomic.Value{},
		InMsgQSize:         40,
		MetricsView:        api.NewMetricsView(&disabled.Provider{}),
	}
	view.Start()

	commWG.Add(1)
	view.HandleMessage(1, prePrepare)
	commWG.Wait()

	secondProposal := types.Proposal{
		Header:  []byte{0},
		Payload: []byte{1},
		Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
			DecisionsInView: 1,
			LatestSequence:  1,
			ViewId:          1,
		}),
		VerificationSequence: 1,
	}

	prepareNext := proto.Clone(prepare).(*protos.Message)
	prepareNextGet := prepareNext.GetPrepare()
	prepareNextGet.Seq = 1
	prepareNextGet.Digest = secondProposal.Digest()

	commWG.Add(1)
	view.HandleMessage(1, prepare)
	view.HandleMessage(1, prepareNext)
	view.HandleMessage(2, prepare)
	view.HandleMessage(2, prepareNext)
	commWG.Wait()

	commit1Next := proto.Clone(commit1).(*protos.Message)
	commit1NextGet := commit1Next.GetCommit()
	commit1NextGet.Seq = 1
	commit1NextGet.Digest = secondProposal.Digest()

	commit2Next := proto.Clone(commit2).(*protos.Message)
	commit2NextGet := commit2Next.GetCommit()
	commit2NextGet.Seq = 1
	commit2NextGet.Digest = secondProposal.Digest()

	deciderWG.Add(2)
	view.HandleMessage(1, commit1)
	view.HandleMessage(1, commit1Next)
	view.HandleMessage(2, commit2)
	view.HandleMessage(2, commit2Next)

	prePrepareNext := proto.Clone(prePrepare).(*protos.Message)
	prePrepareNextGet := prePrepareNext.GetPrePrepare()
	prePrepareNextGet.Seq = 1
	prePrepareNextGet.Proposal.Metadata = secondProposal.Metadata

	commWG.Add(2)
	view.HandleMessage(1, prePrepareNext)
	commWG.Wait()

	deciderWG.Wait()
	dProp := <-decidedProposal
	require.Equal(t, proposal, dProp)
	dSigs := <-decidedSigs
	require.Len(t, dSigs, 3)
	for _, sig := range dSigs {
		if sig.ID != 1 && sig.ID != 2 && sig.ID != 4 {
			require.Fail(t, "signatures is from a different node with id", sig.ID)
		}
	}

	dProp = <-decidedProposal
	require.Equal(t, secondProposal, dProp)
	dSigs = <-decidedSigs
	require.Len(t, dSigs, 3)
	for _, sig := range dSigs {
		if sig.ID != 1 && sig.ID != 2 && sig.ID != 4 {
			require.Fail(t, "signatures is from a different node with id", sig.ID)
		}
	}

	view.Abort()
}

func TestViewPersisted(t *testing.T) {
	for _, testCase := range []struct {
		description        string
		crashAfterProposed bool
		crashAfterPrepared bool
	}{
		{
			description: "No crashes",
		},
		{
			description:        "Crash after receiving proposal",
			crashAfterProposed: true,
		},
		{
			description:        "Crash after receiving prepares",
			crashAfterPrepared: true,
		},
		{
			description:        "Crash after both",
			crashAfterPrepared: true,
			crashAfterProposed: true,
		},
	} {
		t.Run(testCase.description, func(t *testing.T) {
			requests := []types.RequestInfo{{ClientID: "1", ID: "1"}, {ClientID: "1", ID: "2"}}
			verifier := &mocks.VerifierMock{}
			verifier.On("VerifySignature", mock.Anything).Return(nil)
			verifier.On("VerificationSequence").Return(uint64(1))
			verifier.On("VerifyProposal", mock.Anything).Return(requests, nil)
			verifier.On("RequestsFromProposal", mock.Anything).Return(requests).Maybe()
			verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(1), nil, nil)
			verifier.On("AuxiliaryData", mock.Anything).Return(nil).Maybe()

			var prepareSent sync.WaitGroup
			var commitSent sync.WaitGroup
			var lastCommit atomic.Value

			comm := &mocks.CommMock{}
			comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
				msg := args.Get(0).(*protos.Message)
				prepare := msg.GetPrepare() != nil
				commit := msg.GetCommit() != nil

				if prepare {
					prepareSent.Done()
					return
				}

				if commit {
					lastCommit.Store(msg.GetCommit())
					commitSent.Done()
					return
				}

				t.Fatalf("Sent a message that isn't a prepare nor a commit")
			})

			basicLog, err := zap.NewDevelopment()
			require.NoError(t, err)
			log := basicLog.Sugar()

			signer := &mocks.SignerMock{}
			signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
			signer.On("SignProposal", mock.Anything, mock.Anything).Return(&types.Signature{Value: []byte{4}, ID: 2})

			var deciderWG sync.WaitGroup
			deciderWG.Add(1)
			var decidedRequests []types.RequestInfo
			decider := &mocks.Decider{}
			decider.On("Decide", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				decidedRequests = args.Get(2).([]types.RequestInfo)
				deciderWG.Done()
			})
			histograms := &histogramsRecorder{}

			state := &mocks.State{}

			constructView := func() *bft.View {
				return &bft.View{
					RetrieveCheckpoint: (&types.Checkpoint{}).Get,
					Signer:             signer,
					Decider:            decider,
					Comm:               comm,
					Verifier:           verifier,
					SelfID:             2,
					State:              state,
					Logger:             log,
					N:                  4,
					NodesList:          []uint64{1, 2, 3, 4},
					LeaderID:           1,
					Quorum:             3,
					Number:             1,
					ProposalSequence:   0,
					ViewSequences:      &atomic.Value{},
					InMsgQSize:         40,
					MetricsView:        api.NewMetricsView(histograms),
				}
			}

			view := constructView()

			testDir := t.TempDir()
			writeAheadLog, err := wal.Create(log, testDir, nil)
			require.NoError(t, err)

			persistedState := &bft.PersistedState{
				InFlightProposal: &bft.InFlightData{},
				Logger:           log,
				WAL:              writeAheadLog,
			}
			var persistedToLog sync.WaitGroup
			persistedToLog.Add(1)
			saveToLog := func(args mock.Arguments) {
				persistedToLog.Done()
				persistedState.Save(args.Get(0).(*protos.SavedMessage), args.Get(1).(bool))
			}
			state.On("Save", mock.MatchedBy(func(m *protos.SavedMessage) bool {
				return m.GetProposedRecord() != nil
			}), true).Return(nil).Run(saveToLog)
			state.On("Save", mock.MatchedBy(func(m *protos.SavedMessage) bool {
				return m.GetCommit() != nil
			}), false).Return(nil).Run(saveToLog)

			view.Start()

			prepareSent.Add(1)

			view.HandleMessage(1, prePrepare)

			// Wait until the node persists the proposal to WAL.
			persistedToLog.Wait()

			// After persistence, the node will broadcast a prepare.
			prepareSent.Wait()

			if testCase.crashAfterProposed {
				// Simulate a crash.
				view.Abort()

				writeAheadLog.Close()
				writeAheadLog, err = wal.Open(log, testDir, nil)
				require.NoError(t, err)
				persistedState.WAL = writeAheadLog

				view = constructView()

				// Recover the view from WAL.
				persistedState.Entries, err = writeAheadLog.ReadAll()
				require.NoError(t, err)
				persistedState.Restore(view)

				// It should broadcast prepare right after starting it.
				prepareSent.Add(1)

				// Restart the view.
				view.Start()

				// Wait for prepare to be sent again.
				prepareSent.Wait()
			}

			// It should persist to WAL the commit after receiving enough prepares.
			persistedToLog.Add(1)

			// Get the prepares from the rest of the nodes.
			view.HandleMessage(1, prepare)
			view.HandleMessage(3, prepare)

			// It should broadcast a commit right after persisting the commit to WAL.
			commitSent.Add(1)

			// Wait until the node persists the proposal to WAL.
			persistedToLog.Wait()

			// Wait until the node broadcasts a commit.
			commitSent.Wait()

			if testCase.crashAfterPrepared {
				// Simulate a crash.
				view.Abort()

				writeAheadLog.Close()
				writeAheadLog, err = wal.Open(log, testDir, nil)
				require.NoError(t, err)
				persistedState.WAL = writeAheadLog

				view = constructView()
				// The restored view signs its commit again, rather than send the saved signature.
				resigner := &mocks.SignerMock{}
				resigner.On("SignProposal", mock.Anything, mock.Anything).Return(&types.Signature{Value: []byte{5}, ID: 2})
				view.Signer = resigner

				// Recover the view from WAL.
				persistedState.Entries, err = writeAheadLog.ReadAll()
				require.NoError(t, err)
				require.Len(t, persistedState.Entries, 2)
				persistedState.Restore(view)

				// It should broadcast a commit again after it is restored.
				commitSent.Add(1)

				// Restart the view.
				view.Start()

				// Wait until the node broadcasts the commit again.
				commitSent.Wait()
				require.Equal(t, []byte{5}, lastCommit.Load().(*protos.Commit).GetSignature().GetValue())
			}

			// Get the commits from nodes.
			view.HandleMessage(1, commit1)
			view.HandleMessage(3, commit3)

			// Wait for the proposal to be committed.
			deciderWG.Wait()

			// The requests of the proposal are decided with it, also when the view was restored from the WAL.
			require.Equal(t, requests, decidedRequests)
			// The time it took to process the proposal is measured from when the view got it, or was restored with it.
			latencies := histograms.observed("view_latency_batch_processing")
			require.Len(t, latencies, 1)
			for _, latency := range latencies {
				require.Less(t, latency, time.Minute.Seconds())
			}

			view.Abort()

			writeAheadLog.Close()
		})
	}
}

func TestDiscoverDeliberateCensorship(t *testing.T) {
	// Scenario: We test a use case in which the leader
	// sends proposals to everyone but a single follower in order
	// to censor it from the network.
	// The node will eventually figure this out, and will synchronize itself.

	for _, testCase := range []struct {
		description   string
		shouldSync    bool
		firstMsgView  uint64
		secondMsgView uint64
		firstMsgSeq   uint64
		secondMsgSeq  uint64
	}{
		{
			description:   "same view, node is behind",
			shouldSync:    true,
			firstMsgView:  5,
			secondMsgView: 5,
			firstMsgSeq:   12,
			secondMsgSeq:  12,
		},
		{
			description:   "same view, node is behind but not enough votes",
			firstMsgView:  5,
			secondMsgView: 5,
			firstMsgSeq:   11,
			secondMsgSeq:  12,
		},
		{
			description:   "later view, node is behind",
			shouldSync:    true,
			firstMsgView:  6,
			secondMsgView: 6,
			firstMsgSeq:   1,
			secondMsgSeq:  1,
		},
		{
			description:   "later view, node is behind but not enough votes",
			firstMsgView:  6,
			secondMsgView: 5,
			firstMsgSeq:   1,
			secondMsgSeq:  1,
		},
		{
			description:   "same view, node is behind only 1 proposal",
			firstMsgView:  5,
			secondMsgView: 5,
			firstMsgSeq:   11,
			secondMsgSeq:  11,
		},
		{
			description:   "node is ahead in view number",
			firstMsgView:  4,
			secondMsgView: 4,
			firstMsgSeq:   1,
			secondMsgSeq:  1,
		},
		{
			description:   "node is ahead in proposal sequence",
			firstMsgView:  5,
			secondMsgView: 5,
			firstMsgSeq:   8,
			secondMsgSeq:  8,
		},
	} {
		t.Run(testCase.description, func(t *testing.T) {
			basicLog, err := zap.NewDevelopment()
			require.NoError(t, err)

			makeCommit := func(view, seq uint64, digest string) *protos.Message {
				return &protos.Message{
					Content: &protos.Message_Commit{
						Commit: &protos.Commit{
							View:   view,
							Seq:    seq,
							Digest: digest,
						},
					},
				}
			}

			synchronizer := &mocks.Synchronizer{}

			view := &bft.View{
				RetrieveCheckpoint: (&types.Checkpoint{}).Get,
				Logger:             basicLog.Sugar(),
				N:                  4,
				NodesList:          []uint64{1, 2, 3, 4},
				LeaderID:           1,
				Quorum:             3,
				Number:             5,
				ProposalSequence:   10,
				Sync:               synchronizer,
				ViewSequences:      &atomic.Value{},
				InMsgQSize:         40,
				MetricsView:        api.NewMetricsView(&disabled.Provider{}),
			}

			var syncCalled sync.WaitGroup
			if testCase.shouldSync {
				syncCalled.Add(1)
				synchronizer.On("Sync").Run(func(_ mock.Arguments) {
					syncCalled.Done()
				})
			}

			view.Start()
			defer view.Abort()

			view.HandleMessage(2, makeCommit(testCase.firstMsgView, testCase.firstMsgSeq, "foo"))
			view.HandleMessage(3, makeCommit(testCase.secondMsgView, testCase.secondMsgSeq, "foo"))
			// Send some un-related messages, to ensure we processed the messages before this one.
			// We send exactly 10 * int(view.N) + 2 (the incoming messages buffer size) so that we
			// are sure that the above 2 messages were processed.
			// Otherwise, we might finish the test too early and get a false negative (Sync would have been
			// called wrongly had the test been run for longer).
			for range 10*view.N + 2 {
				view.HandleMessage(2, prepare)
			}

			syncCalled.Wait()
		})
	}
}

func TestTwoPrePreparesInARow(t *testing.T) {
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)

	prePrepareNext := proto.Clone(prePrepare).(*protos.Message)
	prePrepareNextGet := prePrepareNext.GetPrePrepare()
	prePrepareNextGet.Seq = 1
	prePrepareNextGet.GetProposal().Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{
		DecisionsInView: 1,
		LatestSequence:  1,
		ViewId:          1,
	})

	loggedEntries := make(chan string, 100)
	log := basicLog.WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
		loggedEntries <- entry.Message
		return nil
	})).Sugar()

	state := &bft.StateRecorder{}

	var deciderWG sync.WaitGroup
	deciderWG.Add(1)
	decider := &mocks.Decider{}
	decider.On("Decide", mock.Anything, mock.Anything, mock.Anything).Run(func(_ mock.Arguments) {
		deciderWG.Done()
	})

	signer := &mocks.SignerMock{}
	signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
	signer.On("SignProposal", mock.Anything, mock.Anything).Return(&types.Signature{Value: []byte{4}, ID: 3})

	var broadcastSent sync.WaitGroup
	comm := &mocks.CommMock{}
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		broadcastSent.Done()
	})

	verifier := &mocks.VerifierMock{}
	verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(1), nil, nil)
	verifier.On("VerifySignature", mock.Anything).Return(nil)
	verifier.On("VerificationSequence").Return(uint64(1))

	view := &bft.View{
		RetrieveCheckpoint: (&types.Checkpoint{}).Get,
		Decider:            decider,
		Comm:               comm,
		Signer:             signer,
		Verifier:           verifier,
		State:              state,
		Logger:             log,
		N:                  4,
		NodesList:          []uint64{1, 2, 3, 4},
		LeaderID:           1,
		Quorum:             3,
		Number:             1,
		ProposalSequence:   0,
		ViewSequences:      &atomic.Value{},
		InMsgQSize:         40,
		MetricsView:        api.NewMetricsView(&disabled.Provider{}),
	}

	verifier.On("VerifyProposal", mock.Anything).Run(func(arguments mock.Arguments) {
		view.HandleMessage(1, prePrepare)
		view.HandleMessage(1, prePrepare)
		view.HandleMessage(1, prePrepareNext)
		view.HandleMessage(1, prePrepareNext)
	}).Return(nil, nil)

	view.Start()

	broadcastSent.Add(1) // to send prepare for preprepare
	view.HandleMessage(1, prePrepare)
	// Wait until prepare is sent
	broadcastSent.Wait()
	broadcastSent.Add(1) // to send commit for prepares
	// Feed prepares
	view.HandleMessage(2, prepare)
	view.HandleMessage(3, prepare)
	// Wait until commit is sent
	broadcastSent.Wait()
	broadcastSent.Add(1) // to send prepare for next round
	// Feed commits
	view.HandleMessage(2, commit2)
	view.HandleMessage(3, commit3)
	// Wait until decided
	deciderWG.Wait()
	// Wait until sent a prepare for next round
	broadcastSent.Wait()
	view.Abort()

	close(loggedEntries)
	var loggedMessages []string
	for logEntry := range loggedEntries {
		loggedMessages = append(loggedMessages, logEntry)
	}

	require.Contains(t, loggedMessages, "Got a pre-prepare for next sequence without processing previous one, dropping message")
	require.Contains(t, loggedMessages, "Got a pre-prepare for current sequence without processing previous one, dropping message")
}

func TestViewLaggingCatchup(t *testing.T) {
	// Scenario: 4 nodes total, while 1 node (node 4)
	// is disconnected while proposal 0 is decided on.
	// After it is committed and all 3 nodes move to sequence 1,
	// node 4 receives the proposal late, and must catchup
	// with the rest of the nodes.
	// Then, a similar thing happens with node 3.

	// Setup 3 online nodes and 1 offline nodes

	network := newNetwork(t, 4)
	network.start()

	v1 := network[1]
	v2 := network[2]
	v3 := network[3]
	v4 := network[4]

	t.Run("Node 4 is behind", func(t *testing.T) {
		network.disconnect(4)

		// Have the leader send a proposal
		v1.deciderWG.Add(1)
		v2.deciderWG.Add(1)
		v3.deciderWG.Add(1)
		v1.Propose(proposal)

		// Wait for all 3 nodes to commit sequence 0
		v1.deciderWG.Wait()
		v2.deciderWG.Wait()
		v3.deciderWG.Wait()

		// Make v4 online and start the second proposal
		network.connect(4)
		v4.deciderWG.Add(1)
		// Send artificially a pre-prepare from the leader to v4.
		latePrePrepare := &protos.Message{
			Content: &protos.Message_PrePrepare{
				PrePrepare: &protos.PrePrepare{
					View: 1,
					Seq:  0,
					Proposal: &protos.Proposal{
						Header:               proposal.Header,
						Payload:              proposal.Payload,
						Metadata:             proposal.Metadata,
						VerificationSequence: uint64(proposal.VerificationSequence),
					},
				},
			},
		}

		v4.HandleMessage(1, latePrePrepare)
		// Wait for node 4 to commit sequence 0
		v4.deciderWG.Wait()
	})

	t.Run("Node 3 is behind", func(t *testing.T) {
		nextProposal := types.Proposal{
			Header:  []byte{0},
			Payload: []byte{1},
			Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
				DecisionsInView: 1,
				LatestSequence:  1,
				ViewId:          1,
			}),
			VerificationSequence: 1,
		}

		latePrePrepare := &protos.Message{
			Content: &protos.Message_PrePrepare{
				PrePrepare: &protos.PrePrepare{
					View: 1,
					Seq:  1,
					Proposal: &protos.Proposal{
						Header:               nextProposal.Header,
						Payload:              nextProposal.Payload,
						Metadata:             nextProposal.Metadata,
						VerificationSequence: uint64(proposal.VerificationSequence),
					},
				},
			},
		}

		// Disconnect node 3 this time.
		network.disconnect(3)

		v1.deciderWG.Add(1)
		v2.deciderWG.Add(1)
		v3.deciderWG.Add(1)
		v4.deciderWG.Add(1)

		v1.Propose(nextProposal)
		// Wait for all nodes but node 3 to commit.
		v1.deciderWG.Wait()
		v2.deciderWG.Wait()
		v4.deciderWG.Wait()

		// Reconnect back node 3
		network.connect(3)

		// Resend the proposal to node 3
		v3.HandleMessage(1, latePrePrepare)

		// Wait for node 3 to commit sequence 1
		v3.deciderWG.Wait()
	})

	network.stop()
}

type testedNetwork map[uint64]*testedView

func (tn testedNetwork) disconnect(id uint64) {
	tn[id].setOffline()
}

func (tn testedNetwork) connect(id uint64) {
	tn[id].setOnline()
}

func (tn testedNetwork) start() {
	for _, view := range tn {
		view.Start()
	}
}

func (tn testedNetwork) stop() {
	for _, view := range tn {
		view.Abort()
	}
}

func newNetwork(t *testing.T, size int) testedNetwork {
	network := make(testedNetwork)
	for id := 1; id <= size; id++ {
		v := newView(t, uint64(id), network)
		network[uint64(id)] = v
	}
	return network
}

type testedView struct {
	offline   atomic.Uint32
	deciderWG sync.WaitGroup
	*bft.View
}

func (tv *testedView) setOffline() {
	tv.offline.Store(1)
}

func (tv *testedView) setOnline() {
	tv.offline.Store(0)
}

func (tv *testedView) HandleMessage(sender uint64, m *protos.Message) {
	if tv.offline.Load() == uint32(1) {
		return
	}
	tv.View.HandleMessage(sender, m)
}

func newView(t *testing.T, selfID uint64, network map[uint64]*testedView) *testedView {
	verifier := &mocks.VerifierMock{}
	verifier.On("VerifySignature", mock.Anything).Return(nil)
	verifier.On("VerificationSequence").Return(uint64(1))
	verifier.On("VerifyProposal", mock.Anything, mock.Anything).Return(nil, nil)
	verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(1), nil, nil)

	tv := &testedView{}

	comm := &mocks.CommMock{}
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		m := args.Get(0).(*protos.Message)
		for _, view := range network {
			view.HandleMessage(selfID, m)
		}
	})
	comm.On("SendConsensus", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		dst := args.Get(0).(uint64)
		m := args.Get(1).(*protos.Message)
		network[dst].HandleMessage(selfID, m)
	})

	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()

	signer := &mocks.SignerMock{}
	signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
	signer.On("SignProposal", mock.Anything, mock.Anything).Return(&types.Signature{Value: []byte{4}, ID: selfID})

	decider := &mocks.Decider{}
	decider.On("Decide", mock.Anything, mock.Anything, mock.Anything).Run(func(_ mock.Arguments) {
		tv.deciderWG.Done()
	})

	state := &mocks.State{}
	state.On("Save", mock.MatchedBy(func(m *protos.SavedMessage) bool {
		return m.GetProposedRecord() != nil
	}), true).Return(nil)
	state.On("Save", mock.MatchedBy(func(m *protos.SavedMessage) bool {
		return m.GetCommit() != nil
	}), false).Return(nil)

	tv.View = &bft.View{
		RetrieveCheckpoint: (&types.Checkpoint{}).Get,
		Signer:             signer,
		Decider:            decider,
		Comm:               comm,
		Verifier:           verifier,
		SelfID:             selfID,
		State:              state,
		Logger:             log,
		N:                  4,
		NodesList:          []uint64{1, 2, 3, 4},
		LeaderID:           1,
		Quorum:             3,
		Number:             1,
		ProposalSequence:   0,
		ViewSequences:      &atomic.Value{},
		InMsgQSize:         40,
		MetricsView:        api.NewMetricsView(&disabled.Provider{}),
	}

	return tv
}

// TestViewKeepsTheCommitOfAPreparedProposal makes sure that a view that gets the pre-prepare of the proposal already
// in flight and prepared saves it without truncating the write ahead log, so that the proposal is still prepared when
// it is restored from the log after a restart, and that the view truncates the log for any other proposal.
func TestViewKeepsTheCommitOfAPreparedProposal(t *testing.T) {
	// another proposal at the sequence, of an earlier view, since the view refuses another one of its own view there
	other := proposal
	other.Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{LatestSequence: 0, ViewId: 0})

	inFlight := func(p types.Proposal, prepared bool) *bft.InFlightData {
		ifp := &bft.InFlightData{}
		ifp.StoreProposal(p)
		if prepared {
			ifp.StorePrepares(0, 0)
		}
		return ifp
	}

	// The node prepared the proposal before, so the log has its pre-prepare and its commit.
	proposed := &protos.SavedMessage{
		Content: &protos.SavedMessage_ProposedRecord{
			ProposedRecord: &protos.ProposedRecord{PrePrepare: prePrepare.GetPrePrepare()},
		},
	}
	commit := newCommitRecordFor(0, digest)

	for _, test := range []struct {
		description string
		inFlight    *bft.InFlightData
		prepared    bool
	}{
		{description: "the proposal in flight, prepared", inFlight: inFlight(proposal, true), prepared: true},
		{description: "the proposal in flight, not prepared", inFlight: inFlight(proposal, false)},
		{description: "another proposal in flight, prepared", inFlight: inFlight(other, true)},
		{description: "no in flight data", inFlight: nil},
	} {
		t.Run(test.description, func(t *testing.T) {
			logger := zap.NewNop().Sugar()
			dir := t.TempDir()
			writeAheadLog, err := wal.Create(logger, dir, nil)
			require.NoError(t, err)
			before := &bft.PersistedState{WAL: writeAheadLog, Logger: logger, InFlightProposal: &bft.InFlightData{}}
			require.NoError(t, before.Save(proposed, true))
			require.NoError(t, before.Save(commit, false))
			// The view and its state share the in-flight data, as they do in a node.
			state := &bft.PersistedState{WAL: writeAheadLog, Logger: logger, InFlightProposal: test.inFlight}
			if test.inFlight == nil {
				state.InFlightProposal = &bft.InFlightData{}
			}

			verifier := &mocks.VerifierMock{}
			verifier.On("VerificationSequence").Return(uint64(1))
			verifier.On("VerifyProposal", mock.Anything).Return(nil, nil)
			prepareSent := make(chan struct{}, 1)
			comm := &mocks.CommMock{}
			comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
				if args.Get(0).(*protos.Message).GetPrepare() != nil {
					select {
					case prepareSent <- struct{}{}:
					default:
					}
				}
			})

			view := &bft.View{
				RetrieveCheckpoint: (&types.Checkpoint{}).Get,
				Comm:               comm,
				Verifier:           verifier,
				SelfID:             2,
				State:              state,
				InFlight:           test.inFlight,
				Logger:             logger,
				N:                  4,
				NodesList:          []uint64{1, 2, 3, 4},
				LeaderID:           1,
				Quorum:             3,
				Number:             1,
				ProposalSequence:   0,
				ViewSequences:      &atomic.Value{},
				InMsgQSize:         40,
				MetricsView:        api.NewMetricsView(&disabled.Provider{}),
			}
			view.Start()
			view.HandleMessage(1, prePrepare)
			select {
			case <-prepareSent: // the view sends its prepare after it saves the pre-prepare
			case <-time.After(time.Minute):
				require.Fail(t, "the view did not send a prepare")
			}
			view.Abort()
			require.NoError(t, writeAheadLog.Close())

			writeAheadLog, entries, err := wal.InitializeAndReadAll(logger, dir, nil)
			require.NoError(t, err)
			defer writeAheadLog.Close()
			require.Equal(t, test.prepared, restoreInFlight(t, entries, 0).InFlightProposal.IsInFlightPrepared())
		})
	}
}

// carriedProposal was proposed at sequence 5 in view 1, after 2 decisions in it, with the commit signatures of the
// decision before it. The tests carry it into view 2.
var carriedProposal = types.Proposal{
	Header:  []byte{0},
	Payload: []byte{1},
	Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
		ViewId: 1, LatestSequence: 5, DecisionsInView: 2, PrevCommitSignatureDigest: []byte{7},
	}),
	VerificationSequence: 1,
}

func newCarryingView(selfID uint64, carried types.Proposal, comm bft.Comm, verifier *mocks.VerifierMock) *bft.View {
	signer := &mocks.SignerMock{}
	signer.On("SignProposal", mock.Anything, mock.Anything).Return(&types.Signature{ID: selfID, Value: []byte{4}})
	return &bft.View{
		RetrieveCheckpoint: (&types.Checkpoint{}).Get,
		DecisionsPerLeader: 100,
		State:              &bft.StateRecorder{},
		Logger:             zap.NewNop().Sugar(),
		N:                  4,
		NodesList:          []uint64{1, 2, 3, 4},
		LeaderID:           1,
		SelfID:             selfID,
		Quorum:             3,
		Number:             2,
		ProposalSequence:   5,
		Comm:               comm,
		Verifier:           verifier,
		Signer:             signer,
		ViewSequences:      &atomic.Value{},
		InMsgQSize:         40,
		MetricsView:        api.NewMetricsView(&disabled.Provider{}),
		Carried:            &carried,
	}
}

func nextMessage(t *testing.T, messages <-chan *protos.Message) *protos.Message {
	t.Helper()
	select {
	case m := <-messages:
		return m
	case <-time.After(time.Minute):
		require.Fail(t, "the view sent nothing")
		return nil
	}
}

func savedRecord(t *testing.T, entry []byte) *protos.SavedMessage {
	t.Helper()
	record := &protos.SavedMessage{}
	require.NoError(t, proto.Unmarshal(entry, record))
	return record
}

// TestViewStartsWithACarriedProposal makes sure that a view with a proposal carried from an earlier view starts with
// it at its first sequence, as if the leader had proposed it: the view saves it as a pre-prepare of this view, sends a
// prepare for it, signs its commit with this view, and decides it with its bytes unchanged and its requests. The metadata of the earlier view doesn't make the view
// reject it, and the leader doesn't send a pre-prepare for it. The proposal was prepared in the earlier view, so the
// commit record that proves it stays in the write ahead log. Its decision doesn't count as a decision in the view.
func TestViewStartsWithACarriedProposal(t *testing.T) {
	digest := carriedProposal.Digest()
	prepareFrom := &protos.Message{
		Version: types.ProtocolVersion,
		Content: &protos.Message_Prepare{Prepare: &protos.Prepare{View: 2, Seq: 5, Digest: digest}},
	}
	commitFrom := func(signer uint64) *protos.Message {
		return &protos.Message{
			Version: types.ProtocolVersion,
			Content: &protos.Message_Commit{Commit: &protos.Commit{
				View: 2, Seq: 5, Digest: digest, Signature: &protos.Signature{Signer: signer, Value: []byte{4}},
			}},
		}
	}
	// The node prepared the proposal in view 1, so the log has its pre-prepare and its commit of view 1.
	proposedInView1 := &protos.SavedMessage{
		Content: &protos.SavedMessage_ProposedRecord{
			ProposedRecord: &protos.ProposedRecord{
				PrePrepare: &protos.PrePrepare{View: 1, Seq: 5, Proposal: &protos.Proposal{
					Header:               carriedProposal.Header,
					Payload:              carriedProposal.Payload,
					Metadata:             carriedProposal.Metadata,
					VerificationSequence: uint64(carriedProposal.VerificationSequence),
				}},
			},
		},
	}
	commitInView1 := newCommitRecordFor(5, digest)

	for _, test := range []struct {
		description string
		selfID      uint64
	}{
		{description: "the leader", selfID: 1},
		{description: "a follower", selfID: 4},
	} {
		t.Run(test.description, func(t *testing.T) {
			logger := zap.NewNop().Sugar()
			dir := t.TempDir()
			writeAheadLog, err := wal.Create(logger, dir, nil)
			require.NoError(t, err)
			inFlight := &bft.InFlightData{}
			state := &bft.PersistedState{WAL: writeAheadLog, Logger: logger, InFlightProposal: inFlight}
			require.NoError(t, state.Save(proposedInView1, true))
			require.NoError(t, state.Save(commitInView1, false))

			sent := make(chan *protos.Message, 100)
			comm := &mocks.CommMock{}
			comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
				sent <- args.Get(0).(*protos.Message)
			})
			type decision struct {
				proposal types.Proposal
				requests []types.RequestInfo
			}
			decided := make(chan decision, 1)
			decider := &mocks.Decider{}
			decider.On("Decide", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				decided <- decision{proposal: args.Get(0).(types.Proposal), requests: args.Get(2).([]types.RequestInfo)}
			})
			requests := []types.RequestInfo{{ID: "1", ClientID: "client"}}
			verifier := &mocks.VerifierMock{}
			verifier.On("VerificationSequence").Return(uint64(1))
			verifier.On("RequestsFromProposal", carriedProposal).Return(requests)
			verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(2), nil, nil)
			view := newCarryingView(test.selfID, carriedProposal, comm, verifier)
			view.Decider = decider
			view.State = state
			view.InFlight = inFlight
			view.Start()

			prepare := nextMessage(t, sent).GetPrepare()
			require.NotNil(t, prepare, "the view must send a prepare first, and no pre-prepare")
			require.True(t, proto.Equal(&protos.Prepare{View: 2, Seq: 5, Digest: digest}, prepare), "got %v", prepare)

			view.HandleMessage(2, prepareFrom)
			view.HandleMessage(3, prepareFrom)
			commit := nextMessage(t, sent).GetCommit()
			require.NotNil(t, commit)
			require.Equal(t, uint64(2), commit.GetView())
			view.Signer.(*mocks.SignerMock).AssertCalled(t, "SignProposal",
				types.ProposalInView{Proposal: carriedProposal, CommitView: 2}, mock.Anything)

			view.HandleMessage(2, commitFrom(2))
			view.HandleMessage(3, commitFrom(3))
			select {
			case decision := <-decided:
				require.Equal(t, carriedProposal, decision.proposal)
				require.Equal(t, requests, decision.requests, "the decision must remove the proposal's requests from the pool")
			case <-time.After(time.Minute):
				require.Fail(t, "the view did not decide")
			}
			view.Abort()
			require.Equal(t, uint64(6), view.ProposalSequence)
			require.Zero(t, view.DecisionsInView)
			require.NoError(t, writeAheadLog.Close())

			writeAheadLog, entries, err := wal.InitializeAndReadAll(logger, dir, nil)
			require.NoError(t, err)
			defer writeAheadLog.Close()
			require.GreaterOrEqual(t, len(entries), 3)
			require.True(t, proto.Equal(proposedInView1, savedRecord(t, entries[0])))
			require.True(t, proto.Equal(commitInView1, savedRecord(t, entries[1])), "the commit of view 1 must stay")
			carriedRecord := savedRecord(t, entries[2]).GetProposedRecord().GetPrePrepare()
			require.Equal(t, uint64(2), carriedRecord.GetView())
			require.Equal(t, uint64(5), carriedRecord.GetSeq())
			require.True(t, proto.Equal(proposedInView1.GetProposedRecord().GetPrePrepare().GetProposal(), carriedRecord.GetProposal()))
		})
	}
}

// TestViewDoesNotVerifyACarriedProposalAgain makes sure that a view votes for its carried proposal without asking the
// application to verify it again, also when the application would now reject it: an honest node verified it when it
// was proposed, and the application may no longer accept it, for example because its verification depends on the time,
// or because the node already decided it, or because the application moved on to a later verification sequence. The
// view takes the proposal's requests from RequestsFromProposal.
func TestViewDoesNotVerifyACarriedProposalAgain(t *testing.T) {
	for _, test := range []struct {
		description          string
		decided              bool
		verificationSequence uint64
	}{
		{description: "not decided", verificationSequence: 1},
		{description: "decided", decided: true, verificationSequence: 1},
		{description: "of an earlier verification sequence", verificationSequence: 2},
		{description: "decided, of an earlier verification sequence", decided: true, verificationSequence: 2},
	} {
		t.Run(test.description, func(t *testing.T) {
			sent := make(chan *protos.Message, 10)
			comm := &mocks.CommMock{}
			comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
				sent <- args.Get(0).(*protos.Message)
			})
			verifier := &mocks.VerifierMock{}
			verifier.On("VerifyProposal", mock.Anything).Return(nil, errors.New("no longer valid")).Maybe()
			verifier.On("RequestsFromProposal", mock.Anything).Return(nil)
			verifier.On("VerificationSequence").Return(test.verificationSequence)
			view := newCarryingView(4, carriedProposal, comm, verifier)
			view.InFlight = &bft.InFlightData{}
			if test.decided {
				decided := &protos.Proposal{
					Header:               carriedProposal.Header,
					Payload:              carriedProposal.Payload,
					Metadata:             carriedProposal.Metadata,
					VerificationSequence: uint64(carriedProposal.VerificationSequence),
				}
				view.RetrieveCheckpoint = func() (*protos.Proposal, []*protos.Signature) { return decided, nil }
			}

			complained := make(chan struct{}, 1)
			fd := &mocks.FailureDetector{}
			fd.On("Complain", mock.Anything, mock.Anything).Run(func(mock.Arguments) { complained <- struct{}{} })
			view.FailureDetector = fd
			synchronizer := &mocks.Synchronizer{}
			synchronizer.On("Sync")
			view.Sync = synchronizer

			view.Start()
			defer view.Abort()
			var prepare *protos.Prepare
			select {
			case m := <-sent:
				prepare = m.GetPrepare()
			case <-complained:
				require.Fail(t, "the view complained about the carried proposal")
			case <-time.After(time.Minute):
				require.Fail(t, "the view sent nothing")
			}
			require.NotNil(t, prepare, "the view doesn't vote for the carried proposal")
			require.Equal(t, uint64(2), prepare.GetView())
			require.Equal(t, carriedProposal.Digest(), prepare.GetDigest())
			verifier.AssertNotCalled(t, "VerifyProposal", mock.Anything)
			verifier.AssertCalled(t, "RequestsFromProposal", carriedProposal)
		})
	}
}

// signaturesOfViews returns signatures of nodes 1, 2, ... of the given views, as verifyViewInValue reads them.
func signaturesOfViews(views ...byte) []*protos.Signature {
	signatures := make([]*protos.Signature, 0, len(views))
	for i, view := range views {
		signatures = append(signatures, &protos.Signature{Signer: uint64(i + 1), Value: []byte{view}})
	}
	return signatures
}

// verifyViewInValue makes the verifier return the first byte of a signature's value as the view it was made in, and
// its message as the auxiliary data, and reject a signature with no value, which has no view.
func verifyViewInValue(verifier *mocks.VerifierMock) {
	verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(func(signature types.Signature, _ types.Proposal) (uint64, []byte, error) {
		if len(signature.Value) == 0 {
			return 0, nil, errors.New("no commit view")
		}
		return uint64(signature.Value[0]), signature.Msg, nil
	})
}

// TestViewCountsOnlyCommitsOfItsView makes sure that a view decides only with commits of its own view: a commit for the
// same carried proposal in an earlier view doesn't count, so the signatures of a decision are all of one view.
func TestViewCountsOnlyCommitsOfItsView(t *testing.T) {
	digest := carriedProposal.Digest()
	prepareFrom := &protos.Message{
		Version: types.ProtocolVersion,
		Content: &protos.Message_Prepare{Prepare: &protos.Prepare{View: 2, Seq: 5, Digest: digest}},
	}
	commitFrom := func(signer uint64, view byte) *protos.Message {
		return &protos.Message{
			Version: types.ProtocolVersion,
			Content: &protos.Message_Commit{Commit: &protos.Commit{
				View: 2, Seq: 5, Digest: digest, Signature: &protos.Signature{Signer: signer, Value: []byte{view}},
			}},
		}
	}
	sent := make(chan *protos.Message, 10)
	comm := &mocks.CommMock{}
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		sent <- args.Get(0).(*protos.Message)
	})
	decided := make(chan []types.Signature, 1)
	decider := &mocks.Decider{}
	decider.On("Decide", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		decided <- args.Get(1).([]types.Signature)
	})
	verifier := &mocks.VerifierMock{}
	verifier.On("VerificationSequence").Return(uint64(1))
	verifier.On("RequestsFromProposal", mock.Anything).Return(nil)
	verifyViewInValue(verifier)
	view := newCarryingView(4, carriedProposal, comm, verifier)
	view.Decider = decider
	view.InFlight = &bft.InFlightData{}
	view.Start()
	defer view.Abort()

	require.NotNil(t, nextMessage(t, sent).GetPrepare())
	view.HandleMessage(2, prepareFrom)
	view.HandleMessage(3, prepareFrom)
	require.NotNil(t, nextMessage(t, sent).GetCommit())

	view.HandleMessage(2, commitFrom(2, 2))
	view.HandleMessage(3, commitFrom(3, 1))
	select {
	case <-decided:
		require.Fail(t, "the view decided with a commit of view 1")
	case <-time.After(200 * time.Millisecond):
	}

	view.HandleMessage(1, commitFrom(1, 2))
	select {
	case signatures := <-decided:
		signers := make([]uint64, 0, len(signatures))
		for _, signature := range signatures {
			signers = append(signers, signature.ID)
		}
		require.ElementsMatch(t, []uint64{1, 2, 4}, signers)
	case <-time.After(time.Minute):
		require.Fail(t, "the view did not decide")
	}
}

// TestViewChecksTheViewOfPrevCommitSignatures makes sure that a follower accepts a proposal only if the previous commit
// signatures in it are all of one view, in which the previous proposal could be committed: not before the view it was
// proposed in, and not after the current view. If the previous decision was made before commit signatures covered the
// view, or there was a membership change, its signatures aren't verified, and so the blacklist stays the same.
func TestViewChecksTheViewOfPrevCommitSignatures(t *testing.T) {
	// The previous proposal was proposed in view 1, unless the test says otherwise, and the view is 3.
	withoutView := []*protos.Signature{{Signer: 1}, {Signer: 2}, {Signer: 3}}
	preparesFrom := func(ids ...uint64) []byte { return bft.MarshalOrPanic(&protos.PreparesFrom{Ids: ids}) }
	// Only signer 1 of the signatures that make the certificate valid acknowledges a prepare from node 4. A repeated
	// signer and a signature of another view also do, which would take node 4 out of the blacklist if they counted.
	acknowledgingNode4 := []*protos.Signature{
		{Signer: 1, Value: []byte{3}, Msg: preparesFrom(4)},
		{Signer: 2, Value: []byte{3}, Msg: preparesFrom()},
		{Signer: 3, Value: []byte{3}, Msg: preparesFrom()},
		{Signer: 2, Value: []byte{3, 1}, Msg: preparesFrom(4)},
		{Signer: 4, Value: []byte{4}, Msg: preparesFrom(4)},
	}
	inThisViewBlacklisting4 := &protos.ViewMetadata{LatestSequence: 0, ViewId: 3, BlackList: []uint64{4}}
	// The previous decision was made before node 9 was removed, and this node's checkpoint has its signature.
	withARemovedNode := []types.Signature{
		{ID: 1, Value: []byte{3}, Msg: preparesFrom(1)},
		{ID: 2, Value: []byte{3}, Msg: preparesFrom(1)},
		{ID: 3, Value: []byte{3}, Msg: preparesFrom(1)},
		{ID: 9, Value: []byte{3}, Msg: preparesFrom(1)},
	}

	// This node synced the previous decision with all four signatures, more than the quorum the leader has.
	moreThanAQuorum := slices.Concat(withARemovedNode[:3], []types.Signature{{ID: 4, Value: []byte{3}, Msg: preparesFrom(1)}})

	for _, test := range []struct {
		description        string
		prevMetadata       *protos.ViewMetadata
		prevCommits        []*protos.Signature
		checkpointSigs     []types.Signature
		withoutCommitView  bool
		membershipChange   bool
		decisionsPerLeader uint64
		blacklist          []uint64
		accepted           bool
	}{
		{description: "one view", prevCommits: signaturesOfViews(2, 2, 2), accepted: true},
		{description: "the view the previous proposal was proposed in", prevCommits: signaturesOfViews(1, 1, 1), accepted: true},
		{description: "this view", prevCommits: signaturesOfViews(3, 3, 3), accepted: true},
		{description: "two views", prevCommits: signaturesOfViews(1, 2, 2)},
		{description: "before the previous proposal was proposed", prevCommits: signaturesOfViews(0, 0, 0)},
		{description: "after this view, of a leader whose view is behind them", prevCommits: signaturesOfViews(4, 4, 4), accepted: true},
		{description: "signatures without a view", prevCommits: withoutView},
		{description: "a quorum, and a signature without a view", prevCommits: append(signaturesOfViews(2, 2, 2), &protos.Signature{Signer: 4}), accepted: true},
		{description: "a quorum, and a repeated signer", prevCommits: append(signaturesOfViews(2, 2, 2), &protos.Signature{Signer: 1, Value: []byte{2, 1}}), accepted: true},
		{description: "a quorum, and a signature of another view", prevCommits: signaturesOfViews(2, 2, 2, 1), accepted: true},
		{
			description: "a quorum, and more signatures than twice the nodes",
			prevCommits: append(signaturesOfViews(2, 2, 2), signaturesOfViews(1, 1, 1, 1, 1, 1)...),
		},
		{
			description: "a quorum only with a signer that isn't a node",
			prevCommits: append(signaturesOfViews(2, 2), &protos.Signature{Signer: 9, Value: []byte{2}}),
		},
		{
			description: "fewer than a quorum once a repeated signer is dropped",
			prevCommits: append(signaturesOfViews(2, 2), &protos.Signature{Signer: 1, Value: []byte{2}}),
		},
		{
			description:        "the blacklist of the signatures that make the certificate valid",
			prevMetadata:       inThisViewBlacklisting4,
			prevCommits:        acknowledgingNode4,
			decisionsPerLeader: 1,
			blacklist:          []uint64{4},
			accepted:           true,
		},
		{
			description:        "a checkpoint with a signature of a node that was removed",
			prevMetadata:       &protos.ViewMetadata{LatestSequence: 0, ViewId: 3},
			prevCommits:        acknowledgingNode4[:3],
			checkpointSigs:     withARemovedNode,
			decisionsPerLeader: 1,
			accepted:           true,
		},
		{
			description:        "a checkpoint with more signatures than a quorum",
			prevMetadata:       &protos.ViewMetadata{LatestSequence: 0, ViewId: 3},
			prevCommits:        acknowledgingNode4[:3],
			checkpointSigs:     moreThanAQuorum,
			decisionsPerLeader: 1,
			accepted:           true,
		},
		{
			description:        "no previous commit signatures, and a checkpoint with a quorum",
			prevMetadata:       &protos.ViewMetadata{LatestSequence: 0, ViewId: 3},
			checkpointSigs:     moreThanAQuorum[:3],
			decisionsPerLeader: 1,
		},
		{
			description:        "the blacklist of all the signatures",
			prevMetadata:       inThisViewBlacklisting4,
			prevCommits:        acknowledgingNode4,
			decisionsPerLeader: 1,
		},
		{
			description:       "a previous decision made before commit signatures covered the view",
			prevCommits:       withoutView,
			withoutCommitView: true,
			accepted:          true,
		},
		{
			description:        "a previous decision made before commit signatures covered the view, with the same blacklist",
			prevCommits:        withoutView,
			withoutCommitView:  true,
			decisionsPerLeader: 1,
			accepted:           true,
		},
		{
			description:        "a previous decision made before commit signatures covered the view, with another blacklist",
			prevCommits:        withoutView,
			withoutCommitView:  true,
			decisionsPerLeader: 1,
			blacklist:          []uint64{2},
		},
		{
			// they would be verified with the nodes and the quorum of the new configuration
			description:        "signatures that don't make a valid certificate, after a membership change",
			prevCommits:        withoutView,
			membershipChange:   true,
			decisionsPerLeader: 1,
			accepted:           true,
		},
		{
			description:        "a membership change, with another blacklist",
			prevCommits:        withoutView,
			membershipChange:   true,
			decisionsPerLeader: 1,
			blacklist:          []uint64{2},
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			prevMetadata := &protos.ViewMetadata{LatestSequence: 0, ViewId: 1}
			if test.prevMetadata != nil {
				prevMetadata = test.prevMetadata
			}
			prevProposal := types.Proposal{Payload: []byte{1}, Metadata: bft.MarshalOrPanic(prevMetadata), VerificationSequence: 1}
			metadata := &protos.ViewMetadata{LatestSequence: 1, ViewId: 3, BlackList: test.blacklist}
			if test.decisionsPerLeader > 0 {
				metadata.PrevCommitSignatureDigest = bft.CommitSignaturesDigest(test.prevCommits)
			}
			newProposal := &protos.Proposal{Payload: []byte{2}, Metadata: bft.MarshalOrPanic(metadata), VerificationSequence: 1}
			sent := make(chan *protos.Message, 10)
			comm := &mocks.CommMock{}
			comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
				sent <- args.Get(0).(*protos.Message)
			})
			complained := make(chan struct{}, 1)
			fd := &mocks.FailureDetector{}
			fd.On("Complain", mock.Anything, mock.Anything).Run(func(mock.Arguments) { complained <- struct{}{} })
			synchronizer := &mocks.Synchronizer{}
			synchronizer.On("Sync")
			verifier := &mocks.VerifierMock{}
			verifier.On("VerificationSequence").Return(uint64(1))
			verifier.On("VerifyProposal", mock.Anything).Return(nil, nil)
			verifyViewInValue(verifier)
			verifier.On("AuxiliaryData", mock.Anything).Return(func(msg []byte) []byte { return msg })
			checkpoint := &types.Checkpoint{}
			if test.withoutCommitView {
				checkpoint.SetDecision(types.Decision{Proposal: prevProposal})
			} else {
				checkpoint.Set(prevProposal, test.checkpointSigs)
			}
			membershipNotifier := &mocks.MembershipNotifierMock{}
			membershipNotifier.On("MembershipChange").Return(test.membershipChange)
			view := &bft.View{
				MembershipNotifier: membershipNotifier,
				RetrieveCheckpoint: checkpoint.Get,
				WithoutCommitView:  checkpoint.WithoutCommitView,
				DecisionsPerLeader: test.decisionsPerLeader,
				State:              &bft.StateRecorder{},
				Logger:             zap.NewNop().Sugar(),
				N:                  4,
				NodesList:          []uint64{1, 2, 3, 4},
				LeaderID:           1,
				SelfID:             2,
				Quorum:             3,
				Number:             3,
				ProposalSequence:   1,
				Comm:               comm,
				Verifier:           verifier,
				Sync:               synchronizer,
				FailureDetector:    fd,
				ViewSequences:      &atomic.Value{},
				InMsgQSize:         40,
				MetricsView:        api.NewMetricsView(&disabled.Provider{}),
				MetricsBlacklist:   api.NewMetricsBlacklist(&disabled.Provider{}),
			}
			view.Start()
			defer view.Abort()

			view.HandleMessage(1, &protos.Message{
				Version: types.ProtocolVersion,
				Content: &protos.Message_PrePrepare{PrePrepare: &protos.PrePrepare{
					View: 3, Seq: 1, Proposal: newProposal, PrevCommitSignatures: test.prevCommits,
				}},
			})
			select {
			case m := <-sent:
				require.True(t, test.accepted, "the follower accepted the proposal")
				require.NotNil(t, m.GetPrepare())
			case <-complained:
				require.False(t, test.accepted, "the follower refused the proposal")
			case <-time.After(time.Minute):
				require.Fail(t, "the follower neither accepted nor refused the proposal")
			}
		})
	}
}

// TestLeaderKeepsTheBlacklistAfterADecisionWithoutCommitView makes sure that a leader whose previous decision was made
// before commit signatures covered the view proposes with the same blacklist, as the followers expect, since they
// can't verify the previous commit signatures. Otherwise, after the view changes, it blacklists the skipped leaders.
// Without rotation, the blacklist is empty.
func TestLeaderKeepsTheBlacklistAfterADecisionWithoutCommitView(t *testing.T) {
	prevProposal := types.Proposal{
		Payload:              []byte{1},
		Metadata:             bft.MarshalOrPanic(&protos.ViewMetadata{LatestSequence: 1, ViewId: 1, BlackList: []uint64{2}}),
		VerificationSequence: 1,
	}
	for _, test := range []struct {
		description        string
		withoutCommitView  bool
		decisionsPerLeader uint64
		updated            bool
		blacklist          []uint64
	}{
		{description: "a previous decision with a commit view", decisionsPerLeader: 1, updated: true},
		{description: "a previous decision without a commit view", withoutCommitView: true, decisionsPerLeader: 1, blacklist: []uint64{2}},
		{description: "a previous decision without a commit view, and no rotation", withoutCommitView: true},
	} {
		t.Run(test.description, func(t *testing.T) {
			checkpoint := &types.Checkpoint{}
			if test.withoutCommitView {
				checkpoint.SetDecision(types.Decision{Proposal: prevProposal})
			} else {
				checkpoint.Set(prevProposal, nil)
			}
			verifier := &mocks.VerifierMock{}
			verifier.On("VerificationSequence").Return(uint64(1))
			view := &bft.View{
				RetrieveCheckpoint: checkpoint.Get,
				WithoutCommitView:  checkpoint.WithoutCommitView,
				DecisionsPerLeader: test.decisionsPerLeader,
				Logger:             zap.NewNop().Sugar(),
				N:                  4,
				NodesList:          []uint64{1, 2, 3, 4},
				LeaderID:           4,
				SelfID:             4,
				Number:             3,
				ProposalSequence:   2,
				Verifier:           verifier,
				MetricsBlacklist:   api.NewMetricsBlacklist(&disabled.Provider{}),
			}
			metadata := &protos.ViewMetadata{}
			require.NoError(t, proto.Unmarshal(view.GetMetadata(), metadata))
			if test.updated {
				require.NotEqual(t, []uint64{2}, metadata.GetBlackList())
			} else {
				require.Equal(t, test.blacklist, metadata.GetBlackList())
			}
		})
	}
}

// TestViewCountsTheProposalAfterACarriedOne makes sure that after deciding a carried proposal, which doesn't count in
// the view, the view accepts the leader's next proposal with no decisions in the view, and counts it.
func TestViewCountsTheProposalAfterACarriedOne(t *testing.T) {
	next := types.Proposal{
		Header:               []byte{0},
		Payload:              []byte{2},
		Metadata:             bft.MarshalOrPanic(&protos.ViewMetadata{ViewId: 2, LatestSequence: 6}),
		VerificationSequence: 1,
	}
	prepareFor := func(seq uint64, digest string) *protos.Message {
		return &protos.Message{
			Version: types.ProtocolVersion,
			Content: &protos.Message_Prepare{Prepare: &protos.Prepare{View: 2, Seq: seq, Digest: digest}},
		}
	}
	commitFor := func(seq uint64, digest string, signer uint64) *protos.Message {
		return &protos.Message{
			Version: types.ProtocolVersion,
			Content: &protos.Message_Commit{Commit: &protos.Commit{
				View: 2, Seq: seq, Digest: digest, Signature: &protos.Signature{Signer: signer, Value: []byte{4}},
			}},
		}
	}

	sent := make(chan *protos.Message, 100)
	comm := &mocks.CommMock{}
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		sent <- args.Get(0).(*protos.Message)
	})
	decided := make(chan types.Proposal, 2)
	decider := &mocks.Decider{}
	decider.On("Decide", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		decided <- args.Get(0).(types.Proposal)
	})
	verifier := &mocks.VerifierMock{}
	verifier.On("VerificationSequence").Return(uint64(1))
	verifier.On("VerifyProposal", mock.Anything).Return(nil, nil)
	verifier.On("RequestsFromProposal", mock.Anything).Return(nil)
	verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(2), nil, nil)
	view := newCarryingView(4, carriedProposal, comm, verifier)
	view.Decider = decider
	view.Start()
	t.Cleanup(view.Abort)

	decide := func(seq uint64, digest string) types.Proposal {
		t.Helper()
		require.NotNil(t, nextMessage(t, sent).GetPrepare())
		view.HandleMessage(2, prepareFor(seq, digest))
		view.HandleMessage(3, prepareFor(seq, digest))
		require.NotNil(t, nextMessage(t, sent).GetCommit())
		view.HandleMessage(2, commitFor(seq, digest, 2))
		view.HandleMessage(3, commitFor(seq, digest, 3))
		select {
		case proposal := <-decided:
			return proposal
		case <-time.After(time.Minute):
			require.Fail(t, "the view did not decide")
			return types.Proposal{}
		}
	}

	require.Equal(t, carriedProposal, decide(5, carriedProposal.Digest()))

	view.HandleMessage(1, &protos.Message{
		Version: types.ProtocolVersion,
		Content: &protos.Message_PrePrepare{PrePrepare: &protos.PrePrepare{
			View: 2, Seq: 6, Proposal: &protos.Proposal{
				Header:               next.Header,
				Payload:              next.Payload,
				Metadata:             next.Metadata,
				VerificationSequence: uint64(next.VerificationSequence),
			},
		}},
	})
	require.Equal(t, next, decide(6, next.Digest()))

	view.Abort()
	require.Equal(t, uint64(7), view.ProposalSequence)
	require.Equal(t, uint64(1), view.DecisionsInView)
}

// TestViewIgnoresACarriedProposalOfAnotherSequence makes sure that a view that is not at the sequence of the carried
// proposal, for example after a restore or a sync, doesn't use it, and waits for a pre-prepare from the leader.
func TestViewIgnoresACarriedProposalOfAnotherSequence(t *testing.T) {
	for _, carriedSeq := range []uint64{4, 6} {
		t.Run(fmt.Sprintf("carried for sequence %d", carriedSeq), func(t *testing.T) {
			carried := carriedProposal
			carried.Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{ViewId: 1, LatestSequence: carriedSeq})
			fromLeader := types.Proposal{
				Header:               []byte{0},
				Payload:              []byte{2},
				Metadata:             bft.MarshalOrPanic(&protos.ViewMetadata{ViewId: 2, LatestSequence: 5}),
				VerificationSequence: 1,
			}

			sent := make(chan *protos.Message, 100)
			comm := &mocks.CommMock{}
			comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
				sent <- args.Get(0).(*protos.Message)
			})
			complained := make(chan uint64, 1)
			fd := &mocks.FailureDetector{}
			fd.On("Complain", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				complained <- args.Get(0).(uint64)
			})
			verifier := &mocks.VerifierMock{}
			verifier.On("VerificationSequence").Return(uint64(1))
			verifier.On("VerifyProposal", mock.Anything).Return(nil, nil)
			view := newCarryingView(4, carried, comm, verifier)
			view.DecisionsPerLeader = 0
			view.FailureDetector = fd
			view.Start()
			defer view.Abort()

			view.HandleMessage(1, &protos.Message{
				Version: types.ProtocolVersion,
				Content: &protos.Message_PrePrepare{PrePrepare: &protos.PrePrepare{
					View: 2, Seq: 5, Proposal: &protos.Proposal{
						Header:               fromLeader.Header,
						Payload:              fromLeader.Payload,
						Metadata:             fromLeader.Metadata,
						VerificationSequence: uint64(fromLeader.VerificationSequence),
					},
				}},
			})
			prepare := nextMessage(t, sent).GetPrepare()
			require.NotNil(t, prepare)
			require.Equal(t, fromLeader.Digest(), prepare.GetDigest())
			require.Empty(t, complained)
		})
	}
}

// TestViewComplainsAboutABadCarriedProposal makes sure that a view still checks the view and the verification sequence
// of a carried proposal, and complains and syncs instead of preparing it if it was proposed in a later view, or with a
// later verification sequence than the node's: the node may not have installed that configuration yet. It doesn't ask
// the application for the requests of a proposal it refuses.
func TestViewComplainsAboutABadCarriedProposal(t *testing.T) {
	laterView := carriedProposal
	laterView.Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{
		ViewId: 3, LatestSequence: 5, DecisionsInView: 2, PrevCommitSignatureDigest: []byte{7},
	})
	laterVerificationSequence := carriedProposal
	laterVerificationSequence.VerificationSequence = 2

	for _, test := range []struct {
		description string
		carried     types.Proposal
	}{
		{description: "proposed in a later view", carried: laterView},
		{description: "of a later verification sequence", carried: laterVerificationSequence},
	} {
		t.Run(test.description, func(t *testing.T) {
			complained := make(chan uint64, 1)
			fd := &mocks.FailureDetector{}
			fd.On("Complain", mock.Anything, false).Run(func(args mock.Arguments) {
				complained <- args.Get(0).(uint64)
			})
			synced := make(chan struct{}, 1)
			synchronizer := &mocks.Synchronizer{}
			synchronizer.On("Sync").Run(func(mock.Arguments) { synced <- struct{}{} })
			verifier := &mocks.VerifierMock{}
			verifier.On("VerificationSequence").Return(uint64(1))
			view := newCarryingView(4, test.carried, &mocks.CommMock{}, verifier)
			view.FailureDetector = fd
			view.Sync = synchronizer
			view.Start()

			select {
			case viewNumber := <-complained:
				require.Equal(t, uint64(2), viewNumber)
			case <-time.After(time.Minute):
				require.Fail(t, "the view did not complain")
			}
			select {
			case <-synced:
			case <-time.After(time.Minute):
				require.Fail(t, "the view did not sync")
			}
			view.Abort()
			require.Empty(t, view.State.(*bft.StateRecorder).SavedMessages)
		})
	}
}

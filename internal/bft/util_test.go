// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/pkg/api"
	"github.com/hyperledger/SmartBFT/pkg/metrics/disabled"
	"github.com/hyperledger/SmartBFT/pkg/types"
	"github.com/hyperledger/SmartBFT/pkg/wal"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestBlacklist(t *testing.T) {
	for _, tst := range []struct {
		preparesFrom       map[uint64]*protos.PreparesFrom
		prevMD             *protos.ViewMetadata
		decisionsPerLeader uint64
		currView           uint64
		currentLeader      uint64
		leaderRotation     bool
		expected           []uint64
		nodes              []uint64
		name               string
	}{
		{
			name:               "Node added to blacklist not first proposal and dont blacklist current leader",
			expected:           []uint64{2, 3},
			decisionsPerLeader: 1,
			nodes:              []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
			leaderRotation:     true,
			currView:           3,
			currentLeader:      4,
			prevMD: &protos.ViewMetadata{
				ViewId:          0,
				LatestSequence:  1,
				DecisionsInView: 0,
				BlackList:       nil,
			},
			preparesFrom: map[uint64]*protos.PreparesFrom{},
		},
		{
			name:               "Node added to blacklist first proposal",
			expected:           []uint64{getLeaderID(1, 4, []uint64{1, 2, 3, 4}, true, 0, 1, []uint64{1, 2})},
			decisionsPerLeader: 1,
			nodes:              []uint64{1, 2, 3, 4},
			leaderRotation:     true,
			currView:           2,
			prevMD: &protos.ViewMetadata{
				ViewId:          1,
				LatestSequence:  0,
				DecisionsInView: 1,
				BlackList:       []uint64{1, 2}, // Blacklist is already over capacity
			},
			preparesFrom: map[uint64]*protos.PreparesFrom{},
		},
		{
			name:               "Node removed from blacklist due to attestations",
			expected:           nil,
			decisionsPerLeader: 1,
			nodes:              []uint64{1, 2, 3, 4},
			leaderRotation:     true,
			currView:           1,
			prevMD: &protos.ViewMetadata{
				ViewId:          1,
				LatestSequence:  1,
				DecisionsInView: 1,
				BlackList:       []uint64{3},
			},
			preparesFrom: map[uint64]*protos.PreparesFrom{
				2: {Ids: []uint64{3}},
				3: {Ids: []uint64{3}},
			},
		},
		{
			name:               "Node removed from blacklist due to being removed from nodes",
			expected:           nil,
			decisionsPerLeader: 1,
			leaderRotation:     true,
			nodes:              []uint64{1, 2, 3, 4},
			currView:           1,
			prevMD: &protos.ViewMetadata{
				ViewId:          1,
				LatestSequence:  1,
				DecisionsInView: 1,
				BlackList:       []uint64{5},
			},
			preparesFrom: map[uint64]*protos.PreparesFrom{},
		},
	} {
		t.Run(tst.name, func(t *testing.T) {
			logConfig := zap.NewDevelopmentConfig()
			logger, _ := logConfig.Build()

			bl := blacklist{
				currentLeader:      tst.currentLeader,
				n:                  uint64(len(tst.nodes)),
				nodes:              tst.nodes,
				logger:             logger.Sugar(),
				metricsBlacklist:   api.NewMetricsBlacklist(&disabled.Provider{}),
				f:                  (len(tst.nodes) - 1) / 3,
				currView:           tst.currView,
				preparesFrom:       tst.preparesFrom,
				prevMD:             tst.prevMD,
				leaderRotation:     tst.leaderRotation,
				decisionsPerLeader: tst.decisionsPerLeader,
			}

			require.Equal(t, tst.expected, bl.computeUpdate())
		})
	}
}

func TestInFlightProposalLatest(t *testing.T) {
	prop := types.Proposal{
		VerificationSequence: 1,
		Metadata:             []byte{1},
		Payload:              []byte{2},
		Header:               []byte{3},
	}

	ifp := &InFlightData{}
	require.Nil(t, ifp.InFlightProposal())

	ifp.StoreProposal(prop)
	require.Equal(t, prop, *ifp.InFlightProposal())
}

// TestInFlightProposalIsClearedOnlyIfStillTheOneRead makes sure that clearIfStill clears the proposal that was read,
// also once it is prepared, but not a proposal stored after it was read.
func TestInFlightProposalIsClearedOnlyIfStillTheOneRead(t *testing.T) {
	ifp := &InFlightData{}
	ifp.StoreProposal(types.Proposal{Metadata: MarshalOrPanic(&protos.ViewMetadata{LatestSequence: 1})})
	read := ifp.InFlightProposal()
	next := types.Proposal{Metadata: MarshalOrPanic(&protos.ViewMetadata{LatestSequence: 2})}
	ifp.StoreProposal(next)
	require.False(t, ifp.clearIfStill(read))
	require.Equal(t, next, *ifp.InFlightProposal())

	read = ifp.InFlightProposal()
	ifp.StorePrepares(0, 2)
	require.True(t, ifp.clearIfStill(read))
	require.Nil(t, ifp.InFlightProposal())
	require.False(t, ifp.clearIfStill(read), "there is nothing to clear")
}

func TestInFlightProposalStaysPreparedWhenStoredAgain(t *testing.T) {
	proposal := func() types.Proposal {
		return types.Proposal{
			VerificationSequence: 1,
			Metadata:             MarshalOrPanic(&protos.ViewMetadata{LatestSequence: 1}),
			Payload:              []byte{2},
			Header:               []byte{},
		}
	}

	for _, test := range []struct {
		description string
		change      func(*types.Proposal)
		prepared    bool
	}{
		{description: "the same proposal", change: func(*types.Proposal) {}, prepared: true},
		{description: "a nil header instead of an empty one, which has the same digest", change: func(p *types.Proposal) {
			p.Header = nil
		}, prepared: true},
		{description: "another verification sequence", change: func(p *types.Proposal) { p.VerificationSequence = 2 }},
		{description: "other metadata", change: func(p *types.Proposal) {
			p.Metadata = MarshalOrPanic(&protos.ViewMetadata{LatestSequence: 1, DecisionsInView: 1})
		}},
		{description: "another header", change: func(p *types.Proposal) { p.Header = []byte{4} }},
		{description: "another payload", change: func(p *types.Proposal) { p.Payload = []byte{4} }},
	} {
		t.Run(test.description, func(t *testing.T) {
			checkpoint := &types.Checkpoint{}
			checkpoint.Set(types.Proposal{}, nil) // the genesis proposal, so any in flight proposal is reported
			vc := &ViewChanger{
				SelfID:     1,
				Logger:     zap.NewNop().Sugar(),
				Signer:     noopSigner{},
				Checkpoint: checkpoint,
				InFlight:   &InFlightData{},
			}

			vc.InFlight.StoreProposal(proposal())
			vc.InFlight.StorePrepares(0, 0)
			again := proposal()
			test.change(&again)
			vc.InFlight.StoreProposal(again)

			require.Equal(t, test.prepared, vc.InFlight.IsInFlightPrepared())
			viewData := &protos.ViewData{}
			require.NoError(t, proto.Unmarshal(vc.prepareViewDataMsg().GetViewData().GetRawViewData(), viewData))
			require.Equal(t, test.prepared, viewData.GetInFlightPrepared(), "the view data reports the prepared flag wrong")
			require.Equal(t, again.Payload, viewData.GetInFlightProposal().GetPayload())
		})
	}

	// the first proposal isn't prepared either once it is stored after another one
	ifp := &InFlightData{}
	ifp.StoreProposal(proposal())
	ifp.StorePrepares(0, 0)
	other := proposal()
	other.Payload = []byte{4}
	ifp.StoreProposal(other)
	ifp.StoreProposal(proposal())
	require.False(t, ifp.IsInFlightPrepared())
}

type noopSigner struct{}

func (noopSigner) Sign([]byte) []byte { return nil }

func (noopSigner) SignProposal(types.ProposalInView, []byte) *types.Signature {
	return &types.Signature{}
}

// TestViewDataInFlightWhileStored makes sure that the in flight proposal and whether it is prepared,
// as reported in a view data message, are taken together, even while the view stores a new in flight proposal.
// The view stores proposals with an even payload and then their prepares, and proposals with an odd payload
// without ever preparing them, so a view data message must never report an odd proposal as prepared.
func TestViewDataInFlightWhileStored(t *testing.T) {
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	checkpoint := &types.Checkpoint{}
	checkpoint.Set(types.Proposal{}, nil) // the genesis proposal, so any in flight proposal is reported
	vc := &ViewChanger{
		SelfID:     1,
		Logger:     basicLog.Sugar(),
		Signer:     noopSigner{},
		Checkpoint: checkpoint,
		InFlight:   &InFlightData{},
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-done:
				return
			default:
			}
			vc.InFlight.StoreProposal(types.Proposal{Payload: []byte{byte(i)}, Metadata: []byte{}})
			if i%2 == 0 {
				vc.InFlight.StorePrepares(0, 0)
			}
		}
	})

	inconsistent := 0
	for range 100000 {
		viewData := &protos.ViewData{}
		require.NoError(t, proto.Unmarshal(vc.prepareViewDataMsg().GetViewData().GetRawViewData(), viewData))
		if viewData.GetInFlightPrepared() && viewData.GetInFlightProposal().GetPayload()[0]%2 == 1 {
			inconsistent++
		}
	}
	close(done)
	wg.Wait()

	require.Zero(t, inconsistent, "view data reported an in flight proposal as prepared although it was never prepared")
}

func TestQuorum(t *testing.T) {
	// Ensure that quorum size is as expected.

	type quorum struct {
		N uint64
		F int
		Q int
	}

	quorums := []quorum{
		{4, 1, 3},
		{5, 1, 4},
		{6, 1, 4},
		{7, 2, 5},
		{8, 2, 6},
		{9, 2, 6},
		{10, 3, 7},
		{11, 3, 8},
		{12, 3, 8},
	}

	for _, testCase := range quorums {
		t.Run(fmt.Sprintf("%d nodes", testCase.N), func(t *testing.T) {
			Q, F := computeQuorum(testCase.N)
			require.Equal(t, testCase.Q, Q)
			require.Equal(t, testCase.F, F)
		})
	}
}

func TestGetLeaderId(t *testing.T) {
	nodes := []uint64{1, 2, 3, 4}
	view := uint64(0)

	decisionsPerLeader := uint64(1)
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(3), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(4), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(3), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(4), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 2
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(3), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(3), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(4), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(4), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 3
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(3), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(3), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(3), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 4
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(3), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 5
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 6
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 7
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 8
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(2), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 9
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 10
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(1), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	nodes = []uint64{11, 12, 13, 14, 15}
	decisionsPerLeader = 1
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 2
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 3
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 4
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 5
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	view = 1
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 6
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(12), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	view = 2
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 7
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(13), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	view = 3
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 8
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(14), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	view = 4
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 9
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(15), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	view = 5
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))

	decisionsPerLeader = 10
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 0, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 1, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 2, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 3, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 4, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 5, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 6, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 7, decisionsPerLeader, nil))
	require.Equal(t, uint64(11), getLeaderID(view, uint64(len(nodes)), nodes, true, 8, decisionsPerLeader, nil))
}

// restoringState restores a view to the given sequence and decisions, as a write ahead log with a later proposal does,
// and, if proposal is set, in the middle of that proposal, pre-prepared in the given view, in the given phase.
type restoringState struct {
	seq, decisions uint64
	proposal       *types.Proposal
	view           uint64
	phase          Phase
}

func (*restoringState) Save(*protos.SavedMessage, bool) error { return nil }

func (s *restoringState) Restore(v *View) error {
	v.ProposalSequence = s.seq
	v.DecisionsInView = s.decisions
	if s.proposal != nil {
		v.inFlightProposal = s.proposal
		v.Number = s.view
		v.Phase = s.phase
	}
	return nil
}

// TestNewProposerReportsTheCarriedProposalItStartsWith makes sure that a view uses a carried proposal only at the
// sequence it starts at, and starts with a carried proposal it was in the middle of when it was restored.
func TestNewProposerReportsTheCarriedProposalItStartsWith(t *testing.T) {
	carriedAt := func(view, seq uint64) *types.Proposal {
		return &types.Proposal{Metadata: MarshalOrPanic(&protos.ViewMetadata{ViewId: view, LatestSequence: seq})}
	}
	carried := carriedAt(1, 5)

	for _, test := range []struct {
		description string
		state       *restoringState
		viewNum     uint64
		carried     *types.Proposal
		startsWith  *types.Proposal
		viewCarried *types.Proposal // what the view gets as Carried
	}{
		{description: "carried for the start sequence", state: &restoringState{seq: 5}, viewNum: 2, carried: carried, startsWith: carried, viewCarried: carried},
		{description: "carried for another sequence", state: &restoringState{seq: 6}, viewNum: 2, carried: carried},
		{
			description: "restored in the middle of a carried proposal", viewNum: 2, startsWith: carried,
			state: &restoringState{seq: 5, proposal: carried, view: 2, phase: PROPOSED},
		},
		{
			description: "restored prepared, in the middle of a carried proposal", viewNum: 2, startsWith: carried,
			state: &restoringState{seq: 5, proposal: carried, view: 2, phase: PREPARED},
		},
		{
			description: "restored in the middle of a proposal of its view", viewNum: 1,
			state: &restoringState{seq: 5, proposal: carried, view: 1, phase: PROPOSED},
		},
		{
			description: "restored in the middle of a proposal of its view, and given a carried one", viewNum: 1, carried: carried,
			state: &restoringState{seq: 5, proposal: carriedAt(1, 5), view: 1, phase: PROPOSED},
		},
		{
			description: "restored in the middle of a carried proposal of an earlier view", viewNum: 3,
			state: &restoringState{seq: 5, proposal: carried, view: 2, phase: PROPOSED},
		},
		{
			description: "restored in the middle of a proposal of an earlier view, and given a carried one", viewNum: 3,
			carried: carried, startsWith: carried, viewCarried: carried,
			state: &restoringState{seq: 5, proposal: carriedAt(2, 5), view: 2, phase: PREPARED},
		},
		{
			description: "restored in the middle of a carried proposal, and given it again", viewNum: 2, carried: carried, startsWith: carried,
			state: &restoringState{seq: 5, proposal: carried, view: 2, phase: PROPOSED},
		},
		{
			description: "restored in the middle of a carried proposal, and given another one", viewNum: 2, startsWith: carried,
			carried: &types.Proposal{Payload: []byte{1}, Metadata: carried.Metadata},
			state:   &restoringState{seq: 5, proposal: carried, view: 2, phase: PROPOSED},
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			maker := &ProposalMaker{
				Checkpoint:    &types.Checkpoint{},
				State:         test.state,
				Logger:        zap.NewNop().Sugar(),
				MetricsView:   api.NewMetricsView(&disabled.Provider{}),
				ViewSequences: &atomic.Value{},
			}

			view, _, startsWith := maker.NewProposer(1, 5, test.viewNum, 0, 3, test.carried)
			require.Same(t, test.startsWith, startsWith)
			published := maker.ViewSequences.Load().(ViewSequence)
			require.Equal(t, test.viewNum, published.ViewNum)
			require.Same(t, test.startsWith, published.Carried, "the view publishes it")
			require.Same(t, test.viewCarried, view.(*View).Carried, "the view gets the carried proposal only if it starts with it")
		})
	}
}

// truncationRecordingState restores nothing, and records the truncation flag of every record saved to it.
type truncationRecordingState struct {
	restoringState
	truncateTo []bool
}

func (s *truncationRecordingState) Save(_ *protos.SavedMessage, truncateTo bool) error {
	s.truncateTo = append(s.truncateTo, truncateTo)
	return nil
}

// TestNewProposerResumesTheStoppedView makes sure that a view that restarts the view built before it, at the same
// number and sequence, goes on with the proposal that view was in the middle of, if it was proposed in that view, and
// saves it again, and otherwise starts afresh.
func TestNewProposerResumesTheStoppedView(t *testing.T) {
	proposalAt := func(view, seq uint64) *types.Proposal {
		return &types.Proposal{Payload: []byte{1}, Metadata: MarshalOrPanic(&protos.ViewMetadata{ViewId: view, LatestSequence: seq, DecisionsInView: 2})}
	}
	prepare := &protos.Message{Content: &protos.Message_Prepare{Prepare: &protos.Prepare{View: 1, Seq: 5}}}
	commit := &protos.Message{Content: &protos.Message_Commit{Commit: &protos.Commit{View: 1, Seq: 5}}}

	for _, test := range []struct {
		description string
		stopped     *View
		seq         uint64 // where the new view starts
		decisions   uint64 // the decisions the new view starts with
		phase       Phase
	}{
		{description: "proposed", stopped: &View{Number: 1, ProposalSequence: 5, inFlightProposal: proposalAt(1, 5), lastBroadcastSent: prepare}, seq: 5, decisions: 2, phase: PROPOSED},
		{description: "prepared", stopped: &View{Number: 1, ProposalSequence: 5, inFlightProposal: proposalAt(1, 5), lastBroadcastSent: commit}, seq: 5, decisions: 2, phase: PREPARED},
		{description: "no view before", seq: 5, phase: COMMITTED},
		{description: "no vote sent", stopped: &View{Number: 1, ProposalSequence: 5, inFlightProposal: proposalAt(1, 5)}, seq: 5, decisions: 2, phase: COMMITTED},
		{description: "an earlier view", stopped: &View{Number: 0, ProposalSequence: 5, inFlightProposal: proposalAt(0, 5), lastBroadcastSent: prepare}, seq: 5, decisions: 2, phase: COMMITTED},
		{description: "a carried proposal", stopped: &View{Number: 1, ProposalSequence: 5, inFlightProposal: proposalAt(0, 5), lastBroadcastSent: prepare}, seq: 5, decisions: 2, phase: COMMITTED},
		{description: "another sequence", stopped: &View{Number: 1, ProposalSequence: 5, inFlightProposal: proposalAt(1, 5), lastBroadcastSent: prepare}, seq: 6, decisions: 2, phase: COMMITTED},
		{description: "fewer decisions than it starts with", stopped: &View{Number: 1, ProposalSequence: 5, inFlightProposal: proposalAt(1, 5), lastBroadcastSent: prepare}, seq: 5, decisions: 3, phase: COMMITTED},
		{description: "more decisions than it starts with", stopped: &View{Number: 1, ProposalSequence: 5, inFlightProposal: proposalAt(1, 5), lastBroadcastSent: prepare}, seq: 5, decisions: 1, phase: COMMITTED},
		{description: "decided", stopped: &View{Number: 1, ProposalSequence: 6, inFlightProposal: proposalAt(1, 5), lastBroadcastSent: commit}, seq: 6, decisions: 2, phase: COMMITTED},
	} {
		t.Run(test.description, func(t *testing.T) {
			state := &truncationRecordingState{}
			maker := &ProposalMaker{
				Checkpoint:    &types.Checkpoint{},
				State:         state,
				Logger:        zap.NewNop().Sugar(),
				MetricsView:   api.NewMetricsView(&disabled.Provider{}),
				ViewSequences: &atomic.Value{},
				lastView:      test.stopped,
			}

			proposer, phase, _ := maker.NewProposer(2, test.seq, 1, test.decisions, 3, nil)
			view := proposer.(*View)
			require.Equal(t, test.phase, phase)
			require.Same(t, view, maker.lastView, "the next view restarts this one")
			if test.phase == COMMITTED {
				require.Nil(t, view.inFlightProposal)
				require.Empty(t, state.truncateTo, "the view saved records")
				return
			}
			// Saved again at the end of the write ahead log: a prepared proposal keeps the commit saved before it.
			truncations := map[Phase][]bool{PROPOSED: {true}, PREPARED: {false, false}}[test.phase]
			require.Equal(t, truncations, state.truncateTo)
			require.Same(t, test.stopped.inFlightProposal, view.inFlightProposal)
			require.Same(t, test.stopped.lastBroadcastSent, view.lastBroadcastSent, "the view sends its last vote again")
			require.Equal(t, uint64(2), view.DecisionsInView)
		})
	}
}

// TestAResumedViewIsRestoredFromTheWriteAheadLog makes sure that a view that resumed the proposal of the view it
// restarts is restored from the write ahead log in the middle of that proposal, also when a record was saved after the
// proposal, such as the new view record that the controller can save before it restarts the view.
func TestAResumedViewIsRestoredFromTheWriteAheadLog(t *testing.T) {
	logger := zap.NewNop().Sugar()
	proposal := types.Proposal{Payload: []byte{1}, Metadata: MarshalOrPanic(&protos.ViewMetadata{ViewId: 1, LatestSequence: 5})}
	prepare := &protos.Message{Content: &protos.Message_Prepare{Prepare: &protos.Prepare{View: 1, Seq: 5, Digest: proposal.Digest()}}}
	commit := &protos.Message{Content: &protos.Message_Commit{Commit: &protos.Commit{
		View: 1, Seq: 5, Digest: proposal.Digest(), Signature: &protos.Signature{Signer: 2},
	}}}
	proposed := &protos.SavedMessage{Content: &protos.SavedMessage_ProposedRecord{ProposedRecord: &protos.ProposedRecord{
		PrePrepare: &protos.PrePrepare{View: 1, Seq: 5, Proposal: proposalToProto(proposal)},
		Prepare:    prepare.GetPrepare(),
	}}}
	committed := &protos.SavedMessage{Content: &protos.SavedMessage_Commit{Commit: commit}}
	newView := &protos.SavedMessage{Content: &protos.SavedMessage_NewView{NewView: &protos.ViewMetadata{ViewId: 1, LatestSequence: 4}}}

	for _, phase := range []Phase{PROPOSED, PREPARED} {
		t.Run(phase.String(), func(t *testing.T) {
			dir := t.TempDir()
			writeAheadLog, err := wal.Create(logger, dir, nil)
			require.NoError(t, err)
			inFlight := &InFlightData{}
			state := &PersistedState{InFlightProposal: inFlight, Logger: logger, WAL: writeAheadLog}
			stopped := &View{Number: 1, ProposalSequence: 5, inFlightProposal: &proposal, lastBroadcastSent: prepare}
			require.NoError(t, state.Save(proposed, true))
			if phase == PREPARED {
				require.NoError(t, state.Save(committed, false))
				stopped.lastBroadcastSent = commit
			}
			require.NoError(t, state.Save(newView, false))

			maker := &ProposalMaker{
				Checkpoint:    &types.Checkpoint{},
				State:         state,
				InFlight:      inFlight,
				Logger:        logger,
				MetricsView:   api.NewMetricsView(&disabled.Provider{}),
				ViewSequences: &atomic.Value{},
				lastView:      stopped,
			}
			_, resumed, _ := maker.NewProposer(2, 5, 1, 0, 3, nil)
			require.Equal(t, phase, resumed)
			if phase == PROPOSED {
				require.NoError(t, state.Save(committed, false)) // the resumed view collects its prepares
			}
			require.NoError(t, writeAheadLog.Close())

			writeAheadLog, entries, err := wal.InitializeAndReadAll(logger, dir, nil)
			require.NoError(t, err)
			defer writeAheadLog.Close()
			restored := &View{Number: 1, ProposalSequence: 5, Verifier: votingVerifier{}, Signer: fixedSigner{id: 2}}
			require.NoError(t, (&PersistedState{Entries: entries, Logger: logger, InFlightProposal: &InFlightData{}}).Restore(restored))
			require.Equal(t, Phase(PREPARED), restored.Phase, "the restart is not in the middle of the proposal")
			require.True(t, sameProposal(proposal, *restored.inFlightProposal))
		})
	}
}

// appendingWAL is a write ahead log that records what is appended to it.
type appendingWAL struct {
	lock       sync.Mutex
	truncateTo []bool
}

func (w *appendingWAL) Append(_ []byte, truncateTo bool) error {
	w.lock.Lock()
	defer w.lock.Unlock()
	w.truncateTo = append(w.truncateTo, truncateTo)
	return nil
}

func (w *appendingWAL) truncations() []bool {
	w.lock.Lock()
	defer w.lock.Unlock()
	return slices.Clone(w.truncateTo)
}

// broadcastingComm records what a view broadcasts.
type broadcastingComm struct {
	stubComm
	sent chan *protos.Message
}

func (c *broadcastingComm) BroadcastConsensus(m *protos.Message) { c.sent <- m }

// TestNewProposerStartsALaterViewAfresh makes sure that a view restored in the middle of a proposal of an earlier view
// starts afresh in a later view, and can start with a carried proposal there.
func TestNewProposerStartsALaterViewAfresh(t *testing.T) {
	proposal := &protos.Proposal{
		Header:   []byte{1},
		Payload:  []byte{1},
		Metadata: MarshalOrPanic(&protos.ViewMetadata{ViewId: 2, LatestSequence: 5}),
	}
	proposed := MarshalOrPanic(&protos.SavedMessage{
		Content: &protos.SavedMessage_ProposedRecord{
			ProposedRecord: &protos.ProposedRecord{
				PrePrepare: &protos.PrePrepare{View: 2, Seq: 5, Proposal: proposal},
				Prepare:    &protos.Prepare{View: 2, Seq: 5, Digest: proposalFromProto(proposal).Digest()},
			},
		},
	})
	committed := MarshalOrPanic(&protos.SavedMessage{
		Content: &protos.SavedMessage_Commit{
			Commit: &protos.Message{Content: &protos.Message_Commit{Commit: &protos.Commit{
				View: 2, Seq: 5, Digest: proposalFromProto(proposal).Digest(), Signature: &protos.Signature{Signer: 2},
			}}},
		},
	})

	for _, test := range []struct {
		description string
		entries     [][]byte
		carried     bool // the later view starts with the restored proposal, carried into it
	}{
		{description: "proposed", entries: [][]byte{proposed}},
		{description: "prepared, and carried into the later view", entries: [][]byte{proposed, committed}, carried: true},
	} {
		t.Run(test.description, func(t *testing.T) {
			inFlight := &InFlightData{}
			wal := &appendingWAL{}
			comm := &broadcastingComm{sent: make(chan *protos.Message, 10)}
			maker := &ProposalMaker{
				N:                4,
				NodesList:        []uint64{1, 2, 3, 4},
				SelfID:           2,
				Checkpoint:       &types.Checkpoint{},
				State:            &PersistedState{Entries: test.entries, Logger: zap.NewNop().Sugar(), InFlightProposal: inFlight, WAL: wal},
				InFlight:         inFlight,
				Comm:             comm,
				Verifier:         acceptingVerifier{},
				Signer:           noopSigner{},
				Logger:           zap.NewNop().Sugar(),
				MetricsView:      api.NewMetricsView(&disabled.Provider{}),
				MetricsBlacklist: api.NewMetricsBlacklist(&disabled.Provider{}),
				ViewSequences:    &atomic.Value{},
				InMsqQSize:       10,
			}
			var carried *types.Proposal
			if test.carried {
				restored := proposalFromProto(proposal)
				carried = &restored
			}

			proposer, phase, startsWith := maker.NewProposer(1, 5, 3, 0, 3, carried)
			require.Equal(t, Phase(COMMITTED), phase, "the later view is still in the middle of the earlier view's proposal")
			require.Equal(t, carried, startsWith)
			require.NotNil(t, inFlight.InFlightProposal(), "the in flight data lost the proposal")
			require.True(t, proto.Equal(proposal, proposalToProto(*inFlight.InFlightProposal())))
			require.Equal(t, test.carried, inFlight.IsInFlightPrepared())

			proposer.Start()
			defer proposer.Abort()
			if !test.carried {
				select {
				case m := <-comm.sent:
					t.Fatalf("the view sent %v while it waits for a proposal", m)
				case <-time.After(100 * time.Millisecond):
				}
				return
			}
			// the view starts with the carried proposal: it sends its prepare of view 3, and keeps the earlier commit
			prepare := (<-comm.sent).GetPrepare()
			require.NotNil(t, prepare)
			require.Equal(t, uint64(3), prepare.GetView())
			require.Equal(t, []bool{false}, wal.truncations(), "the pre-prepare of the carried proposal truncated the log")
		})
	}
}

// TestNewProposerPublishesTheRestoredSequence makes sure that the sequence and the decisions a view publishes are the
// ones it runs at after the restore from the write ahead log, which can move it to a later sequence.
func TestNewProposerPublishesTheRestoredSequence(t *testing.T) {
	viewSequences := &atomic.Value{}
	maker := &ProposalMaker{
		Checkpoint:    &types.Checkpoint{},
		State:         &restoringState{seq: 12, decisions: 3},
		Logger:        zap.NewNop().Sugar(),
		MetricsView:   api.NewMetricsView(&disabled.Provider{}),
		ViewSequences: viewSequences,
	}

	view, _, _ := maker.NewProposer(1, 11, 0, 2, 3, nil)
	require.Equal(t, uint64(12), view.(*View).ProposalSequence)
	require.Equal(t, ViewSequence{ViewActive: true, ProposalSeq: 12, DecisionsInView: 3}, viewSequences.Load())
}

// TestAViewPublishesItsCarriedProposalUntilItMovesOn makes sure that a view that started with a carried proposal
// publishes it until it moves to its next sequence, also after it stops, so that a state response pairs the carried
// proposal only with the view and sequence it was carried into.
func TestAViewPublishesItsCarriedProposalUntilItMovesOn(t *testing.T) {
	carried := newCarriedProposal(5, 1)
	newView := func() *View {
		view := &View{
			N:                4,
			Number:           2,
			Logger:           zap.NewNop().Sugar(),
			MetricsView:      api.NewMetricsView(&disabled.Provider{}),
			ViewSequences:    &atomic.Value{},
			ProposalSequence: 5,
			InMsgQSize:       10,
			carriedAtStart:   carried,
		}
		view.ViewSequences.Store(ViewSequence{ViewActive: true, ViewNum: 2, ProposalSeq: 5, Carried: carried})
		return view
	}

	t.Run("stops", func(t *testing.T) {
		view := newView()
		view.Start()
		view.Abort()
		require.Equal(t, ViewSequence{ViewNum: 2, ProposalSeq: 5, Carried: carried}, view.ViewSequences.Load())
	})

	t.Run("moves to its next sequence", func(t *testing.T) {
		view := newView()
		view.prePrepare = make(chan *protos.Message, 1)
		view.nextPrePrepare = make(chan *protos.Message, 1)
		view.setupVotes()
		view.startNextSeq(false)
		require.Equal(t, ViewSequence{ViewActive: true, ViewNum: 2, ProposalSeq: 6}, view.ViewSequences.Load())
	})
}

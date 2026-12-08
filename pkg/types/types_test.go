// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package types_test

import (
	"testing"

	"github.com/hyperledger/SmartBFT/pkg/types"
	"github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
)

func TestRequestInfoString(t *testing.T) {
	ri := types.RequestInfo{ClientID: "alice", ID: "1"}
	require.Equal(t, "alice:1", ri.String())
}

func TestProposalDigest(t *testing.T) {
	proposal := types.Proposal{
		Payload:              []byte{1},
		Header:               []byte{2},
		Metadata:             []byte{3},
		VerificationSequence: 4,
	}

	digest := proposal.Digest()
	require.Len(t, digest, 64)
	require.Equal(t, digest, proposal.Digest())

	for _, tst := range []struct {
		name   string
		mutate func(*types.Proposal)
	}{
		{name: "payload", mutate: func(p *types.Proposal) { p.Payload = []byte{5} }},
		{name: "header", mutate: func(p *types.Proposal) { p.Header = []byte{5} }},
		{name: "metadata", mutate: func(p *types.Proposal) { p.Metadata = []byte{5} }},
		{name: "verification sequence", mutate: func(p *types.Proposal) { p.VerificationSequence = 5 }},
	} {
		t.Run(tst.name, func(t *testing.T) {
			other := proposal
			tst.mutate(&other)
			require.NotEqual(t, digest, other.Digest())
		})
	}
}

func TestCheckpoint(t *testing.T) {
	var checkpoint types.Checkpoint

	proposal, signatures := checkpoint.Get()
	require.Equal(t, &smartbftprotos.Proposal{}, proposal)
	require.Empty(t, signatures)

	checkpoint.Set(types.Proposal{
		Payload:              []byte{1},
		Header:               []byte{2},
		Metadata:             []byte{3},
		VerificationSequence: 4,
	}, []types.Signature{
		{ID: 1, Value: []byte{5}, Msg: []byte{6}},
		{ID: 2, Value: []byte{7}, Msg: []byte{8}},
	})

	proposal, signatures = checkpoint.Get()
	require.Equal(t, &smartbftprotos.Proposal{
		Payload:              []byte{1},
		Header:               []byte{2},
		Metadata:             []byte{3},
		VerificationSequence: 4,
	}, proposal)
	require.Equal(t, []*smartbftprotos.Signature{
		{Signer: 1, Value: []byte{5}, Msg: []byte{6}},
		{Signer: 2, Value: []byte{7}, Msg: []byte{8}},
	}, signatures)
}

// TestCheckpointWithoutCommitView makes sure that the checkpoint tells a decision made before commit signatures covered
// the view only by the decision the application reports without a view, and not by the genesis proposal.
func TestCheckpointWithoutCommitView(t *testing.T) {
	view := uint64(2)
	decided := types.Proposal{Metadata: []byte{3}}
	for _, test := range []struct {
		description       string
		set               func(*types.Checkpoint)
		withoutCommitView bool
	}{
		{description: "the genesis proposal", set: func(*types.Checkpoint) {}},
		{description: "a decision in a view", set: func(c *types.Checkpoint) { c.Set(decided, nil) }},
		{
			description: "a reported decision with a view",
			set:         func(c *types.Checkpoint) { c.SetDecision(types.Decision{Proposal: decided, CommitView: &view}) },
		},
		{
			description: "the reported genesis proposal",
			set:         func(c *types.Checkpoint) { c.SetDecision(types.Decision{}) },
		},
		{
			description:       "a reported decision without a view",
			set:               func(c *types.Checkpoint) { c.SetDecision(types.Decision{Proposal: decided}) },
			withoutCommitView: true,
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			var checkpoint types.Checkpoint
			test.set(&checkpoint)
			require.Equal(t, test.withoutCommitView, checkpoint.WithoutCommitView())
		})
	}
}

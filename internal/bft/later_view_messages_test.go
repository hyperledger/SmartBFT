// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/pkg/types"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
)

func laterPrePrepare(view uint64) *protos.Message {
	return &protos.Message{Content: &protos.Message_PrePrepare{PrePrepare: &protos.PrePrepare{View: view, Seq: 5}}}
}

func laterPrepare(view, seq uint64) *protos.Message {
	return &protos.Message{Content: &protos.Message_Prepare{Prepare: &protos.Prepare{View: view, Seq: seq}}}
}

func laterCommit(view uint64) *protos.Message {
	return &protos.Message{Content: &protos.Message_Commit{Commit: &protos.Commit{View: view, Seq: 5}}}
}

func TestLaterViewMessages(t *testing.T) {
	t.Run("the view gets the latest message of each kind", func(t *testing.T) {
		var l laterViewMessages
		prePrepare := laterPrePrepare(1)
		prepare5, prepare6, commit, other := laterPrepare(1, 5), laterPrepare(1, 6), laterCommit(1), laterPrepare(1, 5)
		l.add(1, prePrepare)
		l.add(1, prepare5)
		l.add(1, prepare6)
		l.add(1, commit)
		l.add(2, other)

		require.ElementsMatch(t, []laterViewMessage{
			{sender: 1, msg: prePrepare},
			{sender: 1, msg: prepare6},
			{sender: 1, msg: commit},
			{sender: 2, msg: other},
		}, l.take(1, 5))
	})

	t.Run("the messages a view gets stay kept until a view starts after their sequence", func(t *testing.T) {
		// the view drops a message for a sequence after the next one, but counts a commit there towards a sync
		var l laterViewMessages
		prepare6 := laterPrepare(1, 6)
		l.add(1, laterPrepare(1, 5))
		l.add(2, prepare6)

		require.Len(t, l.take(1, 5), 2)
		require.Len(t, l.take(1, 5), 2, "the messages should stay kept")
		require.Equal(t, []laterViewMessage{{sender: 2, msg: prepare6}}, l.take(1, 6), "a view started at sequence 6 should get only the message for sequence 6")
	})

	t.Run("a sender's messages for a later view replace those for an earlier one", func(t *testing.T) {
		var l laterViewMessages
		commit := laterCommit(2)
		l.add(1, laterPrepare(1, 5))
		l.add(1, commit)
		l.add(1, laterPrepare(1, 5)) // older than what is kept

		require.Empty(t, l.take(1, 5))
		require.Equal(t, []laterViewMessage{{sender: 1, msg: commit}}, l.take(2, 5))
	})

	t.Run("messages for a view the node skipped are dropped", func(t *testing.T) {
		var l laterViewMessages
		prepare := laterPrepare(3, 5)
		l.add(1, laterPrepare(1, 5))
		l.add(2, prepare)

		require.Empty(t, l.take(2, 5))
		require.Equal(t, []laterViewMessage{{sender: 2, msg: prepare}}, l.take(3, 5))
	})

	t.Run("messages for sequences before the one the view starts at are dropped", func(t *testing.T) {
		var l laterViewMessages
		prepare7, prepare5 := laterPrepare(1, 7), laterPrepare(1, 5)
		l.add(1, prepare7)
		l.add(2, prepare5) // the view starts after it

		require.Equal(t, []laterViewMessage{{sender: 1, msg: prepare7}}, l.take(1, 7))
		require.Equal(t, []laterViewMessage{{sender: 1, msg: prepare7}}, l.take(1, 0), "the message for sequence 5 should be dropped")
	})

	t.Run("a message for an earlier sequence doesn't replace one for a later sequence", func(t *testing.T) {
		var l laterViewMessages
		prepare6 := laterPrepare(1, 6)
		l.add(1, prepare6)
		l.add(1, laterPrepare(1, 5))

		require.Equal(t, []laterViewMessage{{sender: 1, msg: prepare6}}, l.take(1, 5))
	})

	t.Run("other messages are not kept", func(t *testing.T) {
		var l laterViewMessages
		l.add(1, &protos.Message{Content: &protos.Message_HeartBeat{HeartBeat: &protos.HeartBeat{View: 1}}})
		require.Empty(t, l.take(1, 0))
	})
}

// TestControllerKeepsTheMessagesARestartWouldLose makes sure that the controller keeps the view messages for a later
// view, and those of the view it runs from the sequence it runs on.
func TestControllerKeepsTheMessagesARestartWouldLose(t *testing.T) {
	c := &Controller{ViewSequences: &atomic.Value{}, runningViewNumber: 1}
	c.ViewSequences.Store(ViewSequence{ViewActive: true, ViewNum: 1, ProposalSeq: 5})
	for _, test := range []struct {
		view, seq uint64
		kept      bool
	}{
		{view: 0, seq: 9},
		{view: 1, seq: 4},
		{view: 1, seq: 5, kept: true},
		{view: 1, seq: 6, kept: true},
		{view: 1, seq: 7, kept: true},
		{view: 2, seq: 1, kept: true},
	} {
		require.Equal(t, test.kept, c.keepsForALaterStart(laterPrepare(test.view, test.seq)), "view %d, sequence %d", test.view, test.seq)
	}
}

// TestControllerDoesNotHandTheKeptMessagesAgainToAViewStartedWhereItStopped makes sure that a view started again at the
// view and sequence it stopped at doesn't get the kept messages, which the stopped view got, and that a view started
// at a later sequence gets those kept for that sequence on.
func TestControllerDoesNotHandTheKeptMessagesAgainToAViewStartedWhereItStopped(t *testing.T) {
	controller, recording := newCarryingController(t)
	builder := &handingProposerBuilder{recordingProposerBuilder: recording, handed: make(chan *protos.Message, 10)}
	controller.ProposerBuilder = builder
	controller.changeView(1, 5, 0, nil)
	prepare6 := laterPrepare(1, 6)
	controller.laterViewMsgs.add(2, laterPrepare(1, 5))
	controller.laterViewMsgs.add(3, prepare6)

	recording.views[0].Abort() // the view stops, and a sync that found nothing newer restarts it
	controller.changeView(1, 5, 0, nil)
	require.Never(t, func() bool { return len(builder.handed) > 0 }, 200*time.Millisecond, 5*time.Millisecond, "the view started again where it stopped got the kept messages")

	recording.views[1].Abort() // a sync brings the decision at sequence 5
	controller.changeView(1, 6, 1, nil)
	require.Equal(t, prepare6, nextVote(t, builder.handed))
	require.Never(t, func() bool { return len(builder.handed) > 0 }, 200*time.Millisecond, 5*time.Millisecond, "the view started at sequence 6 got the message for sequence 5")
}

// handingProposerBuilder builds views as recordingProposerBuilder does, which send the messages they get to handed.
type handingProposerBuilder struct {
	*recordingProposerBuilder
	handed chan *protos.Message
}

func (b *handingProposerBuilder) NewProposer(leader, seq, viewNum, decisions uint64, quorum int, carried *types.Proposal) (Proposer, Phase, *types.Proposal) {
	view, phase, startsWith := b.recordingProposerBuilder.NewProposer(leader, seq, viewNum, decisions, quorum, carried)
	return &handingView{Proposer: view, handed: b.handed}, phase, startsWith
}

type handingView struct {
	Proposer
	handed chan *protos.Message
}

func (v *handingView) HandleMessage(_ uint64, m *protos.Message) { v.handed <- m }

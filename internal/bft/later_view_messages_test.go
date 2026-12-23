// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"sync/atomic"
	"testing"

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
		require.Len(t, l.take(1, 5), 2, "the messages are no longer kept")
		require.Equal(t, []laterViewMessage{{sender: 2, msg: prepare6}}, l.take(1, 6), "a view started at the next sequence doesn't get the message for it")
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
		require.Equal(t, []laterViewMessage{{sender: 1, msg: prepare7}}, l.take(1, 0), "the message for sequence 5 is still kept")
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

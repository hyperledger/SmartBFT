// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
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
		}, l.take(1))
		require.Empty(t, l.take(1), "the messages were passed to the view already")
	})

	t.Run("a sender's messages for a later view replace those for an earlier one", func(t *testing.T) {
		var l laterViewMessages
		commit := laterCommit(2)
		l.add(1, laterPrepare(1, 5))
		l.add(1, commit)
		l.add(1, laterPrepare(1, 5)) // older than what is kept

		require.Empty(t, l.take(1))
		require.Equal(t, []laterViewMessage{{sender: 1, msg: commit}}, l.take(2))
	})

	t.Run("messages for a view the node skipped are dropped", func(t *testing.T) {
		var l laterViewMessages
		prepare := laterPrepare(3, 5)
		l.add(1, laterPrepare(1, 5))
		l.add(2, prepare)

		require.Empty(t, l.take(2))
		require.Equal(t, []laterViewMessage{{sender: 2, msg: prepare}}, l.take(3))
	})

	t.Run("other messages are not kept", func(t *testing.T) {
		var l laterViewMessages
		l.add(1, &protos.Message{Content: &protos.Message_HeartBeat{HeartBeat: &protos.HeartBeat{View: 1}}})
		require.Empty(t, l.take(1))
	})
}

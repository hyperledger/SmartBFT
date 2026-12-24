// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"sync"

	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
)

// laterViewMessages keeps the view messages (pre-prepares, prepares and commits) that the controller gets for a view
// later than the one it runs, or for that view from the sequence it runs on, so that a view that starts there later gets
// them. The running view doesn't vote with those of a later view, drops those for a sequence after the next one, and
// loses the others if a sync starts it again. Without this, a node that starts a view after the others, or that a sync
// brings to a sequence the others already sent their messages for, misses the votes they sent it there. For each sender
// it keeps only one message of each kind, the one for the latest view and sequence it sent one for, so it holds at most
// three messages for each node.
type laterViewMessages struct {
	lock     sync.Mutex
	bySender map[uint64]*senderLaterView
}

type senderLaterView struct {
	view uint64
	msgs [3]*protos.Message // the pre-prepare, the prepare and the commit
}

type laterViewMessage struct {
	sender uint64
	msg    *protos.Message
}

// add keeps the given view message, which is ahead of the view the controller runs.
func (l *laterViewMessages) add(sender uint64, m *protos.Message) {
	var kind int
	switch {
	case m.GetPrePrepare() != nil:
		kind = 0
	case m.GetPrepare() != nil:
		kind = 1
	case m.GetCommit() != nil:
		kind = 2
	default:
		return
	}
	view := viewNumber(m)

	l.lock.Lock()
	defer l.lock.Unlock()
	if l.bySender == nil {
		l.bySender = make(map[uint64]*senderLaterView)
	}
	kept, exists := l.bySender[sender]
	switch {
	case !exists || kept.view < view:
		kept = &senderLaterView{view: view}
		l.bySender[sender] = kept
	case kept.view > view:
		return
	}
	if old := kept.msgs[kind]; old != nil && proposalSequence(old) > proposalSequence(m) {
		return // a sync may need the one for the later sequence
	}
	kept.msgs[kind] = m
}

// take returns the messages kept for the given view from the given sequence on, and drops those kept for earlier views
// or sequences. It keeps the ones it returns, since the view drops those for a sequence after the next one but needs
// them once it gets there.
func (l *laterViewMessages) take(view, seq uint64) []laterViewMessage {
	l.lock.Lock()
	defer l.lock.Unlock()
	var taken []laterViewMessage
	for sender, kept := range l.bySender {
		switch {
		case kept.view > view:
			continue
		case kept.view < view:
			delete(l.bySender, sender)
			continue
		}
		var left bool
		for kind, m := range kept.msgs {
			if m == nil {
				continue
			}
			if proposalSequence(m) < seq {
				kept.msgs[kind] = nil
				continue
			}
			taken = append(taken, laterViewMessage{sender: sender, msg: m})
			left = true
		}
		if !left {
			delete(l.bySender, sender)
		}
	}
	return taken
}

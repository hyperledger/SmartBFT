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
// later than the one it runs, so that the view gets them once it starts. Until then the controller hands them only to
// the view it runs, which doesn't vote with them, so without this a node that starts a view after the others misses
// the votes they sent it in that view. For each sender it keeps only the latest message of each kind for the latest
// view it sent one for, so it holds at most three messages for each node.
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

// add keeps the given view message, which is for a later view than the one the controller runs.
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
	kept.msgs[kind] = m
}

// take returns the messages kept for the given view, which the controller now runs, and drops them and all those
// kept for earlier views.
func (l *laterViewMessages) take(view uint64) []laterViewMessage {
	l.lock.Lock()
	defer l.lock.Unlock()
	var taken []laterViewMessage
	for sender, kept := range l.bySender {
		if kept.view > view {
			continue
		}
		if kept.view == view {
			for _, m := range kept.msgs {
				if m != nil {
					taken = append(taken, laterViewMessage{sender: sender, msg: m})
				}
			}
		}
		delete(l.bySender, sender)
	}
	return taken
}

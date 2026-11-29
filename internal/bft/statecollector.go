// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"sync"
	"time"

	"github.com/hyperledger/SmartBFT/pkg/api"
	"github.com/hyperledger/SmartBFT/pkg/types"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
)

// StateCollector collects the current state from other nodes
type StateCollector struct {
	SelfID uint64
	N      uint64
	f      int

	Logger api.Logger

	incMsgs chan *incMsg

	CollectTimeout time.Duration

	stopOnce sync.Once
	stopChan chan struct{}
}

// Start starts the state collector
func (s *StateCollector) Start() {
	s.incMsgs = make(chan *incMsg, s.N)
	_, s.f = computeQuorum(s.N)
	s.stopChan = make(chan struct{})
	s.stopOnce = sync.Once{}
}

// HandleMessage handle messages addressed to the state collector
func (s *StateCollector) HandleMessage(sender uint64, m *protos.Message) {
	if m.GetStateTransferResponse() == nil {
		s.Logger.Panicf("Node %d handling a message which is not a response", s.SelfID)
	}
	msg := &incMsg{sender: sender, Message: m}
	s.Logger.Debugf("Node %d handling state response from %d", s.SelfID, sender)
	select {
	case <-s.stopChan:
		return
	case s.incMsgs <- msg:
	default: // if incMsgs is full do nothing
		s.Logger.Debugf("Node %d reached default in handling state response from %d", s.SelfID, sender)
	}
}

// ClearCollected clears the responses collected by the state collector
func (s *StateCollector) ClearCollected() {
	// drain message channel
	for len(s.incMsgs) > 0 {
		<-s.incMsgs
	}
}

// CollectedState is the state that more than f nodes reported: their view, the sequence their view is at, and the
// proposal their view carried into that sequence, or nil if they reported none.
type CollectedState struct {
	View    uint64
	Seq     uint64
	Carried *types.Proposal
}

// CollectStateResponses returns the state that more than f nodes reported, or nil on a timeout or a stop
func (s *StateCollector) CollectStateResponses() *CollectedState {
	timer := time.NewTimer(s.CollectTimeout)
	defer timer.Stop()

	s.Logger.Debugf("Node %d started collecting state responses", s.SelfID)

	// Responses match on view, sequence and carried proposal, so that the faulty nodes can't add or drop a carried
	// proposal. Honest nodes that disagree on the carried proposal can leave no state, which is safe.
	type key struct {
		view, seq uint64
		carried   string
	}
	responded := make(map[uint64]struct{}) // a node counts once
	counts := make(map[key]int)
	for {
		select {
		case <-s.stopChan:
			return nil
		case <-timer.C:
			s.Logger.Infof("Node %d reached the state collector timeout", s.SelfID)
			return nil
		case msg := <-s.incMsgs:
			s.Logger.Debugf("Node %d collected a response from %d", s.SelfID, msg.sender)
			if _, ok := responded[msg.sender]; ok {
				continue
			}
			responded[msg.sender] = struct{}{}
			response := msg.GetStateTransferResponse()
			state := &CollectedState{View: response.GetViewNum(), Seq: response.GetSequence()}
			k := key{view: state.View, seq: state.Seq}
			if carried := response.GetCarried(); carried != nil {
				proposal := proposalFromProto(carried)
				state.Carried = &proposal
				k.carried = proposal.Digest()
			}
			counts[k]++
			if counts[k] > s.f {
				s.Logger.Infof("Node %d collected a valid state: view - %d, seq - %d, carried - %t", s.SelfID, state.View, state.Seq, state.Carried != nil)
				return state
			}
		}
	}
}

func (s *StateCollector) close() {
	s.stopOnce.Do(
		func() {
			select {
			case <-s.stopChan:
				return
			default:
				close(s.stopChan)
			}
		},
	)
}

// Stop the state collector
func (s *StateCollector) Stop() {
	s.close()
}

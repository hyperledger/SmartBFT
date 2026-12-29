// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft_test

import (
	"bytes"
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
	"github.com/hyperledger/SmartBFT/pkg/metrics"
	"github.com/hyperledger/SmartBFT/pkg/metrics/disabled"
	"github.com/hyperledger/SmartBFT/pkg/types"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/protobuf/proto"
)

var (
	viewChangeMsg = &protos.Message{
		Content: &protos.Message_ViewChange{
			ViewChange: &protos.ViewChange{
				NextView: 1,
				Reason:   "",
			},
		},
	}
	metadata = bft.MarshalOrPanic(&protos.ViewMetadata{
		LatestSequence: 1,
		ViewId:         0,
	})
	lastDecision = types.Proposal{
		Header:               []byte{0},
		Payload:              []byte{1},
		Metadata:             metadata,
		VerificationSequence: 1,
	}
	lastDecisionSignatures       = []types.Signature{{ID: 0, Value: []byte{4}, Msg: []byte{5}}, {ID: 1, Value: []byte{4}, Msg: []byte{5}}, {ID: 2, Value: []byte{4}, Msg: []byte{5}}}
	lastDecisionSignaturesProtos = []*protos.Signature{{Signer: 0, Value: []byte{4}, Msg: []byte{5}}, {Signer: 1, Value: []byte{4}, Msg: []byte{5}}, {Signer: 2, Value: []byte{4}, Msg: []byte{5}}}
	vd                           = &protos.ViewData{
		NextView: 1,
		LastDecision: &protos.Proposal{
			Header:               lastDecision.Header,
			Payload:              lastDecision.Payload,
			Metadata:             lastDecision.Metadata,
			VerificationSequence: uint64(lastDecision.VerificationSequence),
		},
		LastDecisionSignatures: lastDecisionSignaturesProtos,
	}
	vdBytes      = bft.MarshalOrPanic(vd)
	viewDataMsg1 = &protos.Message{
		Content: &protos.Message_ViewData{
			ViewData: &protos.SignedViewData{
				RawViewData: vdBytes,
				Signer:      0,
				Signature:   nil,
			},
		},
	}
)

func TestViewChangerBasic(*testing.T) {
	// A simple test that starts a viewChanger and stops it

	vc := &bft.ViewChanger{
		N:          4,
		NodesList:  []uint64{0, 1, 2, 3},
		Ticker:     make(chan time.Time),
		InMsqQSize: 100,
	}

	vc.Start(0)

	vc.Stop()
	vc.Stop()
}

// expectAbortAndHold sets the controller expectations for a view change path:
// joining the view change aborts the view directly, and writing the record
// aborts and holds it.
func expectAbortAndHold(controller *mocks.ViewController) {
	controller.On("AbortView", mock.Anything, mock.Anything)
	controller.On("AbortViewAndHold", mock.Anything, mock.Anything, mock.Anything).Return(true)
	controller.On("ReleaseViewWrite")
	controller.On("LeaveView", mock.Anything)
}

func TestStartViewChange(t *testing.T) {
	// Test that when StartViewChange is called it broadcasts a message

	comm := &mocks.CommMock{}
	msgChan := make(chan *protos.Message)
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		msgChan <- args.Get(0).(*protos.Message)
	})
	reqTimer := &mocks.RequestsTimer{}
	reqTimer.On("StopTimers").Once()
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	controller := &mocks.ViewController{}
	expectAbortAndHold(controller)

	vc := &bft.ViewChanger{
		N:             4,
		NodesList:     []uint64{0, 1, 2, 3},
		Comm:          comm,
		RequestsTimer: reqTimer,
		Ticker:        make(chan time.Time),
		Logger:        log,
		Controller:    controller,
		InMsqQSize:    100,
	}

	vc.Start(0)

	vc.StartViewChange(0, true)
	msg := <-msgChan
	require.NotNil(t, msg.GetViewChange())

	vc.Stop()

	reqTimer.AssertNumberOfCalls(t, "StopTimers", 1)
	controller.AssertNumberOfCalls(t, "AbortView", 1)
}

// TestStartViewChangeOfAnOldView makes sure that the view changer ignores a complaint about a view before its own, such
// as a heartbeat timeout of a view the node left.
func TestStartViewChangeOfAnOldView(t *testing.T) {
	comm := &mocks.CommMock{}
	reqTimer := &mocks.RequestsTimer{}
	controller := &mocks.ViewController{}
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	ignored := make(chan struct{})
	var ignoredOnce sync.Once
	log := basicLog.WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
		if strings.Contains(entry.Message, "has a view change request with an old view 2") {
			ignoredOnce.Do(func() { close(ignored) })
		}
		return nil
	})).Sugar()

	vc := &bft.ViewChanger{
		N:             4,
		NodesList:     []uint64{0, 1, 2, 3},
		Comm:          comm,
		RequestsTimer: reqTimer,
		Ticker:        make(chan time.Time),
		Logger:        log,
		Controller:    controller,
		InMsqQSize:    100,
	}

	vc.Start(4)
	vc.StartViewChange(2, true)
	select {
	case <-ignored:
	case <-time.After(10 * time.Second):
		t.Fatal("the view changer didn't handle the complaint")
	}
	vc.Stop()

	comm.AssertNotCalled(t, "BroadcastConsensus", mock.Anything)
	reqTimer.AssertNotCalled(t, "StopTimers")
	controller.AssertNotCalled(t, "AbortView", mock.Anything, mock.Anything)
}

// viewChangeTest is a view changer of node 0 in a cluster of n nodes, with the mocks a view change uses.
type viewChangeTest struct {
	vc            *bft.ViewChanger
	comm          *mocks.CommMock
	controller    *mocks.ViewController
	state         *mocks.State
	reqTimer      *mocks.RequestsTimer
	broadcastChan chan *protos.Message
	sendChan      chan *protos.Message
	ticker        chan time.Time
	now           time.Time

	lock   sync.Mutex
	events []string // what the view changer did, in order
}

func (vt *viewChangeTest) record(event string) {
	vt.lock.Lock()
	defer vt.lock.Unlock()
	vt.events = append(vt.events, event)
}

// takeEvents returns what the view changer did since the last call.
func (vt *viewChangeTest) takeEvents() []string {
	vt.lock.Lock()
	defer vt.lock.Unlock()
	events := vt.events
	vt.events = nil
	return events
}

// newViewChangeTest starts a view changer that expects the given number of view changes.
func newViewChangeTest(t *testing.T, n uint64, viewChanges int) *viewChangeTest {
	vt := &viewChangeTest{
		comm:          &mocks.CommMock{},
		controller:    &mocks.ViewController{},
		state:         &mocks.State{},
		reqTimer:      &mocks.RequestsTimer{},
		broadcastChan: make(chan *protos.Message, viewChanges),
		sendChan:      make(chan *protos.Message, viewChanges),
		ticker:        make(chan time.Time),
		now:           time.Now(),
	}
	vt.comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		vt.record("broadcast view change")
		vt.broadcastChan <- args.Get(0).(*protos.Message)
	}).Times(viewChanges)
	vt.comm.On("SendConsensus", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		vt.record("send view data")
		vt.sendChan <- args.Get(1).(*protos.Message)
	}).Times(viewChanges)
	signer := &mocks.SignerMock{}
	signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	vt.reqTimer.On("StopTimers")
	vt.controller.On("AbortView", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		vt.record(fmt.Sprintf("abort %d", args.Get(0)))
	})
	vt.controller.On("AbortViewAndHold", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		vt.record(fmt.Sprintf("abort and hold %d", args.Get(0)))
	}).Return(true)
	vt.controller.On("LeaveView", mock.Anything).Run(func(args mock.Arguments) {
		vt.record(fmt.Sprintf("leave %d", args.Get(0)))
	})
	vt.controller.On("ReleaseViewWrite").Run(func(mock.Arguments) {
		vt.record("release")
	})
	vt.state.On("Save", mock.Anything, false).Run(func(mock.Arguments) {
		vt.record("save")
	}).Return(nil)

	nodes := make([]uint64, 0, n)
	for id := range n {
		nodes = append(nodes, id)
	}
	vt.vc = &bft.ViewChanger{
		SelfID:            0,
		N:                 n,
		NodesList:         nodes,
		Comm:              vt.comm,
		Signer:            signer,
		Logger:            basicLog.Sugar(),
		RequestsTimer:     vt.reqTimer,
		Ticker:            vt.ticker,
		ResendTimeout:     time.Minute,
		ViewChangeTimeout: time.Minute,
		InFlight:          &bft.InFlightData{},
		Checkpoint:        &types.Checkpoint{},
		Controller:        vt.controller,
		InMsqQSize:        0,
		State:             vt.state,
	}
	vt.vc.Start(0)
	t.Cleanup(vt.vc.Stop)
	return vt
}

// handle gives the view changer a message and returns once it has processed it.
// With no queue, the view changer takes the message right away, and it takes the tick only once it is done with it.
// The tick changes nothing, since no timeout has passed.
func (vt *viewChangeTest) handle(sender uint64, m *protos.Message) {
	vt.vc.HandleMessage(sender, m)
	vt.ticker <- vt.now
}

// sent returns the next message the view changer sent on the given channel, which must already be there.
func sent(t *testing.T, ch chan *protos.Message, msgAndArgs ...any) *protos.Message {
	t.Helper()
	require.NotEmpty(t, ch, msgAndArgs...)
	return <-ch
}

func TestViewChangeProcess(t *testing.T) {
	// Test the view change messages handling and process until sending a viewData message
	vt := newViewChangeTest(t, 4, 2)

	vt.handle(1, viewChangeMsg)
	vt.handle(2, viewChangeMsg)
	require.NotNil(t, sent(t, vt.broadcastChan).GetViewChange())
	require.NotNil(t, sent(t, vt.sendChan).GetViewData())
	vt.comm.AssertCalled(t, "SendConsensus", uint64(1), mock.Anything)
	vt.state.AssertNumberOfCalls(t, "Save", 1)
	// the node leaves view 0, so that it is never started again, after it saved the view change and before
	// it sends its view data, while it still holds the view
	require.Equal(t, []string{
		"broadcast view change", "abort 0", "abort and hold 0", "save", "leave 0", "release", "send view data",
	}, vt.takeEvents())

	// sending viewChange messages with same view doesn't make a difference
	vt.handle(1, viewChangeMsg)
	vt.handle(2, viewChangeMsg)

	// sending viewChange messages with bigger view doesn't make a difference
	msg3 := proto.Clone(viewChangeMsg).(*protos.Message)
	msg3.GetViewChange().NextView = 3
	vt.handle(2, msg3)
	vt.handle(1, msg3)
	require.Empty(t, vt.broadcastChan)
	require.Empty(t, vt.sendChan)

	// sending viewChange messages with the next view
	msg2 := proto.Clone(viewChangeMsg).(*protos.Message)
	msg2.GetViewChange().NextView = 2
	vt.handle(2, msg2)
	vt.handle(1, msg2)
	require.NotNil(t, sent(t, vt.broadcastChan).GetViewChange())
	require.NotNil(t, sent(t, vt.sendChan).GetViewData())
	vt.comm.AssertCalled(t, "SendConsensus", uint64(2), mock.Anything)
	require.Equal(t, []string{
		"broadcast view change", "abort 1", "abort and hold 1", "save", "leave 1", "release", "send view data",
	}, vt.takeEvents())

	vt.reqTimer.AssertNumberOfCalls(t, "StopTimers", 2)
	vt.controller.AssertNumberOfCalls(t, "AbortViewAndHold", 2)
	vt.state.AssertNumberOfCalls(t, "Save", 2)
}

func TestViewChangeJoinsAtFPlusOne(t *testing.T) {
	// With 7 nodes f is 2 and the quorum is 5. A node joins the view change once it gets view change messages
	// from f+1 = 3 nodes, and not before, and sends its view data once it gets them from Q-1 = 4 nodes, and not before.
	vt := newViewChangeTest(t, 7, 1)

	vt.handle(1, viewChangeMsg)
	vt.handle(2, viewChangeMsg)
	require.Empty(t, vt.broadcastChan, "the node joined the view change after f view change messages")

	vt.handle(3, viewChangeMsg)
	require.NotNil(t, sent(t, vt.broadcastChan, "the node did not join the view change after f+1 view change messages").GetViewChange())
	vt.controller.AssertCalled(t, "AbortView", uint64(0), mock.Anything)
	require.Empty(t, vt.sendChan, "the node sent its view data after f+1 view change messages")

	vt.handle(4, viewChangeMsg)
	require.NotNil(t, sent(t, vt.sendChan, "the node did not send its view data after Q-1 view change messages").GetViewData())
	vt.comm.AssertCalled(t, "SendConsensus", uint64(1), mock.Anything)
	vt.state.AssertNumberOfCalls(t, "Save", 1)
}

func TestViewDataProcess(t *testing.T) {
	// Test the view data messages handling and process until sending a newView message

	comm := &mocks.CommMock{}
	broadcastChan := make(chan *protos.Message)
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		if m := args.Get(0).(*protos.Message); m.GetNewView() != nil { // not the view change of the restore
			broadcastChan <- m
		}
	}).Twice()
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	verifier := &mocks.VerifierMock{}
	verifierSigWG := sync.WaitGroup{}
	verifier.On("VerifySignature", mock.Anything).Run(func(args mock.Arguments) {
		verifierSigWG.Done()
	}).Return(nil)
	controller := &mocks.ViewController{}
	viewNumChan := make(chan uint64)
	seqNumChan := make(chan uint64)
	controller.On("ViewChanged", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		num := args.Get(0).(uint64)
		viewNumChan <- num
		num = args.Get(1).(uint64)
		seqNumChan <- num
	}).Return(nil).Once()
	expectAbortAndHold(controller)
	signer := &mocks.SignerMock{}
	signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
	checkpoint := types.Checkpoint{}
	checkpoint.Set(lastDecision, lastDecisionSignatures)
	reqTimer := &mocks.RequestsTimer{}
	reqTimer.On("RestartTimers").Once()
	state := &mocks.State{}
	state.On("Save", mock.Anything, false).Return(nil)

	vc := &bft.ViewChanger{
		SelfID:        1,
		N:             4,
		NodesList:     []uint64{0, 1, 2, 3},
		Comm:          comm,
		Logger:        log,
		Verifier:      verifier,
		Controller:    controller,
		Ticker:        make(chan time.Time),
		Checkpoint:    &checkpoint,
		InFlight:      &bft.InFlightData{},
		Signer:        signer,
		RequestsTimer: reqTimer,
		InMsqQSize:    100,
		State:         state,
	}

	restoreViewChange(t, vc, 1)

	verifierSigWG.Add(1)
	vc.HandleMessage(0, viewDataMsg1)
	verifierSigWG.Wait()

	msg1 := proto.Clone(viewDataMsg1).(*protos.Message)
	msg1.GetViewData().Signer = 1

	verifierSigWG.Add(1)
	vc.HandleMessage(1, msg1)
	verifierSigWG.Wait()

	msg2 := proto.Clone(viewDataMsg1).(*protos.Message)
	msg2.GetViewData().Signer = 2

	verifierSigWG.Add(4)
	vc.HandleMessage(2, msg2)
	m := <-broadcastChan
	require.NotNil(t, m.GetNewView())
	verifierSigWG.Wait()
	num := <-viewNumChan
	require.Equal(t, uint64(1), num)
	num = <-seqNumChan
	require.Equal(t, uint64(2), num)

	vc.Stop()
	reqTimer.AssertCalled(t, "RestartTimers")
	state.AssertCalled(t, "Save", mock.Anything, false)
}

func TestNewViewProcess(t *testing.T) {
	// Test the new view messages handling and process until calling controller

	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	verifier := &mocks.VerifierMock{}
	verifierSigWG := sync.WaitGroup{}
	verifier.On("VerifySignature", mock.Anything).Run(func(args mock.Arguments) {
		verifierSigWG.Done()
	}).Return(nil)
	controller := &mocks.ViewController{}
	viewNumChan := make(chan uint64)
	seqNumChan := make(chan uint64)
	controller.On("ViewChanged", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		num := args.Get(0).(uint64)
		viewNumChan <- num
		num = args.Get(1).(uint64)
		seqNumChan <- num
	}).Return(nil).Once()
	expectAbortAndHold(controller)
	checkpoint := types.Checkpoint{}
	checkpoint.Set(lastDecision, lastDecisionSignatures)
	reqTimer := &mocks.RequestsTimer{}
	reqTimer.On("RestartTimers").Once()
	state := &mocks.State{}
	state.On("Save", mock.Anything, false).Return(nil)

	vc := &bft.ViewChanger{
		SelfID:        0,
		N:             4,
		NodesList:     []uint64{0, 1, 2, 3},
		Logger:        log,
		Verifier:      verifier,
		Controller:    controller,
		Ticker:        make(chan time.Time),
		Checkpoint:    &checkpoint,
		RequestsTimer: reqTimer,
		InMsqQSize:    100,
		State:         state,
	}

	restoreViewChange(t, vc, 2)

	// create a valid viewData message
	vd2 := proto.Clone(vd).(*protos.ViewData)
	vd2.NextView = 2

	vdBytes := bft.MarshalOrPanic(vd2)
	signed := make([]*protos.SignedViewData, 0)
	for len(signed) < 3 { // quorum = 3
		msg := &protos.Message{
			Content: &protos.Message_ViewData{
				ViewData: &protos.SignedViewData{
					RawViewData: vdBytes,
					Signer:      uint64(len(signed)),
					Signature:   nil,
				},
			},
		}
		signed = append(signed, msg.GetViewData())
	}
	msg := &protos.Message{
		Content: &protos.Message_NewView{
			NewView: &protos.NewView{
				SignedViewData: signed,
			},
		},
	}

	verifierSigWG.Add(3)
	vc.HandleMessage(2, msg)
	verifierSigWG.Wait()
	num := <-viewNumChan
	require.Equal(t, uint64(2), num)
	num = <-seqNumChan
	require.Equal(t, uint64(2), num)

	vc.Stop()
	reqTimer.AssertCalled(t, "RestartTimers")
	state.AssertCalled(t, "Save", mock.Anything, false)
}

func TestNormalProcess(t *testing.T) {
	// Test a full view change process

	comm := &mocks.CommMock{}
	msgChan := make(chan *protos.Message)
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		m := args.Get(0).(*protos.Message)
		msgChan <- m
	})
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	signer := &mocks.SignerMock{}
	signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
	verifier := &mocks.VerifierMock{}
	verifier.On("VerifySignature", mock.Anything).Return(nil)
	verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)
	controller := &mocks.ViewController{}
	viewNumChan := make(chan uint64)
	seqNumChan := make(chan uint64)
	controller.On("ViewChanged", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		num := args.Get(0).(uint64)
		viewNumChan <- num
		num = args.Get(1).(uint64)
		seqNumChan <- num
	}).Return(nil).Once()
	expectAbortAndHold(controller)
	reqTimer := &mocks.RequestsTimer{}
	reqTimer.On("StopTimers")
	reqTimer.On("RestartTimers")
	checkpoint := types.Checkpoint{}
	checkpoint.Set(lastDecision, lastDecisionSignatures)
	state := &mocks.State{}
	state.On("Save", mock.Anything, false).Return(nil)

	vc := &bft.ViewChanger{
		SelfID:        1,
		N:             4,
		NodesList:     []uint64{0, 1, 2, 3},
		Comm:          comm,
		Logger:        log,
		Verifier:      verifier,
		Controller:    controller,
		Signer:        signer,
		RequestsTimer: reqTimer,
		Ticker:        make(chan time.Time),
		InFlight:      &bft.InFlightData{},
		Checkpoint:    &checkpoint,
		InMsqQSize:    100,
		State:         state,
	}

	vc.Start(0)

	vc.HandleMessage(2, viewChangeMsg)
	vc.HandleMessage(3, viewChangeMsg)
	m := <-msgChan
	require.NotNil(t, m.GetViewChange())

	vc.HandleMessage(0, viewDataMsg1)
	msg2 := proto.Clone(viewDataMsg1).(*protos.Message)
	msg2.GetViewData().Signer = 2
	vc.HandleMessage(2, msg2)
	m = <-msgChan
	require.NotNil(t, m.GetNewView())

	num := <-viewNumChan
	require.Equal(t, uint64(1), num)
	num = <-seqNumChan
	require.Equal(t, uint64(2), num)

	controller.AssertNumberOfCalls(t, "AbortViewAndHold", 2)
	state.AssertNumberOfCalls(t, "Save", 2)

	vc.Stop()
}

func TestBadViewDataMessage(t *testing.T) {
	// Test that bad view data messages don't cause a view change

	for _, test := range []struct {
		description           string
		mutateViewData        func(*protos.Message)
		mutateVerifySig       func(*mocks.VerifierMock)
		expectedMessageLogged string
		notLeader             bool
		deliver               bool
	}{
		{
			description:           "wrong leader",
			expectedMessageLogged: "is not the next leader",
			mutateViewData: func(m *protos.Message) {
			},
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
			},
			notLeader: true,
		},
		{
			description:           "wrong view",
			expectedMessageLogged: "is in view",
			mutateViewData: func(m *protos.Message) {
				vd := &protos.ViewData{
					NextView: 10,
				}
				vdBytes := bft.MarshalOrPanic(vd)
				m.GetViewData().RawViewData = vdBytes
			},
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
			},
		},
		{
			description:           "nil last decision",
			expectedMessageLogged: "the last decision is not set",
			mutateViewData: func(m *protos.Message) {
				vd := &protos.ViewData{
					NextView:     1,
					LastDecision: nil,
				}
				vdBytes := bft.MarshalOrPanic(vd)
				m.GetViewData().RawViewData = vdBytes
			},
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
			},
		},
		{
			description:           "genesis",
			expectedMessageLogged: "the last decision seq (0) is lower than",
			mutateViewData: func(m *protos.Message) {
				vd := &protos.ViewData{
					NextView: 1,
					LastDecision: &protos.Proposal{
						Metadata: nil,
					},
				}
				vdBytes := bft.MarshalOrPanic(vd)
				m.GetViewData().RawViewData = vdBytes
			},
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
			},
		},
		{
			description:           "wrong last decision view",
			expectedMessageLogged: "is greater or equal to requested next view",
			mutateViewData: func(m *protos.Message) {
				vd := &protos.ViewData{
					NextView: 1,
					LastDecision: &protos.Proposal{
						Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
							LatestSequence: 1,
							ViewId:         1,
						}),
					},
				}
				vdBytes := bft.MarshalOrPanic(vd)
				m.GetViewData().RawViewData = vdBytes
			},
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
			},
		},
		{
			description:           "greater last decision sequence",
			expectedMessageLogged: "greater than this node's current sequence",
			mutateViewData: func(m *protos.Message) {
				vd := &protos.ViewData{
					NextView: 1,
					LastDecision: &protos.Proposal{
						Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
							LatestSequence: 3,
							ViewId:         0,
						}),
					},
				}
				vdBytes := bft.MarshalOrPanic(vd)
				m.GetViewData().RawViewData = vdBytes
			},
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
			},
		},
		{
			description:           "deliver last decision",
			expectedMessageLogged: "Delivering to app from deliverDecision the last decision proposal",
			mutateViewData: func(m *protos.Message) {
				vd := &protos.ViewData{
					NextView: 1,
					LastDecision: &protos.Proposal{
						Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
							LatestSequence: 2,
							ViewId:         0,
						}),
					},
					LastDecisionSignatures: lastDecisionSignaturesProtos,
				}
				vdBytes := bft.MarshalOrPanic(vd)
				m.GetViewData().RawViewData = vdBytes
			},
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
			},
			deliver: true,
		},
		{
			description:           "wrong signer",
			expectedMessageLogged: "is not the sender",
			mutateViewData: func(m *protos.Message) {
				m.GetViewData().Signer = 10
			},
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
			},
		},
		{
			description:           "invalid signature",
			expectedMessageLogged: "but signature is invalid",
			mutateViewData: func(m *protos.Message) {
			},
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
				verifierMock.On("VerifySignature", mock.Anything).Return(errors.New(""))
			},
		},
		{
			description:           "last decision not equal",
			expectedMessageLogged: "the last decisions are not equal",
			mutateViewData: func(m *protos.Message) {
				vd := &protos.ViewData{
					NextView: 1,
					LastDecision: &protos.Proposal{
						Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
							LatestSequence: 1,
							ViewId:         0,
						}),
					},
				}
				vdBytes := bft.MarshalOrPanic(vd)
				m.GetViewData().RawViewData = vdBytes
			},
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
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
			verifier := &mocks.VerifierMock{}
			test.mutateVerifySig(verifier)
			verifier.On("VerifySignature", mock.Anything).Return(nil)
			verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)
			verifier.On("VerifyProposal", mock.Anything).Return(nil, nil)
			verifier.On("RequestsFromProposal", mock.Anything).Return(nil)
			app := &mocks.ApplicationMock{}
			var deliverWG sync.WaitGroup
			deliverWG.Add(1)
			app.On("Deliver", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				deliverWG.Done()
			}).Return(types.Reconfig{InLatestDecision: false})
			pruner := &mocks.Pruner{}
			pruner.On("MaybePruneRevokedRequests")
			checkpoint := types.Checkpoint{}
			checkpoint.Set(lastDecision, lastDecisionSignatures)

			selfId := 1
			if test.notLeader {
				selfId = 2
			}

			vc := &bft.ViewChanger{
				SelfID:      uint64(selfId),
				N:           4,
				NodesList:   []uint64{0, 1, 2, 3},
				Logger:      log,
				Verifier:    verifier,
				Checkpoint:  &checkpoint,
				Application: app,
				Pruner:      pruner,
				Ticker:      make(chan time.Time),
				InMsqQSize:  100,
			}

			vc.Start(1)

			msg := proto.Clone(viewDataMsg1).(*protos.Message)
			test.mutateViewData(msg)

			vc.HandleMessage(0, msg)
			warningMsgLogged.Wait()

			if test.deliver {
				deliverWG.Wait()
			}

			vc.Stop()
		})
	}
}

func TestBadNewViewMessage(t *testing.T) {
	for _, test := range []struct {
		description           string
		expectedMessageLogged string
		notLeader             bool
		sync                  bool
		deliver               bool
		delivered             []types.Signature // the signatures delivered, if set
		mutateVerifySig       func(*mocks.VerifierMock)
		mutateNewView         func(*protos.Message)
	}{
		{
			description:           "wrong leader",
			expectedMessageLogged: "expected sender to be",
			notLeader:             true,
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
			},
			mutateNewView: func(m *protos.Message) {
			},
		},
		{
			description:           "wrong view",
			expectedMessageLogged: "while the currView is",
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
			},
			mutateNewView: func(m *protos.Message) {
				viewData := proto.Clone(vd).(*protos.ViewData)
				viewData.NextView = 2
				signed := make([]*protos.SignedViewData, 0)
				signed = append(signed, &protos.SignedViewData{
					RawViewData: bft.MarshalOrPanic(viewData),
					Signer:      0,
					Signature:   nil,
				})
				m.GetNewView().SignedViewData = signed
			},
		},
		{
			description:           "invalid signature",
			expectedMessageLogged: "but signature of",
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
				verifierMock.On("VerifySignature", mock.Anything).Return(errors.New(""))
			},
			mutateNewView: func(m *protos.Message) {
			},
		},
		{
			description:           "different last decision",
			expectedMessageLogged: "is with the same sequence but is not equal",
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
			},
			mutateNewView: func(m *protos.Message) {
				viewData := proto.Clone(vd).(*protos.ViewData)
				viewData.LastDecision.Payload = nil
				signed := make([]*protos.SignedViewData, 0)
				signed = append(signed, &protos.SignedViewData{
					RawViewData: bft.MarshalOrPanic(viewData),
					Signer:      0,
					Signature:   nil,
				})
				m.GetNewView().SignedViewData = signed
			},
		},
		{
			description:           "sync",
			expectedMessageLogged: "requested a sync",
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
			},
			mutateNewView: func(m *protos.Message) {
				viewData := proto.Clone(vd).(*protos.ViewData)
				viewData.LastDecision.Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{
					LatestSequence: 3,
					ViewId:         0,
				})
				signed := make([]*protos.SignedViewData, 0)
				signed = append(signed, &protos.SignedViewData{
					RawViewData: bft.MarshalOrPanic(viewData),
					Signer:      0,
					Signature:   nil,
				})
				m.GetNewView().SignedViewData = signed
			},
			sync: true,
		},
		{
			description:           "invalid last decision sequence",
			expectedMessageLogged: "greater or equal to requested next view",
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
			},
			mutateNewView: func(m *protos.Message) {
				viewData := proto.Clone(vd).(*protos.ViewData)
				viewData.LastDecision.Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{
					LatestSequence: 1,
					ViewId:         1,
				})
				signed := make([]*protos.SignedViewData, 0)
				signed = append(signed, &protos.SignedViewData{
					RawViewData: bft.MarshalOrPanic(viewData),
					Signer:      0,
					Signature:   nil,
				})
				m.GetNewView().SignedViewData = signed
			},
		},
		{
			description:           "last decision not set",
			expectedMessageLogged: "but the last decision of",
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
			},
			mutateNewView: func(m *protos.Message) {
				viewData := proto.Clone(vd).(*protos.ViewData)
				viewData.LastDecision = nil
				signed := make([]*protos.SignedViewData, 0)
				signed = append(signed, &protos.SignedViewData{
					RawViewData: bft.MarshalOrPanic(viewData),
					Signer:      0,
					Signature:   nil,
				})
				m.GetNewView().SignedViewData = signed
			},
		},
		{
			description:           "deliver",
			expectedMessageLogged: "but signature of",
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
				verifierMock.On("VerifySignature", mock.Anything).Return(errors.New(""))
			},
			mutateNewView: func(m *protos.Message) {
				viewData := proto.Clone(vd).(*protos.ViewData)
				viewData.LastDecision.Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{
					LatestSequence: 2,
					ViewId:         0,
				})
				signed := make([]*protos.SignedViewData, 0)
				signed = append(signed, &protos.SignedViewData{
					RawViewData: bft.MarshalOrPanic(viewData),
					Signer:      0,
					Signature:   nil,
				})
				m.GetNewView().SignedViewData = signed
			},
			deliver: true,
		},
		{
			description:           "deliver only the signatures that make the certificate valid",
			expectedMessageLogged: "but signature of",
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
				verifierMock.On("VerifySignature", mock.Anything).Return(errors.New(""))
				verifyNoValueFails(verifierMock)
			},
			mutateNewView: func(m *protos.Message) {
				viewData := proto.Clone(vd).(*protos.ViewData)
				viewData.LastDecision.Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{
					LatestSequence: 2,
					ViewId:         0,
				})
				viewData.LastDecisionSignatures = withDirtySignatures(lastDecisionSignaturesProtos)
				signed := make([]*protos.SignedViewData, 0)
				signed = append(signed, &protos.SignedViewData{
					RawViewData: bft.MarshalOrPanic(viewData),
					Signer:      0,
					Signature:   nil,
				})
				m.GetNewView().SignedViewData = signed
			},
			deliver:   true,
			delivered: typedSignatures(lastDecisionSignaturesProtos),
		},
		{
			description:           "not enough",
			expectedMessageLogged: "authenticated view data messages while the quorum is",
			mutateVerifySig: func(verifierMock *mocks.VerifierMock) {
			},
			mutateNewView: func(m *protos.Message) {
				signed := make([]*protos.SignedViewData, 0)
				signed = append(signed, &protos.SignedViewData{
					RawViewData: bft.MarshalOrPanic(vd),
					Signer:      0,
					Signature:   nil,
				})
				m.GetNewView().SignedViewData = signed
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
			verifier := &mocks.VerifierMock{}
			test.mutateVerifySig(verifier)
			verifier.On("VerifySignature", mock.Anything).Return(nil)
			verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)
			verifier.On("VerifyProposal", mock.Anything).Return(nil, nil)
			verifier.On("RequestsFromProposal", mock.Anything).Return(nil)
			app := &mocks.ApplicationMock{}
			var deliverWG sync.WaitGroup
			deliverWG.Add(1)
			var delivered []types.Signature
			app.On("Deliver", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				delivered = args.Get(1).([]types.Signature)
				deliverWG.Done()
			}).Return(types.Reconfig{InLatestDecision: false})
			pruner := &mocks.Pruner{}
			pruner.On("MaybePruneRevokedRequests")
			checkpoint := types.Checkpoint{}
			checkpoint.Set(lastDecision, lastDecisionSignatures)
			synchronizer := &mocks.Synchronizer{}
			synchronizerWG := sync.WaitGroup{}
			synchronizerWG.Add(1)
			synchronizer.On("Sync").Run(func(args mock.Arguments) {
				synchronizerWG.Done()
			})

			vc := &bft.ViewChanger{
				SelfID:       3,
				N:            4,
				NodesList:    []uint64{0, 1, 2, 3},
				Logger:       log,
				Checkpoint:   &checkpoint,
				Verifier:     verifier,
				Synchronizer: synchronizer,
				Application:  app,
				Pruner:       pruner,
				Ticker:       make(chan time.Time),
				InMsqQSize:   100,
			}

			restoreViewChange(t, vc, 1)

			vdBytes := bft.MarshalOrPanic(vd)
			signed := make([]*protos.SignedViewData, 0)
			for len(signed) < 3 { // quorum = 3
				msg := &protos.Message{
					Content: &protos.Message_ViewData{
						ViewData: &protos.SignedViewData{
							RawViewData: vdBytes,
							Signer:      uint64(len(signed)),
							Signature:   nil,
						},
					},
				}
				signed = append(signed, msg.GetViewData())
			}
			msg := &protos.Message{
				Content: &protos.Message_NewView{
					NewView: &protos.NewView{
						SignedViewData: signed,
					},
				},
			}
			test.mutateNewView(msg)

			if test.notLeader {
				vc.HandleMessage(0, msg)
			} else {
				vc.HandleMessage(1, msg)
			}

			if test.sync {
				synchronizerWG.Wait()
			}

			if test.deliver {
				deliverWG.Wait()
				if test.delivered != nil {
					require.Equal(t, test.delivered, delivered)
				}
			}

			warningMsgLogged.Wait()

			vc.Stop()
		})
	}
}

func TestResendViewChangeMessage(t *testing.T) {
	comm := &mocks.CommMock{}
	msgChan := make(chan *protos.Message)
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		msgChan <- args.Get(0).(*protos.Message)
	})
	reqTimer := &mocks.RequestsTimer{}
	reqTimer.On("StopTimers").Once()
	ticker := make(chan time.Time)
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	controller := &mocks.ViewController{}
	expectAbortAndHold(controller)

	vc := &bft.ViewChanger{
		N:                 4,
		NodesList:         []uint64{0, 1, 2, 3},
		Comm:              comm,
		RequestsTimer:     reqTimer,
		Ticker:            ticker,
		Logger:            log,
		Controller:        controller,
		ResendTimeout:     time.Second,
		ViewChangeTimeout: 10 * time.Second,
		InMsqQSize:        100,
	}

	vc.Start(0)
	startTime := time.Now()

	vc.StartViewChange(0, true)
	m := <-msgChan
	require.NotNil(t, m.GetViewChange())

	// no resend
	ticker <- startTime.Add(time.Millisecond)

	// resend
	ticker <- startTime.Add(2 * time.Second)
	m = <-msgChan
	require.NotNil(t, m.GetViewChange())

	// resend again
	ticker <- startTime.Add(4 * time.Second)
	m = <-msgChan
	require.NotNil(t, m.GetViewChange())

	vc.Stop()

	comm.AssertNumberOfCalls(t, "BroadcastConsensus", 3) // start view change and two resends
	reqTimer.AssertNumberOfCalls(t, "StopTimers", 1)
	controller.AssertNumberOfCalls(t, "AbortView", 1)
}

func TestViewChangerTimeout(t *testing.T) {
	comm := &mocks.CommMock{}
	comm.On("BroadcastConsensus", mock.Anything)
	reqTimerWG := sync.WaitGroup{}
	reqTimer := &mocks.RequestsTimer{}
	reqTimer.On("StopTimers").Run(func(args mock.Arguments) {
		reqTimerWG.Done()
	})
	ticker := make(chan time.Time)
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	synchronizer := &mocks.Synchronizer{}
	synchronizerWG := sync.WaitGroup{}
	synchronizer.On("Sync").Run(func(args mock.Arguments) {
		synchronizerWG.Done()
	})
	controller := &mocks.ViewController{}
	controllerWG := sync.WaitGroup{}
	controller.On("AbortView", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		controllerWG.Done()
	})

	vc := &bft.ViewChanger{
		N:                 4,
		NodesList:         []uint64{0, 1, 2, 3},
		Comm:              comm,
		RequestsTimer:     reqTimer,
		Ticker:            ticker,
		Logger:            log,
		ViewChangeTimeout: 10 * time.Second,
		ResendTimeout:     20 * time.Second,
		Synchronizer:      synchronizer,
		Controller:        controller,
		InMsqQSize:        100,
	}

	vc.Start(0)
	startTime := time.Now()

	controllerWG.Add(1)
	reqTimerWG.Add(1)
	vc.StartViewChange(0, true) // start timer
	controllerWG.Wait()
	reqTimerWG.Wait()

	synchronizerWG.Add(1)
	ticker <- startTime.Add(12 * time.Second) // timeout
	synchronizerWG.Wait()

	vc.Stop()

	synchronizer.AssertNumberOfCalls(t, "Sync", 1)
	reqTimer.AssertNumberOfCalls(t, "StopTimers", 1)
	controller.AssertNumberOfCalls(t, "AbortView", 1)
	comm.AssertNumberOfCalls(t, "BroadcastConsensus", 1)
}

func TestBackOff(t *testing.T) {
	comm := &mocks.CommMock{}
	comm.On("BroadcastConsensus", mock.Anything)
	reqTimerWG := sync.WaitGroup{}
	reqTimer := &mocks.RequestsTimer{}
	reqTimer.On("StopTimers").Run(func(args mock.Arguments) {
		reqTimerWG.Done()
	})
	ticker := make(chan time.Time)
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	synchronizer := &mocks.Synchronizer{}
	synchronizerWG := sync.WaitGroup{}
	synchronizer.On("Sync").Run(func(args mock.Arguments) {
		synchronizerWG.Done()
	})
	controller := &mocks.ViewController{}
	controllerWG := sync.WaitGroup{}
	controller.On("AbortView", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		controllerWG.Done()
	})

	timeout := 10 * time.Second

	vc := &bft.ViewChanger{
		N:                 4,
		NodesList:         []uint64{0, 1, 2, 3},
		Comm:              comm,
		RequestsTimer:     reqTimer,
		Ticker:            ticker,
		Logger:            log,
		ViewChangeTimeout: timeout,
		ResendTimeout:     100 * time.Second,
		Synchronizer:      synchronizer,
		Controller:        controller,
		InMsqQSize:        100,
	}

	vc.Start(0)
	startTime := time.Now()

	controllerWG.Add(1)
	reqTimerWG.Add(1)
	vc.StartViewChange(0, true) // start timer
	controllerWG.Wait()
	reqTimerWG.Wait()

	synchronizerWG.Add(1)
	ticker <- startTime.Add(timeout + 2*time.Second) // timeout
	synchronizerWG.Wait()

	ticker <- startTime.Add(timeout + 2*time.Second) // no timeout

	synchronizerWG.Add(1)
	ticker <- startTime.Add(2*timeout + 2*time.Second) // timeout with backOff
	synchronizerWG.Wait()

	vc.Stop()

	synchronizer.AssertNumberOfCalls(t, "Sync", 2)
	reqTimer.AssertNumberOfCalls(t, "StopTimers", 1)
	controller.AssertNumberOfCalls(t, "AbortView", 1)
	comm.AssertNumberOfCalls(t, "BroadcastConsensus", 1)
}

func TestCommitLastDecision(t *testing.T) {
	comm := &mocks.CommMock{}
	msgChan := make(chan *protos.Message)
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		m := args.Get(0).(*protos.Message)
		msgChan <- m
	})
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	signer := &mocks.SignerMock{}
	signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
	verifier := &mocks.VerifierMock{}
	verifier.On("VerifySignature", mock.Anything).Return(nil)
	verifyNoValueFails(verifier)
	verifier.On("VerifyProposal", mock.Anything).Return(nil, nil)
	verifier.On("RequestsFromProposal", mock.Anything).Return(nil)
	controller := &mocks.ViewController{}
	viewNumChan := make(chan uint64)
	seqNumChan := make(chan uint64)
	controller.On("ViewChanged", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		num := args.Get(0).(uint64)
		viewNumChan <- num
		num = args.Get(1).(uint64)
		seqNumChan <- num
	}).Return(nil).Once()
	expectAbortAndHold(controller)
	reqTimer := &mocks.RequestsTimer{}
	reqTimer.On("StopTimers")
	reqTimer.On("RestartTimers")
	checkpoint := types.Checkpoint{}
	checkpoint.Set(lastDecision, lastDecisionSignatures)
	app := &mocks.ApplicationMock{}
	var delivered []types.Signature
	app.On("Deliver", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		prop := args.Get(0).(types.Proposal)
		delivered = args.Get(1).([]types.Signature)
		checkpoint.Set(prop, delivered)
	}).Return(types.Reconfig{InLatestDecision: false})

	state := &mocks.State{}
	state.On("Save", mock.Anything, false).Return(nil)
	pruner := &mocks.Pruner{}
	pruner.On("MaybePruneRevokedRequests")

	vc := &bft.ViewChanger{
		SelfID:        1,
		N:             4,
		NodesList:     []uint64{0, 1, 2, 3},
		Comm:          comm,
		Logger:        log,
		Verifier:      verifier,
		Controller:    controller,
		Signer:        signer,
		RequestsTimer: reqTimer,
		Ticker:        make(chan time.Time),
		InFlight:      &bft.InFlightData{},
		Checkpoint:    &checkpoint,
		Application:   app,
		InMsqQSize:    100,
		State:         state,
		Pruner:        pruner,
	}

	vc.Start(0)

	vc.HandleMessage(2, viewChangeMsg)
	vc.HandleMessage(3, viewChangeMsg)
	m := <-msgChan
	require.NotNil(t, m.GetViewChange())

	nextViewData := proto.Clone(vd).(*protos.ViewData)
	nextViewData.LastDecision.Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{
		LatestSequence: 2,
		ViewId:         0,
	})
	// only the signatures that make the certificate valid are delivered
	nextViewData.LastDecisionSignatures = withDirtySignatures(lastDecisionSignaturesProtos)
	nextViewDateBytes := bft.MarshalOrPanic(nextViewData)
	viewData := proto.Clone(viewDataMsg1).(*protos.Message)
	viewData.GetViewData().RawViewData = nextViewDateBytes

	vc.HandleMessage(0, viewData)
	msg2 := proto.Clone(viewData).(*protos.Message)
	msg2.GetViewData().Signer = 2
	vc.HandleMessage(2, msg2)
	m = <-msgChan
	require.NotNil(t, m.GetNewView())

	num := <-viewNumChan
	require.Equal(t, uint64(1), num)
	num = <-seqNumChan
	require.Equal(t, uint64(3), num)

	controller.AssertNumberOfCalls(t, "AbortViewAndHold", 2)
	app.AssertNumberOfCalls(t, "Deliver", 1)
	require.Equal(t, typedSignatures(lastDecisionSignaturesProtos), delivered)
	pruner.AssertNumberOfCalls(t, "MaybePruneRevokedRequests", 1)
	state.AssertNumberOfCalls(t, "Save", 2)

	vc.Stop()
}

func TestFarBehindLastDecisionAndSync(t *testing.T) {
	// Scenario: a node gets a newView message with last decision with seq 3,
	// while its checkpoint shows that its last decision is only at seq 1,
	// the node calls sync to catch up.

	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	checkpoint := types.Checkpoint{}
	checkpoint.Set(lastDecision, lastDecisionSignatures)
	synchronizer := &mocks.Synchronizer{}
	synchronizerWG := sync.WaitGroup{}
	synchronizer.On("Sync").Run(func(args mock.Arguments) {
		synchronizerWG.Done()
	})

	vc := &bft.ViewChanger{
		SelfID:       3,
		N:            4,
		NodesList:    []uint64{0, 1, 2, 3},
		Logger:       log,
		Ticker:       make(chan time.Time),
		Checkpoint:   &checkpoint,
		Synchronizer: synchronizer,
	}

	decisionAhead := types.Proposal{
		Payload: []byte{1},
		Header:  []byte{2},
		Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
			LatestSequence: 3,
			ViewId:         0,
		}),
		VerificationSequence: 1,
	}

	viewData := proto.Clone(vd).(*protos.ViewData)
	viewData.LastDecision = &protos.Proposal{
		Payload:              decisionAhead.Payload,
		Header:               decisionAhead.Header,
		Metadata:             decisionAhead.Metadata,
		VerificationSequence: uint64(decisionAhead.VerificationSequence),
	}
	viewData.InFlightPrepared = true

	vdBytes := bft.MarshalOrPanic(viewData)

	signed := make([]*protos.SignedViewData, 0)
	for len(signed) < 3 { // quorum = 3
		msg := &protos.Message{
			Content: &protos.Message_ViewData{
				ViewData: &protos.SignedViewData{
					RawViewData: vdBytes,
					Signer:      uint64(len(signed)),
					Signature:   nil,
				},
			},
		}
		signed = append(signed, msg.GetViewData())
	}

	msg := &protos.Message{
		Content: &protos.Message_NewView{
			NewView: &protos.NewView{
				SignedViewData: signed,
			},
		},
	}

	restoreViewChange(t, vc, 1)

	synchronizerWG.Add(1)
	vc.HandleMessage(1, msg)
	synchronizerWG.Wait()

	vc.Stop()
}

func TestInFlightProposalInViewData(t *testing.T) {
	for _, test := range []struct {
		description    string
		getInFlight    func() *bft.InFlightData
		genesis        bool // the node has no last decision
		expectInflight bool
	}{
		{
			description: "in flight is nil",
			getInFlight: func() *bft.InFlightData {
				return &bft.InFlightData{}
			},
			expectInflight: false,
		},
		{
			description: "in flight same as last decision",
			getInFlight: func() *bft.InFlightData {
				inFlight := &bft.InFlightData{}
				inFlight.StoreProposal(lastDecision)
				return inFlight
			},
			expectInflight: false,
		},
		{
			description: "in flight is after last decision",
			getInFlight: func() *bft.InFlightData {
				return inFlightAt(2)
			},
			expectInflight: true,
		},
		{
			// for example, the node decided past it by a sync, which didn't prune it
			description: "in flight is before last decision",
			getInFlight: func() *bft.InFlightData {
				inFlight := inFlightAt(0)
				inFlight.StorePrepares(0, 0)
				return inFlight
			},
			expectInflight: false,
		},
		{
			description: "in flight is more than one sequence after last decision",
			getInFlight: func() *bft.InFlightData {
				return inFlightAt(3)
			},
			expectInflight: false,
		},
		{
			description: "in flight is the first proposal after genesis",
			getInFlight: func() *bft.InFlightData {
				return inFlightAt(1)
			},
			genesis:        true,
			expectInflight: true,
		},
		{
			description: "in flight is more than one sequence after genesis",
			getInFlight: func() *bft.InFlightData {
				return inFlightAt(2)
			},
			genesis:        true,
			expectInflight: false,
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			comm := &mocks.CommMock{}
			broadcastChan := make(chan *protos.Message)
			comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
				m := args.Get(0).(*protos.Message)
				broadcastChan <- m
			}).Twice()
			sendChan := make(chan *protos.Message)
			comm.On("SendConsensus", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				m := args.Get(1).(*protos.Message)
				sendChan <- m
			}).Twice()
			signer := &mocks.SignerMock{}
			signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
			basicLog, err := zap.NewDevelopment()
			require.NoError(t, err)
			log := basicLog.Sugar()
			reqTimer := &mocks.RequestsTimer{}
			reqTimer.On("StopTimers")
			controller := &mocks.ViewController{}
			expectAbortAndHold(controller)
			checkpoint := types.Checkpoint{}
			lastSequence := uint64(1)
			if test.genesis {
				lastSequence = 0
				checkpoint.Set(types.Proposal{}, nil)
			} else {
				checkpoint.Set(lastDecision, lastDecisionSignatures)
			}
			state := &mocks.State{}
			state.On("Save", mock.Anything, false).Return(nil)

			vc := &bft.ViewChanger{
				SelfID:        0,
				N:             4,
				NodesList:     []uint64{0, 1, 2, 3},
				Comm:          comm,
				Signer:        signer,
				Logger:        log,
				RequestsTimer: reqTimer,
				Ticker:        make(chan time.Time),
				InFlight:      test.getInFlight(),
				Checkpoint:    &checkpoint,
				Controller:    controller,
				InMsqQSize:    100,
				State:         state,
			}

			vc.Start(0)
			vc.HandleMessage(1, viewChangeMsg)
			vc.HandleMessage(2, viewChangeMsg)
			m := <-broadcastChan
			require.NotNil(t, m.GetViewChange())
			m = <-sendChan
			require.NotNil(t, m.GetViewData())
			viewData := &protos.ViewData{}
			require.NoError(t, proto.Unmarshal(m.GetViewData().GetRawViewData(), viewData))
			if test.expectInflight {
				require.NotNil(t, viewData.GetInFlightProposal())
			} else {
				require.Nil(t, viewData.GetInFlightProposal())
				require.False(t, viewData.GetInFlightPrepared(), "the view data says a proposal it doesn't have is prepared")
			}
			require.NotNil(t, viewData.GetLastDecision())
			require.NoError(t, bft.ValidateInFlight(viewData.GetInFlightProposal(), lastSequence), "the others reject the view data")
			comm.AssertCalled(t, "SendConsensus", uint64(1), mock.Anything)

			vc.Stop()

			reqTimer.AssertNumberOfCalls(t, "StopTimers", 1)
			controller.AssertNumberOfCalls(t, "AbortViewAndHold", 1)
			state.AssertNumberOfCalls(t, "Save", 1)
		})
	}
}

// inFlightAt returns in flight data with a proposal for the given sequence.
func inFlightAt(seq uint64) *bft.InFlightData {
	inFlight := &bft.InFlightData{}
	proposal := lastDecision
	proposal.Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{LatestSequence: seq})
	inFlight.StoreProposal(proposal)
	return inFlight
}

func TestValidateLastDecision(t *testing.T) {
	proposedInView1 := bft.MarshalOrPanic(&protos.ViewMetadata{LatestSequence: 1, ViewId: 1})

	for _, test := range []struct {
		description  string
		viewData     *protos.ViewData
		mutateVerify func(*mocks.VerifierMock)
		valid        bool
		sequence     uint64
		certified    []*protos.Signature // the signatures to deliver
	}{
		{
			description:  "last decision is not set",
			viewData:     &protos.ViewData{},
			mutateVerify: func(*mocks.VerifierMock) {},
		},
		{
			description: "last decision metadata is nil",
			viewData: &protos.ViewData{
				LastDecision: &protos.Proposal{},
			},
			mutateVerify: func(*mocks.VerifierMock) {},
			valid:        true,
		},
		{
			description: "unable to unmarshal last decision metadata",
			viewData: &protos.ViewData{
				LastDecision: &protos.Proposal{
					Metadata: []byte{0},
				},
			},
			mutateVerify: func(*mocks.VerifierMock) {},
		},
		{
			description: "last decision view is greater or equal to requested next view",
			viewData: &protos.ViewData{
				NextView: 1,
				LastDecision: &protos.Proposal{
					Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
						LatestSequence: 1,
						ViewId:         1,
					}),
				},
			},
			mutateVerify: func(*mocks.VerifierMock) {},
		},
		{
			description: "not enough signatures",
			viewData: &protos.ViewData{
				NextView: 1,
				LastDecision: &protos.Proposal{
					Metadata: metadata,
				},
			},
			mutateVerify: func(*mocks.VerifierMock) {},
		},
		{
			description: "invalid signatures",
			viewData: &protos.ViewData{
				NextView: 1,
				LastDecision: &protos.Proposal{
					Metadata: metadata,
				},
				LastDecisionSignatures: lastDecisionSignaturesProtos,
			},
			mutateVerify: func(verifier *mocks.VerifierMock) {
				verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, errors.New(""))
			},
		},
		{
			description: "not enough valid signatures",
			viewData: &protos.ViewData{
				NextView: 1,
				LastDecision: &protos.Proposal{
					Metadata: metadata,
				},
				LastDecisionSignatures: []*protos.Signature{{Signer: 0, Value: []byte{4}, Msg: []byte{5}}, {Signer: 0, Value: []byte{4}, Msg: []byte{5}}, {Signer: 1, Value: []byte{4}, Msg: []byte{5}}},
			},
			mutateVerify: func(verifier *mocks.VerifierMock) {
				verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)
			},
		},
		{
			description: "valid last decision",
			viewData: &protos.ViewData{
				NextView: 1,
				LastDecision: &protos.Proposal{
					Metadata: metadata,
				},
				LastDecisionSignatures: lastDecisionSignaturesProtos,
			},
			mutateVerify: func(verifier *mocks.VerifierMock) {
				verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)
			},
			valid:     true,
			sequence:  1,
			certified: lastDecisionSignaturesProtos,
		},
		{
			description: "signatures of different views",
			viewData: &protos.ViewData{
				NextView:               3,
				LastDecision:           &protos.Proposal{Metadata: metadata},
				LastDecisionSignatures: signaturesOfViews(1, 1, 2),
			},
			mutateVerify: verifyViewInValue,
		},
		{
			description: "signatures of the next view, of a node whose view is behind the view its decision was committed in",
			viewData: &protos.ViewData{
				NextView:               3,
				LastDecision:           &protos.Proposal{Metadata: metadata},
				LastDecisionSignatures: signaturesOfViews(3, 3, 3),
			},
			mutateVerify: verifyViewInValue,
			valid:        true,
			sequence:     1,
			certified:    signaturesOfViews(3, 3, 3),
		},
		{
			description: "signatures of a view before the decision was proposed",
			viewData: &protos.ViewData{
				NextView:               3,
				LastDecision:           &protos.Proposal{Metadata: proposedInView1},
				LastDecisionSignatures: signaturesOfViews(0, 0, 0),
			},
			mutateVerify: verifyViewInValue,
		},
		{
			description: "a quorum, and a repeated signer of another view",
			viewData: &protos.ViewData{
				NextView:     3,
				LastDecision: &protos.Proposal{Metadata: metadata},
				LastDecisionSignatures: append(signaturesOfViews(2, 2, 2),
					&protos.Signature{Signer: 1, Value: []byte{1}}),
			},
			mutateVerify: verifyViewInValue,
			valid:        true,
			sequence:     1,
			certified:    signaturesOfViews(2, 2, 2),
		},
		{
			description: "a quorum, and a repeated signer of the same view",
			viewData: &protos.ViewData{
				NextView:     3,
				LastDecision: &protos.Proposal{Metadata: metadata},
				LastDecisionSignatures: append(signaturesOfViews(2, 2, 2),
					&protos.Signature{Signer: 1, Value: []byte{2, 1}}),
			},
			mutateVerify: verifyViewInValue,
			valid:        true,
			sequence:     1,
			certified:    signaturesOfViews(2, 2, 2),
		},
		{
			description:  "a quorum, and a signature of another view",
			viewData:     &protos.ViewData{NextView: 3, LastDecision: &protos.Proposal{Metadata: metadata}, LastDecisionSignatures: signaturesOfViews(2, 2, 2, 1)},
			mutateVerify: verifyViewInValue,
			valid:        true,
			sequence:     1,
			certified:    signaturesOfViews(2, 2, 2),
		},
		{
			description: "a quorum, and a signature that doesn't verify, as one without a view",
			viewData: &protos.ViewData{
				NextView:               3,
				LastDecision:           &protos.Proposal{Metadata: metadata},
				LastDecisionSignatures: append(signaturesOfViews(2, 2, 2), &protos.Signature{Signer: 4}),
			},
			mutateVerify: verifyViewInValue,
			valid:        true,
			sequence:     1,
			certified:    signaturesOfViews(2, 2, 2),
		},
		{
			description: "a quorum in each of two views, of which the lower is taken",
			viewData: &protos.ViewData{
				NextView:               4,
				LastDecision:           &protos.Proposal{Metadata: metadata},
				LastDecisionSignatures: append(signaturesOfViews(3, 3, 3, 3), signaturesOfViews(2, 2, 2)...),
			},
			mutateVerify: verifyViewInValue,
			valid:        true,
			sequence:     1,
			certified:    signaturesOfViews(2, 2, 2),
		},
		{
			description: "fewer than a quorum once the others are dropped",
			viewData: &protos.ViewData{
				NextView:     3,
				LastDecision: &protos.Proposal{Metadata: metadata},
				LastDecisionSignatures: append(signaturesOfViews(2, 2),
					&protos.Signature{Signer: 1, Value: []byte{2}}, &protos.Signature{Signer: 3}, &protos.Signature{Signer: 4, Value: []byte{1}}),
			},
			mutateVerify: verifyViewInValue,
		},
		{
			description: "signatures without a view, as a decision made before commit signatures covered the view",
			viewData: &protos.ViewData{
				NextView:               3,
				LastDecision:           &protos.Proposal{Metadata: metadata},
				LastDecisionSignatures: []*protos.Signature{{Signer: 1}, {Signer: 2}, {Signer: 3}, {Signer: 4}},
			},
			mutateVerify: verifyViewInValue,
		},
		{
			description: "a carried decision, with signatures of a later view than it was proposed in",
			viewData: &protos.ViewData{
				NextView:               3,
				LastDecision:           &protos.Proposal{Metadata: proposedInView1},
				LastDecisionSignatures: signaturesOfViews(2, 2, 2),
			},
			mutateVerify: verifyViewInValue,
			valid:        true,
			sequence:     1,
			certified:    signaturesOfViews(2, 2, 2),
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			verifier := &mocks.VerifierMock{}
			test.mutateVerify(verifier)
			seq, signatures, err := bft.ValidateLastDecision(test.viewData, 3, []uint64{0, 1, 2, 3, 4}, verifier)
			if test.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			require.Equal(t, test.sequence, seq)
			require.Equal(t, typedSignatures(test.certified), signatures)
		})
	}
}

// TestValidateLastDecisionBoundsTheVerifications makes sure that validating a last decision another node sent verifies
// at most two signatures for each node: signers that aren't nodes aren't verified, and a certificate with more
// signatures is rejected before any is verified.
func TestValidateLastDecisionBoundsTheVerifications(t *testing.T) {
	nodes := []uint64{1, 2, 3, 4}
	valid := func(signers ...uint64) []*protos.Signature {
		signatures := make([]*protos.Signature, 0, len(signers))
		for _, signer := range signers {
			signatures = append(signatures, &protos.Signature{Signer: signer, Value: []byte("ok")})
		}
		return signatures
	}
	junk := func(count int) []*protos.Signature {
		signatures := make([]*protos.Signature, 0, count)
		for range count {
			signatures = append(signatures, &protos.Signature{Signer: 1, Value: []byte("junk")})
		}
		return signatures
	}
	concat := func(lists ...[]*protos.Signature) []*protos.Signature {
		var signatures []*protos.Signature
		for _, list := range lists {
			signatures = append(signatures, list...)
		}
		return signatures
	}

	for _, test := range []struct {
		description   string
		signatures    []*protos.Signature
		certified     []*protos.Signature
		verifications int64
	}{
		{
			description:   "a quorum, and a few signatures that don't verify",
			signatures:    concat(junk(1), valid(1, 2, 3), junk(2)),
			certified:     valid(1, 2, 3),
			verifications: 6,
		},
		{
			description: "a quorum, and more signatures than twice the nodes",
			signatures:  concat(junk(500), valid(1, 2, 3), junk(500)),
		},
		{
			description:   "a quorum, and signers that aren't nodes",
			signatures:    valid(1, 2, 3, 9, 10),
			certified:     valid(1, 2, 3),
			verifications: 3,
		},
		{
			description:   "a quorum only with signers that aren't nodes",
			signatures:    valid(1, 2, 9),
			verifications: 2,
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			vd := &protos.ViewData{
				NextView:               5,
				LastDecision:           &protos.Proposal{Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{LatestSequence: 20, ViewId: 3})},
				LastDecisionSignatures: test.signatures,
			}
			verifier := &countingVerifier{}
			_, signatures, err := bft.ValidateLastDecision(vd, 3, nodes, verifier)
			if test.certified != nil {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			require.Equal(t, typedSignatures(test.certified), signatures)
			require.Equal(t, test.verifications, verifier.calls.Load())
		})
	}
}

// countingVerifier verifies a signature whose value is "ok" as of view 3, and counts the signatures it verifies.
type countingVerifier struct {
	calls atomic.Int64
}

func (*countingVerifier) VerifyProposal(types.Proposal) ([]types.RequestInfo, error) { return nil, nil }

func (*countingVerifier) VerifyRequest([]byte) (types.RequestInfo, error) {
	return types.RequestInfo{}, nil
}
func (*countingVerifier) VerifySignature(types.Signature) error                   { return nil }
func (*countingVerifier) VerificationSequence() uint64                            { return 0 }
func (*countingVerifier) RequestsFromProposal(types.Proposal) []types.RequestInfo { return nil }
func (*countingVerifier) AuxiliaryData([]byte) []byte                             { return nil }

func (c *countingVerifier) VerifyConsenterSig(signature types.Signature, _ types.Proposal) (uint64, []byte, error) {
	c.calls.Add(1)
	if bytes.Equal(signature.Value, []byte("ok")) {
		return 3, nil, nil
	}
	return 0, nil, errors.New("bad signature")
}

func TestValidateInFlight(t *testing.T) {
	for _, test := range []struct {
		description      string
		inFlightProposal *protos.Proposal
		sequence         uint64
		valid            bool
	}{
		{
			description: "in flight proposal is not set",
			valid:       true,
		},
		{
			description:      "in flight proposal metadata is nil",
			inFlightProposal: &protos.Proposal{},
		},
		{
			description: "unable to unmarshal in flight proposal metadata",
			inFlightProposal: &protos.Proposal{
				Metadata: []byte{1},
			},
		},
		{
			description: "wrong in flight proposal sequence",
			inFlightProposal: &protos.Proposal{
				Metadata: metadata,
			},
			sequence: 1,
		},
		{
			description: "valid in flight proposal",
			inFlightProposal: &protos.Proposal{
				Metadata: metadata,
			},
			valid: true,
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			err := bft.ValidateInFlight(test.inFlightProposal, test.sequence)
			if test.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestInformViewChanger(t *testing.T) {
	comm := &mocks.CommMock{}
	msgChan := make(chan *protos.Message)
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		msgChan <- args.Get(0).(*protos.Message)
	})
	reqTimer := &mocks.RequestsTimer{}
	reqTimer.On("StopTimers").Once()
	informed := make(chan struct{}, 1)
	reqTimer.On("RestartTimers").Run(func(args mock.Arguments) {
		informed <- struct{}{} // the view changer restarts the timers once it is informed of a new view
	})
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	controller := &mocks.ViewController{}
	expectAbortAndHold(controller)

	vc := &bft.ViewChanger{
		N:             4,
		NodesList:     []uint64{0, 1, 2, 3},
		Comm:          comm,
		RequestsTimer: reqTimer,
		Ticker:        make(chan time.Time),
		Logger:        log,
		Controller:    controller,
		InMsqQSize:    100,
	}

	vc.Start(0)

	info := uint64(2)
	vc.InformNewView(info) // increase the view number
	<-informed             // make sure that inform happened

	vc.StartViewChange(2, true)
	msg := <-msgChan
	require.NotNil(t, msg.GetViewChange())
	require.Equal(t, info+1, msg.GetViewChange().GetNextView()) // view number did change according to info

	vc.Stop()

	reqTimer.AssertNumberOfCalls(t, "StopTimers", 1)
	controller.AssertNumberOfCalls(t, "AbortView", 1)
	reqTimer.AssertCalled(t, "RestartTimers")
}

// TestInformNewViewDoesNotBlock makes sure that informing the view changer of a new view never blocks,
// even when it is not processing the views it was already informed of, and that it ends up in the latest one.
func TestInformNewViewDoesNotBlock(t *testing.T) {
	comm := &mocks.CommMock{}
	msgChan := make(chan *protos.Message)
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		msgChan <- args.Get(0).(*protos.Message)
	})
	reqTimer := &mocks.RequestsTimer{}
	reqTimer.On("StopTimers")
	informed := make(chan struct{}, 1)
	reqTimer.On("RestartTimers").Run(func(args mock.Arguments) {
		informed <- struct{}{} // the view changer restarts the timers once it is informed of a new view
	})
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	controller := &mocks.ViewController{}
	expectAbortAndHold(controller)

	vc := &bft.ViewChanger{
		N:             4,
		NodesList:     []uint64{0, 1, 2, 3},
		Comm:          comm,
		RequestsTimer: reqTimer,
		Ticker:        make(chan time.Time),
		Logger:        basicLog.Sugar(),
		Controller:    controller,
		InMsqQSize:    100,
	}
	// the view changer does not run until the controller started, so it processes none of the views it is informed of
	vc.ControllerStartedWG.Add(1)
	vc.Start(0)

	returned := make(chan struct{})
	go func() {
		defer close(returned)
		for view := uint64(1); view <= 3; view++ {
			vc.InformNewView(view)
		}
	}()
	select {
	case <-returned:
	case <-time.After(3 * time.Second):
		require.Fail(t, "informing the view changer of a new view blocked")
	}

	vc.ControllerStartedWG.Done()
	select {
	case <-informed:
	case <-time.After(3 * time.Second):
		require.Fail(t, "the view changer did not process the views it was informed of")
	}
	vc.StartViewChange(3, true)
	select {
	case msg := <-msgChan:
		require.Equal(t, uint64(4), msg.GetViewChange().GetNextView(), "the view changer is not in the latest view it was informed of")
	case <-time.After(3 * time.Second):
		require.Fail(t, "the view changer did not start a view change")
	}

	vc.Stop()
}

func TestRestoreViewChangeWithControllerAhead(t *testing.T) {
	comm := &mocks.CommMock{}
	broadcastChan := make(chan *protos.Message)
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		m := args.Get(0).(*protos.Message)
		broadcastChan <- m
	}).Once()
	sendChan := make(chan *protos.Message)
	comm.On("SendConsensus", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		m := args.Get(1).(*protos.Message)
		sendChan <- m
	}).Once()
	signer := &mocks.SignerMock{}
	signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	reqTimer := &mocks.RequestsTimer{}
	reqTimer.On("StopTimers")
	controller := &mocks.ViewController{}
	// syncOnStart has already moved the controller to a newer view than the one
	// whose view change is being restored.
	controller.On("AbortViewAndHold", mock.Anything, mock.Anything, mock.Anything).Return(false)
	controller.On("AbortView", mock.Anything, mock.Anything)

	vc := &bft.ViewChanger{
		SelfID:        0,
		N:             4,
		NodesList:     []uint64{0, 1, 2, 3},
		Comm:          comm,
		Signer:        signer,
		Logger:        log,
		RequestsTimer: reqTimer,
		Ticker:        make(chan time.Time),
		InFlight:      &bft.InFlightData{},
		Checkpoint:    &types.Checkpoint{},
		Controller:    controller,
		InMsqQSize:    100,
	}

	restoreChan := make(chan struct{}, 1)
	restoreChan <- struct{}{}
	vc.Restore = restoreChan

	vc.Start(5)

	select {
	case m := <-broadcastChan:
		require.NotNil(t, m.GetViewChange())
	case <-time.After(time.Second):
		require.Fail(t, "the restored view change was not broadcast")
	}

	select {
	case m := <-sendChan:
		require.NotNil(t, m.GetViewData(), "the restored view change ended without sending its view data")
	case <-time.After(time.Second):
		require.Fail(t, "the restored view change ended without sending its view data")
	}

	vc.Stop()
}

func TestRestoreViewChange(t *testing.T) {
	comm := &mocks.CommMock{}
	broadcastChan := make(chan *protos.Message)
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		m := args.Get(0).(*protos.Message)
		broadcastChan <- m
	}).Twice()
	sendChan := make(chan *protos.Message)
	comm.On("SendConsensus", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		m := args.Get(1).(*protos.Message)
		sendChan <- m
	}).Twice()
	signer := &mocks.SignerMock{}
	signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	reqTimer := &mocks.RequestsTimer{}
	reqTimer.On("StopTimers")
	controller := &mocks.ViewController{}
	expectAbortAndHold(controller)

	vc := &bft.ViewChanger{
		SelfID:        0,
		N:             4,
		NodesList:     []uint64{0, 1, 2, 3},
		Comm:          comm,
		Signer:        signer,
		Logger:        log,
		RequestsTimer: reqTimer,
		Ticker:        make(chan time.Time),
		InFlight:      &bft.InFlightData{},
		Checkpoint:    &types.Checkpoint{},
		Controller:    controller,
		InMsqQSize:    100,
	}

	restoreChan := make(chan struct{}, 1)
	restoreChan <- struct{}{}
	vc.Restore = restoreChan

	vc.Start(5)
	m := <-broadcastChan
	require.NotNil(t, m.GetViewChange())
	require.Equal(t, uint64(6), m.GetViewChange().GetNextView())
	m = <-sendChan
	require.NotNil(t, m.GetViewData())

	comm.AssertNumberOfCalls(t, "SendConsensus", 1)
	vc.Stop()
}

// viewDataBySender maps view data messages to the ID of the node that sent them, as expected by CheckInFlight.
func viewDataBySender(messages []*protos.ViewData) map[uint64]*protos.ViewData {
	bySender := make(map[uint64]*protos.ViewData, len(messages))
	for i, msg := range messages {
		bySender[uint64(i)] = msg
	}
	return bySender
}

func TestCheckInFlightNoProposal(t *testing.T) {
	expectedProposal := &protos.Proposal{
		Header:  []byte{0},
		Payload: []byte{1},
		Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
			ViewId:         0,
			LatestSequence: 2, // last decision sequence + 1
		}),
		VerificationSequence: uint64(1),
	}
	for _, test := range []struct {
		description    string
		mutateMessages func([]*protos.ViewData)
	}{
		{
			description: "all without in flight proposal",
			mutateMessages: func(messages []*protos.ViewData) {
				// in flight is already unset
			},
		},
		{
			description: "all with old in flight proposal",
			mutateMessages: func(messages []*protos.ViewData) {
				for _, msg := range messages {
					msg.InFlightProposal = msg.GetLastDecision()
				}
			},
		},
		{
			description: "quorum without in flight proposal",
			mutateMessages: func(messages []*protos.ViewData) {
				// in flight is already unset in all
				messages[0].InFlightProposal = expectedProposal
			},
		},
		{
			description: "quorum with an old in flight proposal",
			mutateMessages: func(messages []*protos.ViewData) {
				for _, msg := range messages {
					msg.InFlightProposal = msg.GetLastDecision() // set all with an old proposal (same as last decision)
				}
				messages[0].InFlightProposal = expectedProposal
			},
		},
		{
			description: "some with no in flight proposal and some with an old one",
			mutateMessages: func(messages []*protos.ViewData) {
				messages[0].InFlightProposal = messages[0].GetLastDecision()
				messages[1].InFlightProposal = messages[1].GetLastDecision()
				messages[2].InFlightProposal = expectedProposal
				messages[3].InFlightProposal = nil
			},
		},
		{
			description: "enough with a different in flight proposal",
			mutateMessages: func(messages []*protos.ViewData) {
				messages[0].InFlightProposal = messages[0].GetLastDecision()
				messages[1].InFlightProposal = nil
				messages[2].InFlightProposal = expectedProposal
				messages[3].InFlightProposal = expectedProposal
			},
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			verifier := &mocks.VerifierMock{}
			verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)
			messages := make([]*protos.ViewData, 0)
			for range 4 {
				messages = append(messages, proto.Clone(vd).(*protos.ViewData))
			}
			test.mutateMessages(messages)
			ok, _, _, err := bft.CheckInFlight(viewDataBySender(messages), 1, 3, 4, verifier)
			require.NoError(t, err)
			require.True(t, ok)
		})
	}
}

func TestCheckInFlightWithProposal(t *testing.T) {
	expectedProposal := &protos.Proposal{
		Header:  []byte{0},
		Payload: []byte{1},
		Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
			ViewId:         0,
			LatestSequence: 2, // last decision sequence + 1
		}),
		VerificationSequence: uint64(1),
	}
	for _, test := range []struct {
		description    string
		mutateMessages func([]*protos.ViewData)
		ok             bool
		no             bool
		proposal       *protos.Proposal
	}{
		{
			description: "all with expected in flight proposal and prepared",
			mutateMessages: func(messages []*protos.ViewData) {
				for _, msg := range messages {
					msg.InFlightProposal = expectedProposal
					msg.InFlightPrepared = true
				}
			},
			ok:       true,
			no:       false,
			proposal: expectedProposal,
		},
		{
			description: "quorum with expected in flight proposal and prepared, other with no in flight",
			mutateMessages: func(messages []*protos.ViewData) {
				for _, msg := range messages {
					msg.InFlightProposal = expectedProposal
					msg.InFlightPrepared = true
				}
				messages[0].InFlightProposal = nil
			},
			ok:       true,
			no:       false,
			proposal: expectedProposal,
		},
		{
			description: "quorum with expected in flight proposal and prepared, other with old in flight",
			mutateMessages: func(messages []*protos.ViewData) {
				for _, msg := range messages {
					msg.InFlightProposal = expectedProposal
					msg.InFlightPrepared = true
				}
				messages[0].InFlightProposal = messages[0].GetLastDecision()
			},
			ok:       true,
			no:       false,
			proposal: expectedProposal,
		},
		{
			description: "quorum with expected in flight proposal and prepared, other with different in flight",
			mutateMessages: func(messages []*protos.ViewData) {
				for _, msg := range messages {
					msg.InFlightProposal = expectedProposal
					msg.InFlightPrepared = true
				}
				different := proto.Clone(expectedProposal).(*protos.Proposal)
				different.Payload = []byte{5}
				messages[0].InFlightProposal = different
			},
			ok:       true,
			no:       false,
			proposal: expectedProposal,
		},
		{
			description: "all with expected in flight proposal, only one is prepared, other with different in flight",
			mutateMessages: func(messages []*protos.ViewData) {
				for _, msg := range messages {
					msg.InFlightProposal = expectedProposal
				}
				different := proto.Clone(expectedProposal).(*protos.Proposal)
				different.Header = []byte{5}
				messages[0].InFlightProposal = different
				messages[3].InFlightPrepared = true
			},
			ok:       true,
			no:       false,
			proposal: expectedProposal,
		},
		{
			description: "all with expected in flight proposal, no one is prepared",
			mutateMessages: func(messages []*protos.ViewData) {
				for _, msg := range messages {
					msg.InFlightProposal = expectedProposal
					msg.InFlightPrepared = false
				}
			},
			ok:       true,
			no:       true,
			proposal: nil,
		},
		{
			description: "all with in flight proposal and prepared, but no quorum on any proposal",
			mutateMessages: func(messages []*protos.ViewData) {
				for _, msg := range messages {
					msg.InFlightProposal = expectedProposal
					msg.InFlightPrepared = true
				}
				different := proto.Clone(expectedProposal).(*protos.Proposal)
				different.VerificationSequence = 10
				messages[2].InFlightProposal = different
				messages[3].InFlightProposal = different
			},
			ok:       false,
			no:       false,
			proposal: nil,
		},
		{
			description: "not enough preprepared for quorum on in flight proposal",
			mutateMessages: func(messages []*protos.ViewData) {
				messages[2].InFlightProposal = expectedProposal
				messages[2].InFlightPrepared = true
			},
			ok:       true,
			no:       true,
			proposal: nil,
		},
		{
			description: "not enough for any in flight proposal, and also not enough for no proposal",
			mutateMessages: func(messages []*protos.ViewData) {
				messages[2].InFlightProposal = expectedProposal
				messages[2].InFlightPrepared = true
				different := proto.Clone(expectedProposal).(*protos.Proposal)
				different.Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{
					ViewId:         1,
					LatestSequence: 2, // last decision sequence + 1
				})
				messages[3].InFlightProposal = different
				messages[3].InFlightPrepared = true
				different2 := proto.Clone(expectedProposal).(*protos.Proposal)
				different2.VerificationSequence = 5
				messages[1].InFlightProposal = different2
				messages[1].InFlightPrepared = true
			},
			ok:       false,
			no:       false,
			proposal: nil,
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			verifier := &mocks.VerifierMock{}
			verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)
			messages := make([]*protos.ViewData, 0)
			for range 4 {
				messages = append(messages, proto.Clone(vd).(*protos.ViewData))
			}
			test.mutateMessages(messages)
			ok, no, proposal, err := bft.CheckInFlight(viewDataBySender(messages), 1, 3, 4, verifier)
			require.NoError(t, err)
			require.Equal(t, test.ok, ok)
			require.Equal(t, test.no, no)
			require.Equal(t, test.proposal, proposal)
		})
	}
}

// TestCarryInFlight makes sure that a new view with an in flight proposal that may have been decided carries it into
// the new view, with its bytes unchanged, instead of committing it in the view it was proposed in. The node writes no
// new view record, since the pre-prepare that the new view saves for the carried proposal is the record. If the node
// decides the proposal while it stops its view, it still carries it, to vote for it, and if it decides another proposal
// there, it doesn't change the view.
func TestCarryInFlight(t *testing.T) {
	for _, decidedOnAbort := range []string{"nothing", "the in flight proposal", "another proposal"} {
		t.Run("decided while the view stops: "+decidedOnAbort, func(t *testing.T) {
			testCarryInFlight(t, decidedOnAbort)
		})
	}
}

func testCarryInFlight(t *testing.T, decidedOnAbort string) {
	comm := &mocks.CommMock{}
	msgChan := make(chan *protos.Message)
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		m := args.Get(0).(*protos.Message)
		msgChan <- m
	})
	signer := &mocks.SignerMock{}
	signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
	verifier := &mocks.VerifierMock{}
	verifier.On("VerifySignature", mock.Anything).Return(nil)
	verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)
	checkpoint := types.Checkpoint{}
	checkpoint.Set(lastDecision, lastDecisionSignatures)
	viewData := preparedInFlightViewData()
	carried := proposalFromViewData(viewData)
	// The view is stopped when the view change starts, and again when the node acts on the new view message, with the
	// proposal it carries, so that a view the controller runs with another one isn't stopped.
	decided := map[string]*types.Proposal{
		"the in flight proposal": &carried,
		"another proposal":       {Payload: []byte{9}, Header: carried.Header, Metadata: carried.Metadata, VerificationSequence: 1},
	}[decidedOnAbort]
	var abortedFor []*types.Proposal
	controller, viewChangedChan := newRecordingViewController(func(carriedArg *types.Proposal) {
		if abortedFor = append(abortedFor, carriedArg); len(abortedFor) == 2 && decided != nil {
			checkpoint.Set(*decided, lastDecisionSignatures)
		}
	})
	reqTimer := &mocks.RequestsTimer{}
	reqTimer.On("StopTimers")
	reqTimer.On("RestartTimers")
	app := &mocks.ApplicationMock{}

	state := &bft.StateRecorder{}
	vc := &bft.ViewChanger{
		SelfID:        1,
		N:             4,
		NodesList:     []uint64{0, 1, 2, 3},
		Comm:          comm,
		Logger:        zap.NewNop().Sugar(),
		Verifier:      verifier,
		Controller:    controller,
		Signer:        signer,
		RequestsTimer: reqTimer,
		Ticker:        make(chan time.Time),
		InFlight:      &bft.InFlightData{},
		Checkpoint:    &checkpoint,
		State:         state,
		InMsqQSize:    int(types.DefaultConfig.IncomingMessageBufferSize),
		Application:   app,
	}

	vc.Start(0)

	vc.HandleMessage(2, viewChangeMsg)
	vc.HandleMessage(3, viewChangeMsg)
	m := <-msgChan
	require.NotNil(t, m.GetViewChange())

	msg := proto.Clone(viewDataMsg1).(*protos.Message)
	msg.GetViewData().RawViewData = bft.MarshalOrPanic(viewData)

	vc.HandleMessage(0, msg)
	msg2 := proto.Clone(msg).(*protos.Message)
	msg2.GetViewData().Signer = 2
	vc.HandleMessage(2, msg2)
	m = <-msgChan
	require.NotNil(t, m.GetNewView())

	switch decidedOnAbort {
	case "nothing":
		require.Equal(t, viewChanged{view: 1, seq: 2, carried: &carried}, waitForViewChanged(t, viewChangedChan))
	case "the in flight proposal":
		// it carries it all the same, to vote for it
		require.Equal(t, viewChanged{view: 1, seq: 2, carried: &carried}, waitForViewChanged(t, viewChangedChan))
	}

	vc.Stop()

	if decidedOnAbort == "another proposal" {
		require.Empty(t, viewChangedChan, "the node changed the view though it decided another proposal")
		controller.AssertNumberOfCalls(t, "ReleaseViewWrite", 2) // once for its view data, once for this
	}

	app.AssertNotCalled(t, "Deliver", mock.Anything, mock.Anything)
	require.Equal(t, []*types.Proposal{nil, &carried}, abortedFor)
	require.NotNil(t, state.SavedMessages[0].GetViewChange())
	require.Len(t, state.SavedMessages, 1, "the node wrote a new view record")
	require.NotContains(t, state.TruncateTo, true)
}

// TestAlreadyDecidedInFlightProposal makes sure that a node that already decided the in flight proposal carries it into
// the new view all the same, to vote for it there, and that a node that decided later ones too doesn't: it writes the
// new view record and starts the new view after its last decision.
func TestAlreadyDecidedInFlightProposal(t *testing.T) {
	for _, lastDecision := range []uint64{2, 3} { // the in flight proposal is at sequence 2
		t.Run(fmt.Sprintf("last decision at %d", lastDecision), func(t *testing.T) {
			verifier := &mocks.VerifierMock{}
			verifier.On("VerifySignature", mock.Anything).Return(nil)
			verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)

			vc, app, _ := newViewChangerWithInFlight(t, verifier) // its last decision is the in flight proposal
			if lastDecision > 2 {
				vc.Checkpoint.Set(types.Proposal{
					Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{LatestSequence: lastDecision, ViewId: 0}),
				}, lastDecisionSignatures)
			}
			controller, viewChangedChan := newRecordingViewController(nil)
			vc.Controller = controller
			state := &bft.StateRecorder{}
			vc.State = state

			restoreViewChange(t, vc, 1)
			defer vc.Stop()

			raw := bft.MarshalOrPanic(preparedInFlightViewData())
			vc.HandleMessage(1, &protos.Message{
				Content: &protos.Message_NewView{
					NewView: &protos.NewView{
						SignedViewData: []*protos.SignedViewData{
							{RawViewData: raw, Signer: 0},
							{RawViewData: raw, Signer: 1},
							{RawViewData: raw, Signer: 2},
						},
					},
				},
			})

			changed := waitForViewChanged(t, viewChangedChan)
			app.AssertNotCalled(t, "Deliver", mock.Anything, mock.Anything)
			if lastDecision == 2 {
				inFlight := proposalFromViewData(preparedInFlightViewData())
				require.Equal(t, viewChanged{view: 1, seq: 2, carried: &inFlight}, changed)
				for _, saved := range state.SavedMessages {
					require.Nil(t, saved.GetNewView(), "the node wrote a new view record")
				}
				return
			}
			require.Equal(t, viewChanged{view: 1, seq: lastDecision + 1}, changed)
			require.NotNil(t, state.SavedMessages[len(state.SavedMessages)-1].GetNewView(), "the node writes the new view record")
		})
	}
}

func waitForViewChanged(t *testing.T, viewChangedChan <-chan viewChanged) viewChanged {
	t.Helper()
	select {
	case changed := <-viewChangedChan:
		return changed
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the node did not change the view")
		return viewChanged{}
	}
}

// viewChanged is what the view changer told the controller when the view changed.
type viewChanged struct {
	view, seq uint64
	carried   *types.Proposal
}

// newRecordingViewController returns a controller that reports the view change it is told about, and calls onAbort, if
// it is set, with the carried proposal when the view changer stops the view.
func newRecordingViewController(onAbort func(carried *types.Proposal)) (*mocks.ViewController, chan viewChanged) {
	viewChangedChan := make(chan viewChanged, 1)
	controller := &mocks.ViewController{}
	if onAbort != nil {
		controller.On("AbortViewAndHold", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
			onAbort(args.Get(1).(*types.Proposal))
		}).Return(true)
	}
	controller.On("ViewChanged", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		viewChangedChan <- viewChanged{args.Get(0).(uint64), args.Get(1).(uint64), args.Get(2).(*types.Proposal)}
	}).Return(nil).Once()
	expectAbortAndHold(controller)
	return controller, viewChangedChan
}

// proposalFromViewData returns the in flight proposal of the given view data.
func proposalFromViewData(viewData *protos.ViewData) types.Proposal {
	return types.Proposal{
		Header:               viewData.GetInFlightProposal().GetHeader(),
		Payload:              viewData.GetInFlightProposal().GetPayload(),
		Metadata:             viewData.GetInFlightProposal().GetMetadata(),
		VerificationSequence: int64(viewData.GetInFlightProposal().GetVerificationSequence()),
	}
}

// histogramsRecorder is a metrics provider that records the values observed by its histograms.
type histogramsRecorder struct {
	disabled.Provider
	lock   sync.Mutex
	values map[string][]float64
}

func (p *histogramsRecorder) NewHistogram(opts metrics.HistogramOpts) metrics.Histogram {
	return &recordedHistogram{recorder: p, name: opts.Name}
}

func (p *histogramsRecorder) observed(name string) []float64 {
	p.lock.Lock()
	defer p.lock.Unlock()
	return slices.Clone(p.values[name])
}

type recordedHistogram struct {
	recorder *histogramsRecorder
	name     string
}

func (h *recordedHistogram) With(...string) metrics.Histogram {
	return h
}

func (h *recordedHistogram) Observe(value float64) {
	h.recorder.lock.Lock()
	defer h.recorder.lock.Unlock()
	if h.recorder.values == nil {
		h.recorder.values = make(map[string][]float64)
	}
	h.recorder.values[h.name] = append(h.recorder.values[h.name], value)
}

func TestCommitWhileHavingInFlight(t *testing.T) {
	comm := &mocks.CommMock{}
	msgChan := make(chan *protos.Message, 1)
	comm.On("BroadcastConsensus", mock.Anything).Run(func(args mock.Arguments) {
		m := args.Get(0).(*protos.Message)
		msgChan <- m
	})

	var reasonAboutInFlightLowerThanLatestDecision sync.WaitGroup
	reasonAboutInFlightLowerThanLatestDecision.Add(1)

	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
		if strings.Contains(entry.Message, "Node 1's in flight proposal is for sequence 1 while its last decision is for sequence 2, so it isn't in flight") {
			reasonAboutInFlightLowerThanLatestDecision.Done()
		}
		return nil
	})).Sugar()

	signer := &mocks.SignerMock{}
	signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
	signWG := sync.WaitGroup{}
	signer.On("SignProposal", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		signWG.Done()
	}).Return(&types.Signature{
		ID:    1,
		Value: []byte{4},
	})
	verifier := &mocks.VerifierMock{}
	verifier.On("VerifySignature", mock.Anything).Return(nil)
	verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)
	verifier.On("RequestsFromProposal", mock.Anything).Return(nil)
	controller := &mocks.ViewController{}
	controller.On("ViewChanged", mock.Anything, mock.Anything, mock.Anything)
	expectAbortAndHold(controller)
	reqTimer := &mocks.RequestsTimer{}
	reqTimer.On("StopTimers")
	reqTimer.On("RestartTimers")
	checkpoint := types.Checkpoint{}
	checkpoint.Set(lastDecision, lastDecisionSignatures)
	app := &mocks.ApplicationMock{}
	appChan := make(chan types.Proposal, 1)
	app.On("Deliver", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		prop := args.Get(0).(types.Proposal)
		sign := args.Get(1).([]types.Signature)
		checkpoint.Set(prop, sign)
		appChan <- prop
	}).Return(types.Reconfig{InLatestDecision: false})
	pruner := &mocks.Pruner{}
	pruner.On("MaybePruneRevokedRequests")

	sched := make(chan time.Time)
	vc := &bft.ViewChanger{
		SelfID:        1,
		N:             4,
		NodesList:     []uint64{0, 1, 2, 3},
		Comm:          comm,
		Logger:        log,
		Verifier:      verifier,
		Controller:    controller,
		Signer:        signer,
		RequestsTimer: reqTimer,
		Ticker:        sched,
		InFlight:      &bft.InFlightData{},
		Checkpoint:    &checkpoint,
		State:         &bft.StateRecorder{},
		InMsqQSize:    int(types.DefaultConfig.IncomingMessageBufferSize),
		Application:   app,
		Pruner:        pruner,
	}

	vc.InFlight.StoreProposal(types.Proposal{
		Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
			LatestSequence: 1,
		}),
	})

	defer vc.Stop()
	vc.Start(0)

	vc.HandleMessage(2, viewChangeMsg)
	vc.HandleMessage(3, viewChangeMsg)
	m := <-msgChan
	require.NotNil(t, m.GetViewChange())

	viewData := proto.Clone(vd).(*protos.ViewData)
	viewData.LastDecision.Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{
		LatestSequence: 2,
	})

	msg := proto.Clone(viewDataMsg1).(*protos.Message)
	msg.GetViewData().RawViewData = bft.MarshalOrPanic(viewData)

	signWG.Add(1)

	vc.HandleMessage(0, msg)

	// Wait for committing the block
	commit := <-appChan
	require.Equal(t, viewData.GetLastDecision().GetMetadata(), commit.Metadata)

	// Get the second view data message, this time our latest decision is higher by 1

	msg2 := proto.Clone(msg).(*protos.Message)
	msg2.GetViewData().Signer = 2
	vc.HandleMessage(2, msg2)

	reasonAboutInFlightLowerThanLatestDecision.Wait()
}

func TestDontCommitInFlight(t *testing.T) {
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	verifier := &mocks.VerifierMock{}
	verifier.On("VerifySignature", mock.Anything).Return(nil)
	verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)
	controller := &mocks.ViewController{}
	viewNumChan := make(chan uint64)
	seqNumChan := make(chan uint64)
	controller.On("ViewChanged", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		num := args.Get(0).(uint64)
		viewNumChan <- num
		num = args.Get(1).(uint64)
		seqNumChan <- num
	}).Return(nil).Once()
	expectAbortAndHold(controller)
	reqTimer := &mocks.RequestsTimer{}
	reqTimer.On("RestartTimers")
	app := &mocks.ApplicationMock{}
	app.On("Deliver", mock.Anything, mock.Anything)
	state := &mocks.State{}
	state.On("Save", mock.Anything, false).Return(nil)

	vc := &bft.ViewChanger{
		SelfID:        3,
		N:             4,
		NodesList:     []uint64{0, 1, 2, 3},
		Logger:        log,
		Verifier:      verifier,
		Controller:    controller,
		Ticker:        make(chan time.Time),
		RequestsTimer: reqTimer,
		Application:   app,
		State:         state,
	}

	inFlightProposal := types.Proposal{
		Payload: []byte{1},
		Header:  []byte{2},
		Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
			LatestSequence: 2,
			ViewId:         0,
		}),
		VerificationSequence: 1,
	}

	viewData := proto.Clone(vd).(*protos.ViewData)
	viewData.InFlightProposal = &protos.Proposal{
		Payload:              inFlightProposal.Payload,
		Header:               inFlightProposal.Header,
		Metadata:             inFlightProposal.Metadata,
		VerificationSequence: uint64(inFlightProposal.VerificationSequence),
	}
	viewData.InFlightPrepared = true

	vdBytes := bft.MarshalOrPanic(viewData)

	signed := make([]*protos.SignedViewData, 0)
	for len(signed) < 3 { // quorum = 3
		msg := &protos.Message{
			Content: &protos.Message_ViewData{
				ViewData: &protos.SignedViewData{
					RawViewData: vdBytes,
					Signer:      uint64(len(signed)),
					Signature:   nil,
				},
			},
		}
		signed = append(signed, msg.GetViewData())
	}

	msg := &protos.Message{
		Content: &protos.Message_NewView{
			NewView: &protos.NewView{
				SignedViewData: signed,
			},
		},
	}

	checkpoint := types.Checkpoint{}
	checkpoint.Set(inFlightProposal, lastDecisionSignatures)
	vc.Checkpoint = &checkpoint

	restoreViewChange(t, vc, 1)

	vc.HandleMessage(1, msg)

	// the node already decided the in flight proposal, so it doesn't deliver it, but it carries it into view 1 at its
	// sequence, to vote for it there
	num := <-viewNumChan
	require.Equal(t, uint64(1), num)
	num = <-seqNumChan
	require.Equal(t, uint64(2), num)

	vc.Stop()

	app.AssertNotCalled(t, "Deliver")
}

// newViewChangerWithInFlight returns a view changer that has an in flight proposal on sequence 2,
// which is the state a node is in after it delivered the decision on sequence 1.
func newViewChangerWithInFlight(t *testing.T, verifier api.Verifier) (*bft.ViewChanger, *mocks.ApplicationMock, chan uint64) {
	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()
	viewChangedChan := make(chan uint64, 1)
	controller := &mocks.ViewController{}
	controller.On("ViewChanged", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		viewChangedChan <- args.Get(0).(uint64)
	}).Return(nil).Maybe()
	expectAbortAndHold(controller)
	reqTimer := &mocks.RequestsTimer{}
	reqTimer.On("RestartTimers")
	app := &mocks.ApplicationMock{}
	app.On("Deliver", mock.Anything, mock.Anything)
	state := &mocks.State{}
	state.On("Save", mock.Anything, false).Return(nil)

	vc := &bft.ViewChanger{
		SelfID:        3,
		N:             4,
		NodesList:     []uint64{0, 1, 2, 3},
		Logger:        log,
		Verifier:      verifier,
		Controller:    controller,
		Ticker:        make(chan time.Time),
		RequestsTimer: reqTimer,
		Application:   app,
		State:         state,
	}

	inFlightProposal := types.Proposal{
		Payload: []byte{1},
		Header:  []byte{2},
		Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
			LatestSequence: 2,
			ViewId:         0,
		}),
		VerificationSequence: 1,
	}
	checkpoint := types.Checkpoint{}
	checkpoint.Set(inFlightProposal, lastDecisionSignatures)
	vc.Checkpoint = &checkpoint

	return vc, app, viewChangedChan
}

// preparedInFlightViewData returns view data that claims the in flight proposal of the node was prepared.
func preparedInFlightViewData() *protos.ViewData {
	viewData := proto.Clone(vd).(*protos.ViewData)
	viewData.InFlightProposal = &protos.Proposal{
		Payload:              []byte{1},
		Header:               []byte{2},
		Metadata:             bft.MarshalOrPanic(&protos.ViewMetadata{LatestSequence: 2, ViewId: 0}),
		VerificationSequence: uint64(1),
	}
	viewData.InFlightPrepared = true
	return viewData
}

// TestNewViewWithForgedQuorum makes sure that a faulty leader cannot make this node carry an in flight
// proposal that was never prepared, neither by repeating the view data of a single node, nor by putting
// another node's ID on it.
func TestNewViewWithForgedQuorum(t *testing.T) {
	for _, test := range []struct {
		description string
		expectedLog string
		signed      func(prepared []byte) []*protos.SignedViewData
		mutate      func(verifier *mocks.VerifierMock)
	}{
		{
			description: "the same node is included twice",
			expectedLog: "is included more than once",
			signed: func(prepared []byte) []*protos.SignedViewData {
				return []*protos.SignedViewData{
					{RawViewData: prepared, Signer: 1},
					{RawViewData: prepared, Signer: 1},
					{RawViewData: bft.MarshalOrPanic(vd), Signer: 2},
					{RawViewData: bft.MarshalOrPanic(vd), Signer: 3},
				}
			},
		},
		{
			description: "the view data of a single node is signed by other nodes",
			signed: func(prepared []byte) []*protos.SignedViewData {
				return []*protos.SignedViewData{
					{RawViewData: prepared, Signer: 1},
					{RawViewData: prepared, Signer: 0, Signature: []byte("garbage")},
					{RawViewData: bft.MarshalOrPanic(vd), Signer: 2},
					{RawViewData: bft.MarshalOrPanic(vd), Signer: 3},
				}
			},
			mutate: func(verifier *mocks.VerifierMock) {
				verifier.On("VerifySignature", mock.MatchedBy(func(s types.Signature) bool {
					return s.ID == 0
				})).Return(errors.New("forged"))
			},
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			verifier := &mocks.VerifierMock{}
			if test.mutate != nil {
				test.mutate(verifier)
			}

			// the generic expectation is registered last, so that the more specific ones take precedence
			verifier.On("VerifySignature", mock.Anything).Return(nil)
			verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)

			signed := test.signed(bft.MarshalOrPanic(preparedInFlightViewData()))

			vc, app, viewChangedChan := newViewChangerWithInFlight(t, verifier)
			logged := make(chan struct{}, 1)
			baseLogger := vc.Logger.(*zap.SugaredLogger).Desugar()
			vc.Logger = baseLogger.WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
				if strings.Contains(entry.Message, test.expectedLog) {
					select {
					case logged <- struct{}{}:
					default:
					}
				}
				return nil
			})).Sugar()

			restoreViewChange(t, vc, 1)

			vc.HandleMessage(1, &protos.Message{
				Content: &protos.Message_NewView{
					NewView: &protos.NewView{
						SignedViewData: signed,
					},
				},
			})

			select {
			case <-viewChangedChan:
				require.Fail(t, "the view was changed although a single node reported the in flight proposal as prepared")
			case <-time.After(100 * time.Millisecond):
			}

			if test.expectedLog != "" {
				select {
				case <-logged:
				case <-time.After(3 * time.Second):
					require.Fail(t, "the faulty leader was not reported", test.expectedLog)
				}
			}

			vc.Stop()

			app.AssertNotCalled(t, "Deliver")
		})
	}
}

// TestNewViewWithoutQuorumSyncs makes sure that when there is no quorum of view data messages this node
// is able to authenticate within a new view message, it syncs instead of deciding on the in flight
// proposal, and that it syncs at most once per view.
func TestNewViewWithoutQuorumSyncs(t *testing.T) {
	for _, test := range []struct {
		description string
		// a signature this node cannot verify stands for a node that this node has no matching
		// configuration for, for example when the decision it is ahead by was a reconfiguration
		mutate   func(verifier *mocks.VerifierMock)
		signed   []*protos.SignedViewData
		expected string
	}{
		{
			description: "not enough view data",
			signed: []*protos.SignedViewData{
				{RawViewData: bft.MarshalOrPanic(vd), Signer: 0},
			},
			expected: "did not contain a quorum of view data",
		},
		{
			description: "a quorum of view data this node cannot verify",
			mutate: func(verifier *mocks.VerifierMock) {
				verifier.On("VerifySignature", mock.Anything).Return(errors.New("unknown signer"))
			},
			signed: []*protos.SignedViewData{
				{RawViewData: bft.MarshalOrPanic(vd), Signer: 0},
				{RawViewData: bft.MarshalOrPanic(vd), Signer: 1},
				{RawViewData: bft.MarshalOrPanic(vd), Signer: 2},
			},
			expected: "could not verify the view data of a quorum of nodes",
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			verifier := &mocks.VerifierMock{}
			if test.mutate != nil {
				test.mutate(verifier)
			}
			// the generic expectation is registered last, so that the more specific ones take precedence
			verifier.On("VerifySignature", mock.Anything).Return(nil)
			verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)

			vc, app, viewChangedChan := newViewChangerWithInFlight(t, verifier)

			var syncCount atomic.Int32
			synchronizer := &mocks.Synchronizer{}
			synchronizer.On("Sync").Run(func(args mock.Arguments) {
				syncCount.Add(1)
			}).Return()
			vc.Synchronizer = synchronizer

			restoreViewChange(t, vc, 1)

			msg := &protos.Message{
				Content: &protos.Message_NewView{
					NewView: &protos.NewView{
						SignedViewData: test.signed,
					},
				},
			}

			vc.HandleMessage(1, msg)
			vc.HandleMessage(1, msg) // the leader may resend the new view, the node should not sync again

			require.Eventually(t, func() bool {
				return syncCount.Load() == 1
			}, 3*time.Second, 10*time.Millisecond, "the node did not sync, although it "+test.expected)

			time.Sleep(100 * time.Millisecond)
			require.Equal(t, int32(1), syncCount.Load(), "the node synced more than once for the same view")

			select {
			case <-viewChangedChan:
				require.Fail(t, "the view was changed although the new view message "+test.expected)
			case <-time.After(100 * time.Millisecond):
			}

			vc.Stop()

			app.AssertNotCalled(t, "Deliver")
		})
	}
}

// TestNoOtherNewViewAfterTheInFlightProposalIsRefused makes sure that a node that acts on a new view message with an
// in flight proposal doesn't act on another new view message for the same view, even when it can't carry the in
// flight proposal, since it decided another proposal at its sequence.
func TestNoOtherNewViewAfterTheInFlightProposalIsRefused(t *testing.T) {
	verifier := &mocks.VerifierMock{}
	verifier.On("VerifySignature", mock.Anything).Return(nil)
	verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)

	vc, app, viewChangedChan := newViewChangerWithInFlight(t, verifier)
	ticker := make(chan time.Time)
	vc.Ticker = ticker
	vc.ResendTimeout = time.Minute
	vc.ViewChangeTimeout = time.Minute
	var refused atomic.Bool
	baseLogger := vc.Logger.(*zap.SugaredLogger).Desugar()
	vc.Logger = baseLogger.WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
		if strings.Contains(entry.Message, "decided another proposal at the sequence of the in flight proposal") {
			refused.Store(true)
		}
		return nil
	})).Sugar()
	// the node already decided another proposal at the sequence of the in flight proposal, so it can't carry it
	vc.Checkpoint.Set(types.Proposal{
		Payload:              []byte{9},
		Header:               []byte{2},
		Metadata:             bft.MarshalOrPanic(&protos.ViewMetadata{LatestSequence: 2, ViewId: 0}),
		VerificationSequence: 1,
	}, lastDecisionSignatures)

	restoreViewChange(t, vc, 1)
	defer vc.Stop()

	newView := func(viewData *protos.ViewData) *protos.Message {
		raw := bft.MarshalOrPanic(viewData)
		return &protos.Message{
			Content: &protos.Message_NewView{
				NewView: &protos.NewView{
					SignedViewData: []*protos.SignedViewData{
						{RawViewData: raw, Signer: 0},
						{RawViewData: raw, Signer: 1},
						{RawViewData: raw, Signer: 2},
					},
				},
			},
		}
	}
	// The view changer has no queue, so it takes a message right away, and it takes the tick only once it is done
	// with it. The tick changes nothing, since no view change is in progress.
	handle := func(m *protos.Message) {
		vc.HandleMessage(1, m)
		ticker <- time.Now()
	}

	handle(newView(preparedInFlightViewData())) // the in flight proposal is to be carried
	require.True(t, refused.Load(), "the node did not refuse the in flight proposal")

	handle(newView(proto.Clone(vd).(*protos.ViewData))) // nothing is in flight, so the leader would propose anew
	require.Empty(t, viewChangedChan, "the node acted on a second new view message for the view")
	app.AssertNotCalled(t, "Deliver")
}

// restoreViewChange starts the view changer the way a node that restarts in the middle of a view change does:
// it starts in the view before the given one, and restores the view change to the given view, where it sends its
// view data again and waits for a new view message. It returns once the view data was sent.
func restoreViewChange(t *testing.T, vc *bft.ViewChanger, view uint64) {
	t.Helper()

	// the restore ends with sending the view data, or keeping it if the node is the new leader
	sent := make(chan struct{})
	var once sync.Once
	baseLogger := vc.Logger.(*zap.SugaredLogger).Desugar()
	vc.Logger = baseLogger.WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
		if strings.Contains(entry.Message, fmt.Sprintf("sent view data msg, with next view %d,", view)) {
			once.Do(func() { close(sent) })
		}
		return nil
	})).Sugar()

	// what the restore uses, in case the test doesn't set it up
	if vc.Comm == nil {
		comm := &mocks.CommMock{}
		comm.On("BroadcastConsensus", mock.Anything)
		comm.On("SendConsensus", mock.Anything, mock.Anything)
		vc.Comm = comm
	}
	if vc.Signer == nil {
		signer := &mocks.SignerMock{}
		signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
		vc.Signer = signer
	}
	if vc.InFlight == nil {
		vc.InFlight = &bft.InFlightData{}
	}
	if vc.RequestsTimer == nil {
		vc.RequestsTimer = &mocks.RequestsTimer{}
	}
	if timer, ok := vc.RequestsTimer.(*mocks.RequestsTimer); ok {
		timer.On("StopTimers")
	}
	if vc.Controller == nil {
		vc.Controller = &mocks.ViewController{}
	}
	if controller, ok := vc.Controller.(*mocks.ViewController); ok {
		expectAbortAndHold(controller)
	}

	vc.Restore = make(chan struct{}, 1)
	vc.Restore <- struct{}{}
	vc.Start(view - 1)

	select {
	case <-sent:
	case <-time.After(time.Minute):
		require.Fail(t, "the view changer did not restore the view change")
	}
}

// newViewMsgFor returns a new view message with the given view data from a quorum of the 4 nodes.
func newViewMsgFor(viewData *protos.ViewData) *protos.Message {
	raw := bft.MarshalOrPanic(viewData)
	return &protos.Message{
		Content: &protos.Message_NewView{
			NewView: &protos.NewView{
				SignedViewData: []*protos.SignedViewData{
					{RawViewData: raw, Signer: 0},
					{RawViewData: raw, Signer: 1},
					{RawViewData: raw, Signer: 2},
				},
			},
		},
	}
}

// TestStartViewIsEntered makes sure that a node acts on no new view message for the view it starts in,
// since it already entered that view, and that a node that restores a view change still acts on the new view
// message for the next view.
func TestStartViewIsEntered(t *testing.T) {
	for _, test := range []struct {
		description string
		restore     bool
	}{
		{description: "a new view message for the start view is ignored", restore: false},
		{description: "a restored view change acts on the new view message for the next view", restore: true},
	} {
		t.Run(test.description, func(t *testing.T) {
			verifier := &mocks.VerifierMock{}
			verifier.On("VerifySignature", mock.Anything).Return(nil)
			verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)

			vc, app, viewChangedChan := newViewChangerWithInFlight(t, verifier)
			ticker := make(chan time.Time)
			vc.Ticker = ticker
			vc.ResendTimeout = time.Minute
			vc.ViewChangeTimeout = time.Minute

			startView := uint64(1)
			sentViewData := make(chan struct{}, 1)
			if test.restore {
				// the node restores the view change from view 0 to view 1, so it sends its view data again
				startView = 0
				vc.Restore = make(chan struct{}, 1)
				vc.Restore <- struct{}{}
				comm := &mocks.CommMock{}
				comm.On("BroadcastConsensus", mock.Anything)
				comm.On("SendConsensus", uint64(1), mock.Anything).Run(func(mock.Arguments) {
					sentViewData <- struct{}{}
				})
				vc.Comm = comm
				signer := &mocks.SignerMock{}
				signer.On("Sign", mock.Anything).Return([]byte{1, 2, 3})
				vc.Signer = signer
				vc.InFlight = &bft.InFlightData{}
				vc.RequestsTimer.(*mocks.RequestsTimer).On("StopTimers")
			}

			vc.Start(startView)
			defer vc.Stop()

			if test.restore {
				select {
				case <-sentViewData:
				case <-time.After(time.Minute):
					require.Fail(t, "the node did not restore the view change")
				}
			}

			// The view changer has no queue, so it takes the message right away, and it takes the tick only once
			// it is done with it. The tick changes nothing, since no timeout has passed.
			vc.HandleMessage(1, newViewMsgFor(proto.Clone(vd).(*protos.ViewData)))
			ticker <- time.Now()

			if test.restore {
				require.Len(t, viewChangedChan, 1, "the node did not act on the new view message for the next view")
				require.Equal(t, uint64(1), <-viewChangedChan)
			} else {
				require.Empty(t, viewChangedChan, "the node acted on a new view message for the view it started in")
			}
			app.AssertNotCalled(t, "Deliver")
		})
	}
}

// TestNewViewOfCurrentViewIsIgnored makes sure that once a node accepted a new view message,
// another new view message for the same view does not install the view again.
func TestNewViewOfCurrentViewIsIgnored(t *testing.T) {
	for _, test := range []struct {
		description string
		viewData    func() *protos.ViewData
	}{
		{
			description: "without an in flight proposal",
			viewData: func() *protos.ViewData {
				return proto.Clone(vd).(*protos.ViewData)
			},
		},
		{
			// the node already decided the in flight proposal, and then decides the next sequence
			// before it gets the new view message again
			description: "with an in flight proposal",
			viewData:    preparedInFlightViewData,
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			verifier := &mocks.VerifierMock{}
			verifier.On("VerifySignature", mock.Anything).Return(nil)
			verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)

			vc, app, viewChangedChan := newViewChangerWithInFlight(t, verifier)
			panicked := make(chan string, 1)
			baseLogger := vc.Logger.(*zap.SugaredLogger).Desugar()
			vc.Logger = baseLogger.WithOptions(zap.WithPanicHook(zapcore.WriteThenGoexit), zap.Hooks(func(entry zapcore.Entry) error {
				if entry.Level == zapcore.PanicLevel {
					select {
					case panicked <- entry.Message:
					default:
					}
				}
				return nil
			})).Sugar()

			restoreViewChange(t, vc, 1)

			raw := bft.MarshalOrPanic(test.viewData())
			msg := &protos.Message{
				Content: &protos.Message_NewView{
					NewView: &protos.NewView{
						SignedViewData: []*protos.SignedViewData{
							{RawViewData: raw, Signer: 0},
							{RawViewData: raw, Signer: 1},
							{RawViewData: raw, Signer: 2},
						},
					},
				},
			}

			vc.HandleMessage(1, msg)
			select {
			case view := <-viewChangedChan:
				require.Equal(t, uint64(1), view)
			case <-time.After(3 * time.Second):
				require.Fail(t, "the view was not changed by the new view message")
			}

			// the node makes progress in the new view
			vc.Checkpoint.Set(types.Proposal{
				Payload: []byte{3},
				Header:  []byte{4},
				Metadata: bft.MarshalOrPanic(&protos.ViewMetadata{
					LatestSequence: 3,
					ViewId:         1,
				}),
				VerificationSequence: 1,
			}, lastDecisionSignatures)

			vc.HandleMessage(1, msg)
			select {
			case <-viewChangedChan:
				require.Fail(t, "the view was changed again by a new view message for the current view")
			case message := <-panicked:
				require.Fail(t, "a new view message for the current view made the node panic", message)
				return // the view changer is gone, so it cannot be stopped
			case <-time.After(100 * time.Millisecond):
			}

			vc.Stop()

			app.AssertNotCalled(t, "Deliver")
		})
	}
}

// The new leader is the node that collected the view data messages of the others,
// so a newView message that does not carry the new leader's own signed view data
// message must not be accepted, regardless of where in the list the entries sit.
func TestNewViewWithoutLeaderViewData(t *testing.T) {
	for _, test := range []struct {
		description string
		signers     []uint64
		accepted    bool
		// expectedRejection is the reason the node must reject the message with.
		// Empty when the message is expected to be accepted.
		expectedRejection string
		mutateVerify      func(*mocks.VerifierMock)
		mutateViewData    func(uint64, *protos.SignedViewData)
	}{
		{
			description: "leader is first",
			signers:     []uint64{1, 0, 2},
			accepted:    true,
		},
		{
			description: "leader is last",
			signers:     []uint64{0, 2, 1},
			accepted:    true,
		},
		{
			description: "leader is in the middle",
			signers:     []uint64{0, 1, 2},
			accepted:    true,
		},
		{
			description:       "leader is missing",
			signers:           []uint64{0, 2, 3},
			accepted:          false,
			expectedRejection: "but it does not contain an authenticated signed view data message of the new leader",
		},
		{
			// The leader's view data is included, but it is ignored since it carries a decision
			// from the past with a signature that does not verify. The other three still form
			// a quorum, so the leader check must be what rejects the message.
			description:       "leader's view data is not authenticated",
			signers:           []uint64{0, 2, 3, 1},
			accepted:          false,
			expectedRejection: "but it does not contain an authenticated signed view data message of the new leader",
			mutateVerify: func(verifier *mocks.VerifierMock) {
				verifier.On("VerifySignature", mock.Anything).Return(func(sig types.Signature) error {
					if sig.ID == 1 {
						return errors.New("")
					}
					return nil
				})
			},
			mutateViewData: func(signer uint64, svd *protos.SignedViewData) {
				if signer == 1 { // the leader of view 1
					pastViewData := proto.Clone(vd).(*protos.ViewData)
					pastViewData.LastDecision.Metadata = bft.MarshalOrPanic(&protos.ViewMetadata{
						LatestSequence: 0,
						ViewId:         0,
					})
					svd.RawViewData = bft.MarshalOrPanic(pastViewData)
				}
			},
		},
		{
			// Every signer appears at most once, so repeating two non-leader
			// signers is rejected before the leader is even looked at.
			description:       "leader is missing and the signers are repeated",
			signers:           []uint64{0, 2, 0, 2, 0},
			accepted:          false,
			expectedRejection: "is included more than once",
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			basicLog, err := zap.NewDevelopment()
			require.NoError(t, err)

			rejected := make(chan struct{}, 1)
			log := basicLog.WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
				if strings.Contains(entry.Message, test.expectedRejection) {
					select {
					case rejected <- struct{}{}:
					default:
					}
				}
				return nil
			})).Sugar()

			verifier := &mocks.VerifierMock{}
			if test.mutateVerify != nil {
				test.mutateVerify(verifier)
			}
			verifier.On("VerifySignature", mock.Anything).Return(nil)
			verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(uint64(0), nil, nil)
			verifier.On("RequestsFromProposal", mock.Anything).Return(nil)
			controller := &mocks.ViewController{}
			viewNumChan := make(chan uint64, 1)
			seqNumChan := make(chan uint64, 1)
			controller.On("ViewChanged", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				viewNumChan <- args.Get(0).(uint64)
				seqNumChan <- args.Get(1).(uint64)
			})
			expectAbortAndHold(controller)
			reqTimer := &mocks.RequestsTimer{}
			reqTimer.On("StopTimers")
			reqTimer.On("RestartTimers")
			app := &mocks.ApplicationMock{}
			app.On("Deliver", mock.Anything, mock.Anything)
			pruner := &mocks.Pruner{}
			pruner.On("MaybePruneRevokedRequests")
			state := &mocks.State{}
			state.On("Save", mock.Anything, false).Return(nil)

			checkpoint := types.Checkpoint{}
			checkpoint.Set(lastDecision, lastDecisionSignatures)

			vc := &bft.ViewChanger{
				SelfID:        3,
				N:             4,
				NodesList:     []uint64{0, 1, 2, 3},
				Logger:        log,
				Verifier:      verifier,
				Controller:    controller,
				Ticker:        make(chan time.Time),
				RequestsTimer: reqTimer,
				Application:   app,
				Pruner:        pruner,
				State:         state,
				Checkpoint:    &checkpoint,
				InFlight:      &bft.InFlightData{},
			}

			// view 1 leader is node 1, so it is the sender and it must also be a signer
			signed := make([]*protos.SignedViewData, 0)
			for _, signer := range test.signers {
				svd := &protos.SignedViewData{
					RawViewData: vdBytes,
					Signer:      signer,
					Signature:   nil,
				}
				if test.mutateViewData != nil {
					test.mutateViewData(signer, svd)
				}
				signed = append(signed, svd)
			}

			msg := &protos.Message{
				Content: &protos.Message_NewView{
					NewView: &protos.NewView{
						SignedViewData: signed,
					},
				},
			}

			restoreViewChange(t, vc, 1)
			vc.HandleMessage(1, msg)

			if test.accepted {
				require.Equal(t, uint64(1), <-viewNumChan)
				require.Equal(t, uint64(2), <-seqNumChan)
			} else {
				select {
				case <-rejected:
				case <-time.After(5 * time.Second):
					require.Fail(t, "the new view message was not rejected", "expected log: %q", test.expectedRejection)
				}
				select {
				case <-viewNumChan:
					require.Fail(t, "the view was changed even though the new view message was rejected")
				default:
				}
			}

			vc.Stop()
		})
	}
}

// typedSignatures returns the given signatures as they are delivered.
func typedSignatures(sigs []*protos.Signature) []types.Signature {
	if sigs == nil {
		return nil
	}
	signatures := make([]types.Signature, 0, len(sigs))
	for _, sig := range sigs {
		signatures = append(signatures, types.Signature{ID: sig.GetSigner(), Value: sig.GetValue(), Msg: sig.GetMsg()})
	}
	return signatures
}

// withDirtySignatures returns the given signatures of a certificate, and after them a repeated signer and a signature
// with no value, as a node that serves the decision can add.
func withDirtySignatures(sigs []*protos.Signature) []*protos.Signature {
	dirty := make([]*protos.Signature, 0, len(sigs)+2)
	for _, sig := range sigs {
		dirty = append(dirty, proto.Clone(sig).(*protos.Signature))
	}
	repeated := proto.Clone(sigs[0]).(*protos.Signature)
	repeated.Msg = append(repeated.Msg, 1)
	return append(dirty, repeated, &protos.Signature{Signer: 3})
}

// verifyNoValueFails makes the verifier reject a signature with no value, and accept any other as of view 0.
func verifyNoValueFails(verifier *mocks.VerifierMock) {
	verifier.On("VerifyConsenterSig", mock.Anything, mock.Anything).Return(func(signature types.Signature, _ types.Proposal) (uint64, []byte, error) {
		if len(signature.Value) == 0 {
			return 0, nil, errors.New("no commit view")
		}
		return 0, nil, nil
	})
}

// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/pkg/api"
	"github.com/hyperledger/SmartBFT/pkg/metrics/disabled"
	"github.com/hyperledger/SmartBFT/pkg/types"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type abortTestBatcher struct {
	closed chan struct{}
}

func (abortTestBatcher) NextBatch() [][]byte { return nil }

func (b abortTestBatcher) Close() {
	if b.closed != nil {
		close(b.closed)
	}
}

func (abortTestBatcher) Closed() bool { return false }
func (abortTestBatcher) Reset()       {}

type abortTestLeaderMonitor struct{}

func (abortTestLeaderMonitor) ChangeRole(Role, uint64, uint64)                   {}
func (abortTestLeaderMonitor) ProcessMsg(uint64, *protos.Message)                {}
func (abortTestLeaderMonitor) InjectArtificialHeartbeat(uint64, *protos.Message) {}
func (abortTestLeaderMonitor) HeartbeatWasSent()                                 {}
func (abortTestLeaderMonitor) Close()                                            {}
func (abortTestLeaderMonitor) StopLeaderSendMsg()                                {}

// newAbortTestView returns a view that is not started, but can be aborted. The
// returned end function makes the view finish, as its run loop would.
func newAbortTestView(number uint64) (*View, func()) {
	view := &View{
		Number:    number,
		abortChan: make(chan struct{}),
	}
	view.viewEnded.Add(1)

	var once sync.Once

	return view, func() {
		once.Do(view.viewEnded.Done)
	}
}

// newQuietLogger keeps the test output readable.
func newQuietLogger() api.Logger {
	cfg := zap.NewDevelopmentConfig()
	cfg.Level = zap.NewAtomicLevelAt(zapcore.ErrorLevel)

	logger, err := cfg.Build()
	if err != nil {
		panic(err)
	}

	return logger.Sugar()
}

func TestAbortViewWaitsUntilTheViewStops(t *testing.T) {
	view, endView := newAbortTestView(1)
	defer endView()

	controller := &Controller{
		currView:       view,
		currViewNumber: 1,
		Batcher:        abortTestBatcher{},
		Logger:         newQuietLogger(),
	}

	done := make(chan struct{})
	go func() {
		controller.AbortView(1, nil)
		close(done)
	}()

	select {
	case <-view.AbortChan():
	case <-time.After(time.Second):
		require.Fail(t, "the view was not aborted")
	}

	select {
	case <-done:
		require.Fail(t, "AbortView returned before the view stopped")
	case <-time.After(100 * time.Millisecond):
	}

	endView()

	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "AbortView did not return after the view stopped")
	}

	require.True(t, view.Stopped())
}

func TestAbortViewStopsWaitingWhenCancelled(t *testing.T) {
	view, endView := newAbortTestView(1)
	defer endView()

	controller := &Controller{
		currView:       view,
		currViewNumber: 1,
		Batcher:        abortTestBatcher{},
		Logger:         newQuietLogger(),
	}

	cancel := make(chan struct{})
	done := make(chan struct{})
	go func() {
		controller.AbortView(1, cancel)
		close(done)
	}()

	select {
	case <-view.AbortChan():
	case <-time.After(time.Second):
		require.Fail(t, "the view was not aborted")
	}

	close(cancel)

	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "AbortView did not return after it was cancelled")
	}

	require.True(t, view.Stopped())
}

// blockingProposerBuilder blocks NewProposer until the test releases it.
type blockingProposerBuilder struct {
	view    Proposer
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingProposerBuilder) NewProposer(uint64, uint64, uint64, uint64, int, *types.Proposal) (Proposer, Phase, *types.Proposal) {
	b.once.Do(func() {
		close(b.entered)
	})
	<-b.release

	return b.view, COMMITTED, nil
}

// TestAbortViewWaitsForAViewThatIsBeingStarted covers the race between
// changeView and AbortView: changeView has aborted the old view but has not
// started the new one yet, so AbortView must not abort the old view and return
// while changeView goes on to start a running view.
func TestAbortViewWaitsForAViewThatIsBeingStarted(t *testing.T) {
	oldView := &View{
		Number:    1,
		abortChan: make(chan struct{}),
	}

	newView := &View{
		N:             4,
		Number:        2,
		Logger:        newQuietLogger(),
		InMsgQSize:    10,
		MetricsView:   api.NewMetricsView(&disabled.Provider{}),
		ViewSequences: &atomic.Value{},
	}

	builder := &blockingProposerBuilder{
		view:    newView,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}

	batcher := abortTestBatcher{closed: make(chan struct{})}

	controller := &Controller{
		Checkpoint:      &types.Checkpoint{},
		Batcher:         batcher,
		LeaderMonitor:   abortTestLeaderMonitor{},
		ProposerBuilder: builder,
		ID:              0,
		N:               4,
		NodesList:       []uint64{0, 1, 2, 3},
		Logger:          newQuietLogger(),
		currView:        oldView,
		currViewNumber:  1,
		leaderToken:     make(chan struct{}, 1),
	}

	changed := make(chan struct{})
	go func() {
		controller.changeView(2, 1, 0, nil)
		close(changed)
	}()

	select {
	case <-builder.entered:
	case <-time.After(time.Second):
		require.Fail(t, "changeView did not start a new view")
	}

	aborted := make(chan struct{})
	go func() {
		controller.AbortView(2, nil)
		close(aborted)
	}()

	select {
	case <-batcher.closed:
	case <-time.After(time.Second):
		require.Fail(t, "AbortView did not close the batcher")
	}

	select {
	case <-aborted:
		require.Fail(t, "AbortView returned while changeView was starting a view")
	case <-time.After(100 * time.Millisecond):
	}

	close(builder.release)

	select {
	case <-changed:
	case <-time.After(time.Second):
		require.Fail(t, "changeView did not finish")
	}

	select {
	case <-aborted:
	case <-time.After(time.Second):
		require.Fail(t, "AbortView did not return after changeView finished")
	}

	require.True(t, newView.Stopped(), "AbortView did not abort the view that changeView started")
}

func TestAbortViewAndHoldBlocksViewChangesUntilReleased(t *testing.T) {
	view, endView := newAbortTestView(1)
	defer endView()

	controller := &Controller{
		currView:       view,
		currViewNumber: 1,
		Batcher:        abortTestBatcher{},
		Logger:         newQuietLogger(),
	}

	held := make(chan bool, 1)
	go func() {
		held <- controller.AbortViewAndHold(1, nil, nil)
	}()

	select {
	case <-view.AbortChan():
	case <-time.After(time.Second):
		require.Fail(t, "the view was not aborted")
	}

	endView()

	select {
	case ok := <-held:
		require.True(t, ok)
	case <-time.After(time.Second):
		require.Fail(t, "AbortViewAndHold did not return after the view stopped")
	}

	changed := make(chan struct{})
	go func() {
		controller.changeView(0, 0, 0, nil)
		close(changed)
	}()

	select {
	case <-changed:
		t.Fatal("changeView returned while the view changer was writing its record")
	case <-time.After(50 * time.Millisecond):
	}

	controller.ReleaseViewWrite()

	select {
	case <-changed:
	case <-time.After(time.Second):
		t.Fatal("changeView did not continue after the view changer released the write")
	}
}

// recordingLeaderMonitor records the roles it was given.
type recordingLeaderMonitor struct {
	abortTestLeaderMonitor
	lock  sync.Mutex
	roles []Role
}

func (m *recordingLeaderMonitor) ChangeRole(role Role, _, _ uint64) {
	m.lock.Lock()
	defer m.lock.Unlock()
	m.roles = append(m.roles, role)
}

func (m *recordingLeaderMonitor) given() []Role {
	m.lock.Lock()
	defer m.lock.Unlock()

	return append([]Role(nil), m.roles...)
}

// recordingProposerBuilder returns a new view each time, with the given leader, sequence, view number and decisions in
// view, and records the views it built and the carried proposals it was given, which the views don't get. If
// viewSequences is set, the views publish to it, and the builder publishes each view's state to it, as ProposalMaker
// does.
type recordingProposerBuilder struct {
	lock          sync.Mutex
	views         []*View
	carried       []*types.Proposal
	viewSequences *atomic.Value
}

func (b *recordingProposerBuilder) NewProposer(leader, seq, viewNum, decisions uint64, _ int, carried *types.Proposal) (Proposer, Phase, *types.Proposal) {
	b.lock.Lock()
	defer b.lock.Unlock()
	b.carried = append(b.carried, carried)
	view := &View{
		N:                4,
		LeaderID:         leader,
		Number:           viewNum,
		ProposalSequence: seq,
		DecisionsInView:  decisions,
		Logger:           newQuietLogger(),
		InMsgQSize:       10,
		MetricsView:      api.NewMetricsView(&disabled.Provider{}),
		ViewSequences:    &atomic.Value{},
	}
	// as ProposalMaker does, the view uses a carried proposal only if it is for the sequence the view starts at
	if carried != nil && !carriedFor(carried, seq) {
		carried = nil
	}
	view.carriedAtStart = carried
	if b.viewSequences != nil {
		view.ViewSequences = b.viewSequences
		view.publishSequence(true)
	}
	b.views = append(b.views, view)

	return view, COMMITTED, carried
}

// abortAll aborts the views the builder built.
func (b *recordingProposerBuilder) abortAll() {
	b.lock.Lock()
	views := append([]*View(nil), b.views...)
	b.lock.Unlock()

	for _, view := range views {
		view.Abort()
	}
}

// carriedProposals returns the carried proposals the builder was given, one for each view it built.
func (b *recordingProposerBuilder) carriedProposals() []*types.Proposal {
	b.lock.Lock()
	defer b.lock.Unlock()

	return append([]*types.Proposal(nil), b.carried...)
}

// started returns the numbers of the views that were started.
func (b *recordingProposerBuilder) started() []uint64 { return b.numbers(true) }

// built returns the numbers of the views that were built.
func (b *recordingProposerBuilder) built() []uint64 { return b.numbers(false) }

func (b *recordingProposerBuilder) numbers(onlyStarted bool) []uint64 {
	b.lock.Lock()
	defer b.lock.Unlock()

	var numbers []uint64
	for _, view := range b.views {
		if !onlyStarted || view.abortChan != nil { // Start makes the abort channel
			numbers = append(numbers, view.Number)
		}
	}

	return numbers
}

func TestControllerDoesNotStartALeftView(t *testing.T) {
	view, endView := newAbortTestView(0)
	builder := &recordingProposerBuilder{}

	controller := &Controller{
		Checkpoint:      &types.Checkpoint{},
		Batcher:         abortTestBatcher{},
		LeaderMonitor:   abortTestLeaderMonitor{},
		ProposerBuilder: builder,
		ID:              0,
		N:               4,
		NodesList:       []uint64{0, 1, 2, 3},
		Logger:          newQuietLogger(),
		currView:        view,
		currViewNumber:  0,
		leaderToken:     make(chan struct{}, 1),
	}

	// the view changer aborts view 0 and leaves it, before it sends its view data for view 1
	endView()
	require.True(t, controller.AbortViewAndHold(0, nil, nil))
	controller.LeaveView(0)
	controller.ReleaseViewWrite()

	// a sync that finds nothing newer restarts the current view, and a leader rotation does the same
	controller.changeView(0, 2, 1, nil)
	require.Empty(t, builder.started(), "a left view was started again")

	// a new view message for view 1 starts it
	controller.changeView(1, 2, 0, nil)
	require.Equal(t, []uint64{1}, builder.started())

	controller.AbortView(1, nil)

	// leaving an earlier view doesn't let a later left view start again
	controller.viewTransitionLock.Lock()
	controller.LeaveView(3)
	controller.LeaveView(1)
	require.Equal(t, uint64(4), controller.minStartView)
	controller.viewTransitionLock.Unlock()
}

// TestControllerDoesNotRunALeftStartView makes sure that a controller that starts in a view the node left, as after
// a restart in the middle of a view change, doesn't run that view, and starts the next view when it gets to it.
func TestControllerDoesNotRunALeftStartView(t *testing.T) {
	builder := &recordingProposerBuilder{viewSequences: &atomic.Value{}}
	leaderMonitor := &recordingLeaderMonitor{}
	var started sync.WaitGroup
	started.Add(1)

	controller := &Controller{
		Checkpoint:      &types.Checkpoint{},
		Batcher:         abortTestBatcher{},
		LeaderMonitor:   leaderMonitor,
		ProposerBuilder: builder,
		ID:              0,
		N:               4,
		NodesList:       []uint64{0, 1, 2, 3},
		Logger:          newQuietLogger(),
		StartedWG:       &started,
		ViewSequences:   builder.viewSequences,
	}

	// the node restarts in view 0, which it left for view 1
	controller.LeaveView(0)
	controller.Start(0, 1, 0, 1, false)
	defer func() {
		controller.close()
		controller.controllerDone.Wait()
	}()
	require.Equal(t, []uint64{0}, builder.built(), "the view the node left was not built, to restore the state")
	require.Empty(t, builder.started(), "the view the node left was started")
	require.True(t, controller.currentViewStopped())
	require.Equal(t, ViewSequence{ViewActive: false, ProposalSeq: 1}, controller.ViewSequences.Load())
	// node 0 is the leader of view 0, but it doesn't act as the leader of a view it left
	require.Equal(t, []Role{Follower}, leaderMonitor.given())

	// the view changer restores the view change, which aborts and leaves the view that doesn't run
	require.True(t, controller.AbortViewAndHold(0, nil, nil))
	controller.LeaveView(0)
	controller.ReleaseViewWrite()
	require.Empty(t, builder.started())

	// a new view message for view 1 starts it
	controller.changeView(1, 1, 0, nil)
	require.Equal(t, []uint64{1}, builder.started())
	controller.AbortView(1, nil)
}

// TestALeftViewPublishesItsCarriedProposal makes sure that a node that restarts in a view it left still answers state
// requests with the view as it was built, at the sequence the restore moved it to, with the carried proposal it
// starts with.
func TestALeftViewPublishesItsCarriedProposal(t *testing.T) {
	carried := newCarriedProposal(6, 1)
	built := ViewSequence{ViewActive: true, ViewNum: 2, ProposalSeq: 6, DecisionsInView: 1, Carried: carried}
	controller := &Controller{
		Checkpoint:     &types.Checkpoint{},
		LeaderMonitor:  abortTestLeaderMonitor{},
		N:              4,
		NodesList:      []uint64{0, 1, 2, 3},
		Logger:         newQuietLogger(),
		ViewSequences:  &atomic.Value{},
		currViewNumber: 2,
	}

	controller.ViewSequences.Store(built)

	controller.startLeftView()
	built.ViewActive = false
	require.Equal(t, built, controller.ViewSequences.Load())
}

func TestLeaveViewsBelow(t *testing.T) {
	for _, minStartView := range []uint64{0, 1, 2} {
		controller := &Controller{}
		controller.LeaveViewsBelow(minStartView)
		require.Equal(t, minStartView, controller.MinStartView())

		// it never lowers the views that were already left
		controller.LeaveViewsBelow(0)
		require.Equal(t, minStartView, controller.MinStartView())
	}

	// leaving a view leaves the views below the next one
	controller := &Controller{}
	controller.LeaveView(0)
	require.Equal(t, uint64(1), controller.MinStartView())
}

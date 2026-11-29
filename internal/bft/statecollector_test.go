// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft_test

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/internal/bft"
	"github.com/hyperledger/SmartBFT/pkg/types"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/protobuf/proto"
)

// carriedMetadata returns the metadata of a proposal of the given view for the given sequence.
func carriedMetadata(view, seq uint64) []byte {
	metadata, err := proto.Marshal(&protos.ViewMetadata{ViewId: view, LatestSequence: seq})
	if err != nil {
		panic(err)
	}
	return metadata
}

func TestBasicTimeout(t *testing.T) {
	t.Parallel()

	basicLog, err := zap.NewDevelopment()
	require.NoError(t, err)
	log := basicLog.Sugar()

	collector := &bft.StateCollector{
		SelfID:         0,
		N:              4,
		Logger:         log,
		CollectTimeout: 100 * time.Millisecond,
	}

	collector.Start()

	collector.ClearCollected()
	response := collector.CollectStateResponses()
	require.Nil(t, response)

	collector.Stop()
}

func TestCollect(t *testing.T) {
	msgV1S1 := &protos.Message{
		Content: &protos.Message_StateTransferResponse{
			StateTransferResponse: &protos.StateTransferResponse{
				ViewNum:  1,
				Sequence: 1,
			},
		},
	}
	msgV1S2 := &protos.Message{
		Content: &protos.Message_StateTransferResponse{
			StateTransferResponse: &protos.StateTransferResponse{
				ViewNum:  1,
				Sequence: 2,
			},
		},
	}
	msgV1S3 := &protos.Message{
		Content: &protos.Message_StateTransferResponse{
			StateTransferResponse: &protos.StateTransferResponse{
				ViewNum:  1,
				Sequence: 3,
			},
		},
	}
	// carried returns a new proposal each time, so that responses match on its content, not on the same pointer
	carried := func(view, seq uint64) *protos.Proposal {
		return &protos.Proposal{Header: []byte{0}, Payload: []byte{1}, Metadata: carriedMetadata(view, seq), VerificationSequence: 1}
	}
	msgV1S3Carrying := func(carried *protos.Proposal) *protos.Message {
		return &protos.Message{
			Content: &protos.Message_StateTransferResponse{
				StateTransferResponse: &protos.StateTransferResponse{ViewNum: 1, Sequence: 3, Carried: carried},
			},
		}
	}
	for _, test := range []struct {
		description string
		timeout     time.Duration
		msg1        *protos.Message
		msg2        *protos.Message
		msg3        *protos.Message
		isNil       bool
		view        uint64
		seq         uint64
		carried     *types.Proposal
	}{
		{
			description: "all same responses",
			timeout:     10 * time.Minute,
			msg1:        msgV1S1,
			msg2:        msgV1S1,
			msg3:        msgV1S1,
			isNil:       false,
			view:        1,
			seq:         1,
		},
		{
			description: "enough responses",
			timeout:     10 * time.Minute,
			msg1:        msgV1S3,
			msg2:        msgV1S3,
			msg3:        nil,
			isNil:       false,
			view:        1,
			seq:         3,
		},
		{
			description: "all different responses",
			timeout:     100 * time.Millisecond,
			msg1:        msgV1S1,
			msg2:        msgV1S2,
			msg3:        msgV1S3,
			isNil:       true,
		},
		{
			description: "not enough responses",
			timeout:     100 * time.Millisecond,
			msg1:        msgV1S1,
			msg2:        nil,
			msg3:        nil,
			isNil:       true,
		},
		{
			description: "enough responses with the same carried proposal",
			timeout:     10 * time.Minute,
			msg1:        msgV1S3Carrying(carried(0, 3)),
			msg2:        msgV1S3Carrying(carried(1, 3)),
			msg3:        msgV1S3Carrying(carried(0, 3)),
			view:        1,
			seq:         3,
			carried:     &types.Proposal{Header: []byte{0}, Payload: []byte{1}, Metadata: carriedMetadata(0, 3), VerificationSequence: 1},
		},
		{
			description: "responses that differ in the carried proposal",
			timeout:     100 * time.Millisecond,
			msg1:        msgV1S3Carrying(carried(0, 3)),
			msg2:        msgV1S3Carrying(carried(1, 3)),
			msg3:        nil,
			isNil:       true,
		},
		{
			description: "a response with a carried proposal and one without",
			timeout:     100 * time.Millisecond,
			msg1:        msgV1S3Carrying(carried(0, 3)),
			msg2:        msgV1S3,
			msg3:        nil,
			isNil:       true,
		},
		{
			description: "responses with a carried proposal for another sequence",
			timeout:     100 * time.Millisecond,
			msg1:        msgV1S3Carrying(carried(0, 4)),
			msg2:        msgV1S3Carrying(carried(0, 4)),
			msg3:        msgV1S3Carrying(carried(0, 4)),
			isNil:       true,
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			basicLog, err := zap.NewDevelopment()
			require.NoError(t, err)
			startWG := sync.WaitGroup{}
			startWG.Add(1)
			log := basicLog.WithOptions(zap.Hooks(func(entry zapcore.Entry) error {
				if strings.Contains(entry.Message, "started collecting") {
					startWG.Done()
				}
				return nil
			})).Sugar()

			collector := &bft.StateCollector{
				SelfID:         0,
				N:              4,
				Logger:         log,
				CollectTimeout: test.timeout,
			}

			collector.Start()
			collector.ClearCollected()
			responseChan := make(chan *bft.CollectedState)

			go func() {
				responseChan <- collector.CollectStateResponses()
			}()

			startWG.Wait()

			if test.msg1 != nil {
				collector.HandleMessage(1, test.msg1)
			}
			if test.msg2 != nil {
				collector.HandleMessage(2, test.msg2)
			}
			if test.msg3 != nil {
				collector.HandleMessage(3, test.msg3)
			}

			response := <-responseChan

			if test.isNil {
				require.Nil(t, response)
			} else {
				require.NotNil(t, response)
				require.Equal(t, test.view, response.View)
				require.Equal(t, test.seq, response.Seq)
				require.Equal(t, test.carried, response.Carried)
			}
			collector.Stop()
		})
	}
}

// TestCollectCountsANodeOnce makes sure that a node that responds twice counts once, so that a faulty node alone can't
// make up a state.
func TestCollectCountsANodeOnce(t *testing.T) {
	collector := &bft.StateCollector{SelfID: 0, N: 4, Logger: zap.NewNop().Sugar(), CollectTimeout: 100 * time.Millisecond}
	collector.Start()
	defer collector.Stop()
	collector.ClearCollected()

	response := &protos.Message{
		Content: &protos.Message_StateTransferResponse{
			StateTransferResponse: &protos.StateTransferResponse{ViewNum: 1, Sequence: 3, Carried: &protos.Proposal{Metadata: carriedMetadata(0, 3)}},
		},
	}
	collector.HandleMessage(1, response)
	collector.HandleMessage(1, response)
	require.Nil(t, collector.CollectStateResponses())
}

// Copyright © 2022 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sdk

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/cchan"
	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-protocol/pconnector"
	"github.com/conduitio/conduit-connector-sdk/internal"
	"github.com/matryer/is"
	"github.com/rs/zerolog"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
)

func TestSourcePluginAdapter_Start_OpenContext(t *testing.T) {
	is := is.New(t)
	ctrl := gomock.NewController(t)
	src := NewMockSource(ctrl)

	srcPlugin := NewSourcePlugin(src, pconnector.PluginConfig{}, config.Parameters{}).(*sourcePluginAdapter)
	srcPlugin.state.Set(internal.StateConfigured) // Open expects state Configured

	var gotCtx context.Context
	src.EXPECT().Open(gomock.Any(), opencdc.Position(nil)).
		DoAndReturn(func(ctx context.Context, _ opencdc.Position) error {
			gotCtx = ctx // assign to gotCtx so it can be inspected
			return ctx.Err()
		})

	ctx, cancel := context.WithCancel(context.Background())
	_, err := srcPlugin.Open(ctx, pconnector.SourceOpenRequest{})
	is.NoErr(err)
	is.NoErr(gotCtx.Err()) // expected context to be open

	// even if we cancel the context afterwards, the context in Open should stay open
	cancel()
	is.NoErr(gotCtx.Err()) // expected context to be open
}

func TestSourcePluginAdapter_Open_ClosedContext(t *testing.T) {
	is := is.New(t)
	ctrl := gomock.NewController(t)
	src := NewMockSource(ctrl)

	srcPlugin := NewSourcePlugin(src, pconnector.PluginConfig{}, config.Parameters{}).(*sourcePluginAdapter)
	srcPlugin.state.Set(internal.StateConfigured) // Open expects state Configured

	var gotCtx context.Context
	src.EXPECT().Open(gomock.Any(), opencdc.Position(nil)).
		DoAndReturn(func(ctx context.Context, _ opencdc.Position) error {
			gotCtx = ctx // assign to gotCtx so it can be inspected
			select {
			case <-ctx.Done():
				return ctx.Err() // that's expected
			case <-time.After(time.Millisecond * 10):
				is.Fail() // didn't see context getting closed in time
				return nil
			}
		})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := srcPlugin.Open(ctx, pconnector.SourceOpenRequest{})
	is.True(err != nil)
	is.Equal(err, ctx.Err())
	is.Equal(gotCtx.Err(), context.Canceled)
}

func TestSourcePluginAdapter_Open_Logger(t *testing.T) {
	is := is.New(t)
	ctrl := gomock.NewController(t)
	src := NewMockSource(ctrl)

	srcPlugin := NewSourcePlugin(src, pconnector.PluginConfig{}, config.Parameters{}).(*sourcePluginAdapter)
	srcPlugin.state.Set(internal.StateConfigured) // Open expects state Configured
	wantLogger := zerolog.New(zerolog.NewTestWriter(t))

	src.EXPECT().Open(gomock.Any(), opencdc.Position(nil)).
		DoAndReturn(func(ctx context.Context, _ opencdc.Position) error {
			gotLogger := Logger(ctx)
			is.True(gotLogger != nil)
			is.Equal(*gotLogger, wantLogger)
			return nil
		})

	ctx := wantLogger.WithContext(context.Background())

	_, err := srcPlugin.Open(ctx, pconnector.SourceOpenRequest{})
	is.NoErr(err)
}

func TestSourcePluginAdapter_Run(t *testing.T) {
	is := is.New(t)
	ctrl := gomock.NewController(t)
	src := NewMockSource(ctrl)

	srcPlugin := NewSourcePlugin(src, pconnector.PluginConfig{}, config.Parameters{}).(*sourcePluginAdapter)
	srcPlugin.state.Set(internal.StateConfigured) // Open expects state Configured

	want := opencdc.Record{
		Position:  opencdc.Position("foo"),
		Operation: opencdc.OperationCreate,
		Metadata:  map[string]string{"foo": "bar"},
		Key:       opencdc.RawData("bar"),
		Payload: opencdc.Change{
			Before: nil, // create has no before
			After: opencdc.StructuredData{
				"x": "y",
				"z": 3,
			},
		},
	}
	wantLast := want
	wantLast.Position = opencdc.Position("bar")

	recordCount := 5

	src.EXPECT().Open(gomock.Any(), nil).Return(nil)

	// first produce "normal" records, then produce last record, then return ErrBackoffRetry
	src.EXPECT().ReadN(gomock.Any(), 1).Return(nil, ErrUnimplemented)
	r1 := src.EXPECT().Read(gomock.Any()).Return(want, nil).Times(recordCount - 1)
	r2 := src.EXPECT().Read(gomock.Any()).Return(wantLast, nil).After(r1)
	src.EXPECT().Read(gomock.Any()).Return(opencdc.Record{}, ErrBackoffRetry).After(r2)

	ctx := context.Background()
	stream := NewInMemorySourceRunStream(ctx)

	_, err := srcPlugin.Open(ctx, pconnector.SourceOpenRequest{Position: nil})
	is.NoErr(err)

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		err := srcPlugin.Run(ctx, stream)
		is.NoErr(err)
	}()

	clientStream := stream.Client()
	for i := 0; i < recordCount-1; i++ {
		resp, err := clientStream.Recv()
		is.NoErr(err)
		is.Equal(resp, pconnector.SourceRunResponse{Records: []opencdc.Record{want}})
	}

	// fetch last record
	resp, err := clientStream.Recv()
	is.NoErr(err)
	is.Equal(resp, pconnector.SourceRunResponse{Records: []opencdc.Record{wantLast}})

	stopResp, err := srcPlugin.Stop(ctx, pconnector.SourceStopRequest{})
	is.NoErr(err)

	is.Equal(wantLast.Position, stopResp.LastPosition) // unexpected last position

	// after stop the source should stop producing new records, but it will
	// wait for acks coming back, let's send back all acks but last one
	src.EXPECT().Ack(gomock.Any(), want.Position).Times(recordCount - 1)

	for i := 0; i < recordCount-1; i++ {
		err = clientStream.Send(pconnector.SourceRunRequest{AckPositions: []opencdc.Position{want.Position}})
		is.NoErr(err)
	}

	// close stream
	stream.Close(io.EOF)

	// wait for Run to exit
	<-runDone
}

// failFastSource returns err from its very first ReadN call with no blocking or
// backoff, mirroring a connector whose first Read fails immediately (a policy
// refusal, a configuration error, ...).
type failFastSource struct {
	UnimplementedSource
	err error
}

func (s failFastSource) Config() SourceConfig { return &struct{ UnimplementedSourceConfig }{} }
func (s failFastSource) Open(context.Context, opencdc.Position) error {
	return nil
}

func (s failFastSource) ReadN(context.Context, int) ([]opencdc.Record, error) {
	return nil, s.err
}

// TestSourcePluginAdapter_Run_ReadFailsImmediately is a regression test for the
// "tomb.Go called after all goroutines terminated" panic: when the connector's
// first Read returns immediately with an error, runRead can return before Run's
// second t.Go (runAck) is registered. That drops the tomb's alive count to 0
// and closes its Dead channel, so the second t.Go panics. Run must instead
// return the read error and must not panic.
func TestSourcePluginAdapter_Run_ReadFailsImmediately(t *testing.T) {
	is := is.New(t)
	wantErr := errors.New("read failed immediately")

	// Each iteration builds a fresh adapter and runs it to completion. The race
	// is scheduling-dependent, so exercise it repeatedly to make the regression
	// reproducible under -race.
	for i := 0; i < 100; i++ {
		src := failFastSource{err: wantErr}
		srcPlugin := NewSourcePlugin(src, pconnector.PluginConfig{}, config.Parameters{}).(*sourcePluginAdapter)
		srcPlugin.state.Set(internal.StateConfigured) // Open expects state Configured

		ctx := context.Background()
		stream := NewInMemorySourceRunStream(ctx)

		_, err := srcPlugin.Open(ctx, pconnector.SourceOpenRequest{Position: nil})
		is.NoErr(err)

		// Run must return the read error, not panic.
		err = srcPlugin.Run(ctx, stream)
		is.True(errors.Is(err, wantErr))

		// Close the stream so runAck drains and the tomb's remaining goroutine
		// returns.
		stream.Close(io.EOF)
	}
}

func TestSourcePluginAdapter_Run_Stuck(t *testing.T) {
	is := is.New(t)
	ctrl := gomock.NewController(t)
	src := NewMockSource(ctrl)

	teardownTimeout = time.Second
	stopTimeout = time.Second
	sourceReaderExitTimeout = time.Second
	defer func() {
		teardownTimeout = time.Minute // reset
		stopTimeout = time.Minute
		sourceReaderExitTimeout = defaultReaderExitTimeout
	}()

	srcPlugin := NewSourcePlugin(src, pconnector.PluginConfig{}, config.Parameters{}).(*sourcePluginAdapter)
	srcPlugin.state.Set(internal.StateConfigured) // Open expects state Configured

	want := opencdc.Record{
		Position: opencdc.Position("foo"),
	}

	src.EXPECT().Open(gomock.Any(), nil).Return(nil)

	// first produce "normal" records, then produce last record, then return ErrBackoffRetry
	src.EXPECT().ReadN(gomock.Any(), 1).Return(nil, ErrUnimplemented)
	r1 := src.EXPECT().Read(gomock.Any()).Return(want, nil)
	src.EXPECT().Read(gomock.Any()).DoAndReturn(func(ctx context.Context) (opencdc.Record, error) {
		<-make(chan struct{}) // block forever and ever
		return opencdc.Record{}, nil
	}).After(r1.Call)

	ctx := context.Background()
	stream := NewInMemorySourceRunStream(ctx)

	_, err := srcPlugin.Open(ctx, pconnector.SourceOpenRequest{Position: nil})
	is.NoErr(err)

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		err := srcPlugin.Run(ctx, stream)
		code, ok := CodeFromError(err)
		is.True(ok)
		is.Equal(code, CodeSourceReaderNotStopped)
	}()

	clientStream := stream.Client()
	resp, err := clientStream.Recv()
	is.NoErr(err)
	is.Equal(resp, pconnector.SourceRunResponse{Records: []opencdc.Record{want}})

	// after this the connector starts blocking, we try to trigger a stop
	stopResp, err := srcPlugin.Stop(ctx, pconnector.SourceStopRequest{})
	is.True(errors.Is(err, context.DeadlineExceeded))
	is.Equal(nil, stopResp.LastPosition) // unexpected last position

	// The connector is still blocking. Teardown must not call the connector's
	// Teardown beside the live Read (no Teardown EXPECT: gomock fails the test
	// if it is called), and returns the coded error instead (#453).
	_, err = srcPlugin.Teardown(ctx, pconnector.SourceTeardownRequest{})
	code, ok := CodeFromError(err)
	is.True(ok)
	is.Equal(code, CodeSourceReaderNotStopped)

	// wait for Run to exit, teardown killed it
	<-runDone
}

func TestSourcePluginAdapter_Stop_WaitsForRun(t *testing.T) {
	is := is.New(t)
	ctrl := gomock.NewController(t)
	src := NewMockSource(ctrl)

	stopTimeout = time.Second
	defer func() {
		stopTimeout = time.Minute // reset
	}()

	srcPlugin := NewSourcePlugin(src, pconnector.PluginConfig{}, config.Parameters{}).(*sourcePluginAdapter)
	srcPlugin.state.Set(internal.StateConfigured) // Open expects state Configured

	want := opencdc.Record{
		Position: opencdc.Position("foo"),
	}

	src.EXPECT().Open(gomock.Any(), nil).Return(nil)

	// produce one record, then return ErrBackoffRetry
	src.EXPECT().ReadN(gomock.Any(), 1).Return(nil, ErrUnimplemented)
	r1 := src.EXPECT().Read(gomock.Any()).Return(want, nil)
	src.EXPECT().Read(gomock.Any()).Return(opencdc.Record{}, ErrBackoffRetry).After(r1.Call)

	ctx := context.Background()
	stream := NewInMemorySourceRunStream(ctx)

	// Open connector now
	_, err := srcPlugin.Open(ctx, pconnector.SourceOpenRequest{Position: nil})
	is.NoErr(err)

	// Run was not triggered yet, but we try to stop
	stopResp, err := srcPlugin.Stop(ctx, pconnector.SourceStopRequest{})
	is.True(errors.Is(err, context.DeadlineExceeded))
	is.Equal(nil, stopResp.LastPosition) // unexpected last position

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		err := srcPlugin.Run(ctx, stream)
		is.NoErr(err)
	}()

	// Stop should still be blocked because there is a pending record that was not read yet
	stopResp, err = srcPlugin.Stop(ctx, pconnector.SourceStopRequest{})
	is.True(errors.Is(err, context.DeadlineExceeded))
	is.Equal(nil, stopResp.LastPosition) // unexpected last position

	// fetch produced record
	clientStream := stream.Client()
	resp, err := clientStream.Recv()
	is.NoErr(err)
	is.Equal(resp, pconnector.SourceRunResponse{Records: []opencdc.Record{want}})

	// after this the connector can be stopped
	stopResp, err = srcPlugin.Stop(ctx, pconnector.SourceStopRequest{})
	is.NoErr(err)
	is.Equal(want.Position, stopResp.LastPosition) // unexpected last position

	// close stream
	stream.Close(io.EOF)

	// wait for Run to exit
	_, _, err = cchan.ChanOut[struct{}](runDone).RecvTimeout(ctx, time.Second)
	is.NoErr(err)
}

func TestSourcePluginAdapter_Teardown(t *testing.T) {
	is := is.New(t)
	ctrl := gomock.NewController(t)
	src := NewMockSource(ctrl)

	srcPlugin := NewSourcePlugin(src, pconnector.PluginConfig{}, config.Parameters{}).(*sourcePluginAdapter)
	srcPlugin.state.Set(internal.StateConfigured) // Open expects state Configured

	src.EXPECT().Open(gomock.Any(), nil).Return(nil)
	src.EXPECT().ReadN(gomock.Any(), 1).Return(nil, ErrUnimplemented)
	r1 := src.EXPECT().Read(gomock.Any()).Return(opencdc.Record{}, nil)
	src.EXPECT().Read(gomock.Any()).Return(opencdc.Record{}, ErrBackoffRetry).After(r1.Call)

	ctx := context.Background()
	stream := NewInMemorySourceRunStream(ctx)

	_, err := srcPlugin.Open(ctx, pconnector.SourceOpenRequest{Position: nil})
	is.NoErr(err)

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		err := srcPlugin.Run(ctx, stream)
		is.NoErr(err)
	}()

	// fetch one record from stream to ensure Run started
	clientStream := stream.Client()
	_, err = clientStream.Recv()
	is.NoErr(err)

	// stop the record producing goroutine
	_, err = srcPlugin.Stop(ctx, pconnector.SourceStopRequest{})
	is.NoErr(err)

	// teardown should block until the stream is closed and all acks were received
	teardownDone := make(chan struct{})
	go func() {
		defer close(teardownDone)
		_, err := srcPlugin.Teardown(ctx, pconnector.SourceTeardownRequest{})
		is.NoErr(err)
	}()

	select {
	case <-time.After(time.Millisecond * 10):
		// all good
	case <-teardownDone:
		is.Fail() // teardown should block until stream is closed
	}

	// close stream and unblock teardown
	src.EXPECT().Teardown(gomock.Any()).Return(nil)
	stream.Close(io.EOF)

	// wait for Teardown and Run to exit
	<-teardownDone
	<-runDone
}

func TestSourcePluginAdapter_LifecycleOnCreated(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	src := NewMockSource(ctrl)

	srcPlugin := NewSourcePlugin(src, pconnector.PluginConfig{}, config.Parameters{}).(*sourcePluginAdapter)

	wantCtx := internal.Enrich(ctx, pconnector.PluginConfig{})
	want := config.Config{"foo": "bar"}
	src.EXPECT().LifecycleOnCreated(wantCtx, want).Return(nil)

	req := pconnector.SourceLifecycleOnCreatedRequest{Config: want}
	_, err := srcPlugin.LifecycleOnCreated(ctx, req)
	is.NoErr(err)
}

func TestSourcePluginAdapter_LifecycleOnUpdated(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	src := NewMockSource(ctrl)

	srcPlugin := NewSourcePlugin(src, pconnector.PluginConfig{}, config.Parameters{}).(*sourcePluginAdapter)
	wantCtx := internal.Enrich(ctx, pconnector.PluginConfig{})

	wantBefore := config.Config{"foo": "bar"}
	wantAfter := config.Config{"foo": "baz"}
	src.EXPECT().LifecycleOnUpdated(wantCtx, wantBefore, wantAfter).Return(nil)

	req := pconnector.SourceLifecycleOnUpdatedRequest{
		ConfigBefore: wantBefore,
		ConfigAfter:  wantAfter,
	}
	_, err := srcPlugin.LifecycleOnUpdated(ctx, req)
	is.NoErr(err)
}

func TestSourcePluginAdapter_LifecycleOnDeleted(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	src := NewMockSource(ctrl)

	srcPlugin := NewSourcePlugin(src, pconnector.PluginConfig{}, config.Parameters{}).(*sourcePluginAdapter)

	wantCtx := internal.Enrich(ctx, pconnector.PluginConfig{})
	want := config.Config{"foo": "bar"}
	src.EXPECT().LifecycleOnDeleted(wantCtx, want).Return(nil)

	req := pconnector.SourceLifecycleOnDeletedRequest{Config: want}
	_, err := srcPlugin.LifecycleOnDeleted(ctx, req)
	is.NoErr(err)
}

// blockingSource blocks in ReadN until its context is cancelled.
type blockingSource struct {
	UnimplementedSource
}

func (blockingSource) Config() SourceConfig { return &struct{ UnimplementedSourceConfig }{} }
func (blockingSource) Open(context.Context, opencdc.Position) error {
	return nil
}

func (blockingSource) ReadN(ctx context.Context, _ int) ([]opencdc.Record, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestSourcePluginAdapter_Run_ParentCancelRace is a regression test for a data
// race in Run: tomb.WithContext starts a goroutine that kills the tomb when the
// parent context is done while the creating goroutine is still registering the
// derived context on the same tomb, unsynchronised. It triggers when the
// parent is already cancelled, or cancels while Run starts. Run must return
// once the parent context is cancelled, and must not race (run with -race).
func TestSourcePluginAdapter_Run_ParentCancelRace(t *testing.T) {
	run := func(t *testing.T, cancelBeforeRun bool) {
		is := is.New(t)
		srcPlugin := NewSourcePlugin(blockingSource{}, pconnector.PluginConfig{}, config.Parameters{}).(*sourcePluginAdapter)
		srcPlugin.state.Set(internal.StateConfigured) // Open expects state Configured

		_, err := srcPlugin.Open(context.Background(), pconnector.SourceOpenRequest{})
		is.NoErr(err)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stream := NewInMemorySourceRunStream(ctx)
		defer stream.Close(io.EOF)

		if cancelBeforeRun {
			cancel()
		} else {
			go cancel() // cancel concurrently with Run starting up
		}

		done := make(chan error, 1)
		go func() { done <- srcPlugin.Run(ctx, stream) }()

		select {
		case err := <-done:
			is.True(err != nil) // cancelled run reports the cancellation
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not return after the parent context was cancelled")
		}
	}

	// No goroutine started by Run (including the tomb's cancellation watcher)
	// may outlive it.
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	t.Run("already cancelled", func(t *testing.T) {
		for i := 0; i < 200; i++ {
			run(t, true)
		}
	})
	t.Run("cancelled concurrently", func(t *testing.T) {
		for i := 0; i < 200; i++ {
			run(t, false)
		}
	})
}

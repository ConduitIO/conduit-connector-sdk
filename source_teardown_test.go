// Copyright © 2026 Meroxa, Inc.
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
	"io"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-connector-protocol/pconnector"
	"github.com/conduitio/conduit-connector-sdk/internal"
	"github.com/matryer/is"
)

// setAdapterTimeouts shortens the source adapter's Teardown waits for one test.
// teardownTimeout is shortened too, so a build without the reader wait (v0.18.4)
// fails the assertions quickly instead of waiting a minute.
func setAdapterTimeouts(t *testing.T, readerExit, teardown time.Duration) {
	t.Helper()
	sourceReaderExitTimeout, teardownTimeout = readerExit, teardown
	t.Cleanup(func() {
		sourceReaderExitTimeout, teardownTimeout = defaultReaderExitTimeout, time.Minute
	})
}

// runPassthrough opens src behind the batch middleware with batching off
// (sdk.batch.size 0, sdk.batch.delay 0), runs it, and returns once the
// connector's ReadN is in flight. In this mode there is no read-ahead
// goroutine: the adapter's Run calls the connector's ReadN directly (#453).
func runPassthrough(t *testing.T, src *lifecycleSource) (*sourcePluginAdapter, *InMemorySourceRunStream, <-chan error) {
	t.Helper()
	mw := (&SourceWithBatch{resolved: &batchSettings{mode: batchModePassthrough}}).Wrap(src)
	a := NewSourcePlugin(mw, pconnector.PluginConfig{}, config.Parameters{}).(*sourcePluginAdapter)
	a.state.Set(internal.StateConfigured) // Open expects state Configured

	ctx := context.Background()
	if _, err := a.Open(ctx, pconnector.SourceOpenRequest{}); err != nil {
		t.Fatal(err)
	}
	stream := NewInMemorySourceRunStream(ctx)
	runErr := make(chan error, 1)
	go func() { runErr <- a.Run(ctx, stream) }()
	awaitClosed(t, src.readInFlightA, "read in flight")
	return a, stream, runErr
}

// A passthrough ReadN that ignores its context must not hang Teardown, and the
// connector's Teardown must not run beside it (#453). This is the contract
// v0.18.4 gave the read-ahead path, applied to Run's own read loop.
func TestSourcePluginAdapter_Teardown_BoundedWaitForStuckRead(t *testing.T) {
	is := is.New(t)
	setAdapterTimeouts(t, 50*time.Millisecond, 200*time.Millisecond)

	src := newLifecycleSource()
	release := make(chan struct{})
	src.wire(func(context.Context) error { <-release; return context.Canceled }) // ignores ctx
	a, stream, runErr := runPassthrough(t, src)

	// No Stop: Teardown on an error path is the case where nothing else
	// cancelled the read context.
	var err error
	withDeadline(t, "bounded Teardown", func() {
		_, err = a.Teardown(context.Background(), pconnector.SourceTeardownRequest{})
	})
	code, ok := CodeFromError(err)
	is.True(ok)
	is.Equal(code, CodeSourceReaderNotStopped)
	got, ok := CodeFromMessage(err.Error()) // what Conduit sees across gRPC
	is.True(ok)
	is.Equal(got, CodeSourceReaderNotStopped)
	is.Equal(src.tornDown.Load(), int32(0)) // the connector's Teardown did not run beside the live Read

	// Run returns the coded error instead of blocking on the stuck Read.
	select {
	case err := <-runErr:
		code, ok := CodeFromError(err)
		is.True(ok)
		is.Equal(code, CodeSourceReaderNotStopped)
	case <-time.After(testDeadline):
		t.Fatal("Run did not return after Teardown")
	}

	// Open after Teardown fails.
	_, err = a.Open(context.Background(), pconnector.SourceOpenRequest{})
	is.True(err != nil)

	// The caller's own deadline bounds the wait too.
	sourceReaderExitTimeout = time.Minute
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	withDeadline(t, "Teardown bounded by ctx", func() {
		_, err = a.Teardown(ctx, pconnector.SourceTeardownRequest{})
	})
	code, ok = CodeFromError(err)
	is.True(ok)
	is.Equal(code, CodeSourceReaderNotStopped)
	is.Equal(src.tornDown.Load(), int32(0))

	// Once the Read returns, Teardown can be retried and completes.
	close(release)
	stream.Close(io.EOF) // lets the ack loop exit, so Run's goroutines are done
	withDeadline(t, "retried Teardown", func() {
		_, err = a.Teardown(context.Background(), pconnector.SourceTeardownRequest{})
	})
	is.NoErr(err)
	is.Equal(src.tornDown.Load(), int32(1))
	is.Equal(src.readDuringTD.Load(), int32(0)) // no Read beside or after the connector's Teardown
}

// A passthrough ReadN that honours its context but takes a moment to return:
// Teardown, called without Stop, must cancel it, wait for it, and only then
// call the connector's Teardown.
func TestSourcePluginAdapter_Teardown_WaitsForInFlightRead(t *testing.T) {
	is := is.New(t)
	setAdapterTimeouts(t, 2*time.Second, 2*time.Second)

	src := newLifecycleSource()
	src.wire(func(ctx context.Context) error {
		<-ctx.Done()
		time.Sleep(20 * time.Millisecond) // still inside ReadN after cancellation
		return ctx.Err()
	})
	a, stream, runErr := runPassthrough(t, src)
	stream.Close(io.EOF) // the ack loop exits; the Read stays in flight

	var err error
	withDeadline(t, "Teardown", func() {
		_, err = a.Teardown(context.Background(), pconnector.SourceTeardownRequest{})
	})
	is.NoErr(err)
	is.Equal(src.tornDown.Load(), int32(1))
	is.Equal(src.readDuringTD.Load(), int32(0))
	is.Equal(src.inRead.Load(), int32(0))

	select {
	case err := <-runErr:
		is.NoErr(err) // a cancelled Read is a clean stop
	case <-time.After(testDeadline):
		t.Fatal("Run did not return after Teardown")
	}
}

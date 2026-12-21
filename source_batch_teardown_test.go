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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
)

// lifecycleSource records how the connector is called around Teardown, so a
// test can state the invariant directly: the connector never sees Read or ReadN
// while, or after, its own Teardown runs.
type lifecycleSource struct {
	scriptSource

	inRead        atomic.Int32 // calls currently inside Read/ReadN
	reads         atomic.Int32 // total Read/ReadN calls
	opened        atomic.Int32
	tornDown      atomic.Int32
	readDuringTD  atomic.Int32 // Read/ReadN calls that overlapped a Teardown
	teardownSeen  atomic.Bool
	readInFlightA chan struct{} // closed when the first read is in flight
	once          atomic.Bool

	openFn        func(ctx context.Context) error // optional; runs inside Open
	inOpen        atomic.Int32
	openInFlightA chan struct{}
	openOnce      atomic.Bool
	tdDuringOpen  atomic.Int32 // connector Teardowns that overlapped Open
}

func newLifecycleSource() *lifecycleSource {
	return &lifecycleSource{readInFlightA: make(chan struct{}), openInFlightA: make(chan struct{})}
}

func (l *lifecycleSource) Open(ctx context.Context, _ opencdc.Position) error {
	l.opened.Add(1)
	l.inOpen.Add(1)
	defer l.inOpen.Add(-1)
	if l.openOnce.CompareAndSwap(false, true) {
		close(l.openInFlightA)
	}
	if l.openFn != nil {
		return l.openFn(ctx)
	}
	return nil
}

func (l *lifecycleSource) Teardown(context.Context) error {
	l.teardownSeen.Store(true)
	if l.inOpen.Load() > 0 {
		l.tdDuringOpen.Add(1) // Teardown beside a live Open
	}
	if l.inRead.Load() > 0 {
		l.readDuringTD.Add(1) // Teardown beside a live Read
	}
	l.tornDown.Add(1)
	return nil
}

// enter and exit bracket one Read/ReadN call.
func (l *lifecycleSource) enter() {
	l.reads.Add(1)
	l.inRead.Add(1)
	if l.teardownSeen.Load() {
		l.readDuringTD.Add(1) // Read after the connector's Teardown
	}
	if l.once.CompareAndSwap(false, true) {
		close(l.readInFlightA)
	}
}
func (l *lifecycleSource) exit() { l.inRead.Add(-1) }

func (l *lifecycleSource) wire(readN func(context.Context) error) {
	l.readN = func(ctx context.Context, _ int) ([]opencdc.Record, error) {
		l.enter()
		defer l.exit()
		return nil, readN(ctx)
	}
}

func openLifecycle(t *testing.T, src Source, timeout time.Duration) *sourceWithBatch {
	t.Helper()
	// context.Background(): the caller never cancels the Open context, which is
	// the case the issue describes. Only Teardown can stop the reader.
	mw := (&SourceWithBatch{resolved: &batchSettings{size: 2, mode: batchModeAdaptive}}).Wrap(src).(*sourceWithBatch)
	mw.readerExitTimeout = timeout
	if err := mw.Open(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	return mw
}

func awaitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(testDeadline):
		t.Fatalf("%s did not happen within %s", what, testDeadline)
	}
}

// A Read that honours its context but takes a moment to return: Teardown must
// cancel it, wait for it, and only then call the connector's Teardown.
func TestSourceWithBatch_Teardown_WaitsForInFlightRead(t *testing.T) {
	for _, path := range []string{"ReadN", "Read"} {
		t.Run(path, func(t *testing.T) {
			is := is.New(t)
			src := newLifecycleSource()
			slowReturn := func(ctx context.Context) error {
				<-ctx.Done()
				time.Sleep(100 * time.Millisecond) // still inside the connector when Teardown would otherwise proceed
				return ctx.Err()
			}
			if path == "ReadN" {
				src.wire(slowReturn)
			} else {
				src.read = func(ctx context.Context) (opencdc.Record, error) {
					src.enter()
					defer src.exit()
					return opencdc.Record{}, slowReturn(ctx)
				}
			}
			mw := openLifecycle(t, src, 0)
			awaitClosed(t, src.readInFlightA, "read in flight")

			withDeadline(t, "Teardown", func() { is.NoErr(mw.Teardown(context.Background())) })

			is.Equal(src.tornDown.Load(), int32(1))
			is.Equal(src.readDuringTD.Load(), int32(0)) // Read never overlapped the connector's Teardown
			is.Equal(src.inRead.Load(), int32(0))
			readsAtTeardown := src.reads.Load()
			time.Sleep(50 * time.Millisecond)
			is.Equal(src.reads.Load(), readsAtTeardown) // and none started after it
		})
	}
}

// Teardown that runs before any read goroutine started: a torn-down source must
// not start one, in particular not the Read fallback runReadN starts when the
// connector reports ReadN unimplemented.
func TestSourceWithBatch_Teardown_BeforeReaderStarts(t *testing.T) {
	is := is.New(t)
	src := newLifecycleSource()
	var reads atomic.Int32
	// ReadN blocks until the test releases it, then reports that it is
	// unimplemented, so runReadN decides to start the Read fallback after
	// Teardown has begun.
	gate := make(chan struct{})
	src.readN = func(context.Context, int) ([]opencdc.Record, error) {
		src.enter()
		defer src.exit()
		<-gate
		return nil, ErrUnimplemented
	}
	src.read = func(context.Context) (opencdc.Record, error) {
		reads.Add(1)
		return opencdc.Record{}, context.Canceled
	}
	mw := openLifecycle(t, src, 0)
	awaitClosed(t, src.readInFlightA, "ReadN in flight")

	tdErr := make(chan error, 1)
	go func() { tdErr <- mw.Teardown(context.Background()) }()
	withDeadline(t, "Teardown to begin", func() {
		for !mw.isStopping() {
			time.Sleep(time.Millisecond)
		}
	})
	close(gate)
	withDeadline(t, "Teardown", func() { is.NoErr(<-tdErr) })
	time.Sleep(50 * time.Millisecond)

	is.Equal(reads.Load(), int32(0)) // Read was never called on a torn-down source
	is.Equal(src.tornDown.Load(), int32(1))
}

// Open after Teardown must fail, not leave a source with no reader that
// collect would wait on forever.
func TestSourceWithBatch_Teardown_BeforeOpen(t *testing.T) {
	is := is.New(t)
	src := newLifecycleSource()
	src.wire(func(context.Context) error { return nil })
	mw := (&SourceWithBatch{resolved: &batchSettings{size: 2, mode: batchModeAdaptive}}).Wrap(src).(*sourceWithBatch)

	is.NoErr(mw.Teardown(context.Background()))
	is.True(mw.Open(context.Background(), nil) != nil)
	time.Sleep(20 * time.Millisecond)

	is.Equal(src.opened.Load(), int32(0))
	is.Equal(src.reads.Load(), int32(0))
}

// A Read that ignores its context must not hang Teardown, and the connector's
// Teardown must not run beside it.
func TestSourceWithBatch_Teardown_BoundedWaitReturnsCode(t *testing.T) {
	is := is.New(t)
	src := newLifecycleSource()
	release := make(chan struct{})
	src.wire(func(context.Context) error { <-release; return nil }) // ignores ctx
	mw := openLifecycle(t, src, 50*time.Millisecond)
	awaitClosed(t, src.readInFlightA, "read in flight")

	var err error
	withDeadline(t, "bounded Teardown", func() { err = mw.Teardown(context.Background()) })

	code, ok := CodeFromError(err)
	is.True(ok)
	is.Equal(code, CodeSourceReaderNotStopped)
	got, ok := CodeFromMessage(err.Error())
	is.True(ok)
	is.Equal(got, CodeSourceReaderNotStopped)
	is.Equal(src.tornDown.Load(), int32(0)) // the connector's Teardown did not run beside the live Read

	// The caller's own deadline bounds the wait too.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err = mw.Teardown(ctx)
	code, ok = CodeFromError(err)
	is.True(ok)
	is.Equal(code, CodeSourceReaderNotStopped)
	is.Equal(src.tornDown.Load(), int32(0))

	// Once the Read returns, Teardown can be retried and completes.
	close(release)
	withDeadline(t, "retried Teardown", func() { is.NoErr(mw.Teardown(context.Background())) })
	is.Equal(src.tornDown.Load(), int32(1))
	is.Equal(src.readDuringTD.Load(), int32(0))
}

// A Teardown that arrives while the connector's Open is running must cancel the
// Open context and wait for Open to return before the connector's Teardown.
func TestSourceWithBatch_Teardown_WaitsForInFlightOpen(t *testing.T) {
	is := is.New(t)
	src := newLifecycleSource()
	src.openFn = func(ctx context.Context) error {
		<-ctx.Done() // honours its context, but takes a moment to return
		time.Sleep(100 * time.Millisecond)
		return ctx.Err()
	}
	mw := (&SourceWithBatch{resolved: &batchSettings{size: 2, mode: batchModeAdaptive}}).Wrap(src).(*sourceWithBatch)

	openErr := make(chan error, 1)
	go func() { openErr <- mw.Open(context.Background(), nil) }() // never cancelled by the caller
	awaitClosed(t, src.openInFlightA, "Open in flight")

	withDeadline(t, "Teardown", func() { is.NoErr(mw.Teardown(context.Background())) })

	is.Equal(src.tdDuringOpen.Load(), int32(0)) // Teardown never overlapped Open
	is.Equal(src.tornDown.Load(), int32(1))     // the connector is still torn down
	withDeadline(t, "Open to return", func() { is.True(<-openErr != nil) })
	is.Equal(src.reads.Load(), int32(0))
}

// An Open that ignores its context: Teardown is bounded, returns the code and
// does not call the connector's Teardown beside the live Open.
func TestSourceWithBatch_Teardown_BoundedWaitForStuckOpen(t *testing.T) {
	is := is.New(t)
	src := newLifecycleSource()
	release := make(chan struct{})
	src.openFn = func(context.Context) error { <-release; return nil } // ignores ctx
	mw := (&SourceWithBatch{resolved: &batchSettings{size: 2, mode: batchModeAdaptive}}).Wrap(src).(*sourceWithBatch)
	mw.readerExitTimeout = 50 * time.Millisecond

	openErr := make(chan error, 1)
	go func() { openErr <- mw.Open(context.Background(), nil) }()
	awaitClosed(t, src.openInFlightA, "Open in flight")

	var err error
	withDeadline(t, "bounded Teardown", func() { err = mw.Teardown(context.Background()) })
	code, ok := CodeFromError(err)
	is.True(ok)
	is.Equal(code, CodeSourceReaderNotStopped)
	is.Equal(src.tornDown.Load(), int32(0))

	close(release)
	withDeadline(t, "Open to return", func() { is.True(<-openErr != nil) }) // Teardown began, so the Open reports it instead of starting a reader
	withDeadline(t, "retried Teardown", func() { is.NoErr(mw.Teardown(context.Background())) })
	is.Equal(src.tdDuringOpen.Load(), int32(0))
	is.Equal(src.tornDown.Load(), int32(1))
	is.Equal(src.reads.Load(), int32(0))
}

// Open and Teardown from different goroutines share cancelRead and the stop
// state. Run under -race: unsynchronised access is reported.
func TestSourceWithBatch_OpenTeardownConcurrent(t *testing.T) {
	for range 200 {
		src := newLifecycleSource()
		src.wire(func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
		mw := (&SourceWithBatch{resolved: &batchSettings{size: 2, mode: batchModeAdaptive}}).Wrap(src).(*sourceWithBatch)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); _ = mw.Open(context.Background(), nil) }()
		go func() { defer wg.Done(); _ = mw.Teardown(context.Background()) }()
		withDeadline(t, "Open/Teardown", wg.Wait)
		// A second Teardown settles whichever order won, and the connector is
		// never torn down beside Open or a read.
		withDeadline(t, "Teardown", func() { _ = mw.Teardown(context.Background()) })
		if src.tdDuringOpen.Load() != 0 || src.readDuringTD.Load() != 0 {
			t.Fatalf("overlap: teardown during open=%d, read during teardown=%d", src.tdDuringOpen.Load(), src.readDuringTD.Load())
		}
	}
}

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

//go:generate mockgen -typed -destination=mock_source_test.go -self_package=github.com/conduitio/conduit-connector-sdk -package=sdk -write_package_comment=false . Source

package sdk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/conduitio/conduit-commons/cchan"
	"github.com/conduitio/conduit-commons/ccontext"
	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/csync"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-protocol/pconnector"
	"github.com/conduitio/conduit-connector-sdk/internal"
	"github.com/jpillora/backoff"
	"gopkg.in/tomb.v2"
)

var (
	// TODO make the timeout configurable (https://github.com/ConduitIO/conduit/issues/183)
	stopTimeout     = time.Minute
	teardownTimeout = time.Minute
	// destinationTeardownTimeout bounds how long the destination adapter's
	// Teardown waits for a running Write to return. After it expires the
	// connector's Teardown is called while the Write is still running, and
	// that Write is not acked. A variable so tests can shorten it.
	destinationTeardownTimeout = time.Minute
	// sourceReaderExitTimeout bounds how long the source adapter's Teardown
	// waits for Run's read loop to leave the connector's Read/ReadN after
	// cancelling its context. It matches the batch middleware's bound
	// ([defaultReaderExitTimeout]). A variable so tests can shorten it.
	sourceReaderExitTimeout = defaultReaderExitTimeout
)

// Source fetches records from 3rd party resources and sends them to Conduit.
// All implementations must embed UnimplementedSource for forward compatibility.
type Source interface {
	// Config returns the configuration that the source expects. It should return
	// a pointer to a struct that contains all the configuration keys that the
	// source expects. The struct should be annotated with the necessary
	// validation tags. The value should be a pointer to allow the SDK to
	// populate it using the values from the configuration.
	//
	// The returned SourceConfig should contain all the configuration keys that
	// the source expects, including middleware fields (see
	// [DefaultSourceMiddleware]).
	Config() SourceConfig

	// Open is called after Configure to signal the plugin it can prepare to
	// start producing records. If needed, the plugin should open connections in
	// this function. The position parameter will contain the position of the
	// last record that was successfully processed, Source should therefore
	// start producing records after this position. The context passed to Open
	// will be cancelled once the plugin receives a stop signal from Conduit.
	Open(context.Context, opencdc.Position) error

	// Read returns a new Record and is supposed to block until there is either
	// a new record or the context gets cancelled. It can also return the error
	// ErrBackoffRetry to signal to the SDK it should call Read again with a
	// backoff retry.
	// If Read receives a cancelled context or the context is cancelled while
	// Read is running it must stop retrieving new records from the source
	// system and start returning records that have already been buffered. If
	// there are no buffered records left Read must return the context error to
	// signal a graceful stop. If Read returns ErrBackoffRetry while the context
	// is cancelled it will also signal that there are no records left and Read
	// won't be called again.
	// After Read returns an error the function won't be called again (except if
	// the error is ErrBackoffRetry, as mentioned above).
	// Read can be called concurrently with Ack.
	Read(context.Context) (opencdc.Record, error)

	// ReadN is the same as Read, but returns a batch of records. The connector
	// is expected to return at most n records. If there are fewer records
	// available, it should return all of them. If there are no records available
	// it should block until there are records available or the context is
	// cancelled. If the context is cancelled while ReadN is running, it should
	// return the context error.
	//
	// Ownership: once ReadN returns, the returned records belong to the SDK.
	// The connector must not modify them, or the memory they reference
	// (positions, metadata maps, key and payload bytes), in a later call or
	// from another goroutine. The SDK may still be sending or processing a
	// batch while it calls ReadN again, for example when batching is enabled
	// (sdk.batch.size, sdk.batch.delay). The SDK copies the returned slice, so
	// reusing the slice itself is safe, but it does not copy what the records
	// point to: allocate a new position, metadata map and data buffers for
	// every record instead of reusing them. The same applies to Read.
	ReadN(context.Context, int) ([]opencdc.Record, error)

	// Ack signals to the implementation that the record with the supplied
	// position was successfully processed. This method might be called after
	// the context of Read is already cancelled, since there might be
	// outstanding acks that need to be delivered. When Teardown is called it is
	// guaranteed there won't be any more calls to Ack.
	// Ack can be called concurrently with Read.
	Ack(context.Context, opencdc.Position) error

	// Teardown signals to the plugin that there will be no more calls to any
	// other function. After Teardown returns, the plugin should be ready for a
	// graceful shutdown.
	Teardown(context.Context) error

	// -- Lifecycle events -----------------------------------------------------

	// LifecycleOnCreated is called after Configure and before Open when the
	// connector is run for the first time. This call will be skipped if the
	// connector was already started before. This method can be used to do some
	// initialization that needs to happen only once in the lifetime of a
	// connector (e.g. create a logical replication slot). Anything that the
	// connector creates in this method is considered to be owned by this
	// connector and should be cleaned up in LifecycleOnDeleted.
	LifecycleOnCreated(ctx context.Context, config config.Config) error
	// LifecycleOnUpdated is called after Configure and before Open when the
	// connector configuration has changed since the last run. This call will be
	// skipped if the connector configuration did not change. It can be used to
	// update anything that was initialized in LifecycleOnCreated, in case the
	// configuration change affects it.
	LifecycleOnUpdated(ctx context.Context, configBefore, configAfter config.Config) error
	// LifecycleOnDeleted is called when the connector was deleted.
	// This method can be used to clean up anything that was initialized in LifecycleOnCreated.
	// It will be the only method that is called in that case, i.e. Configure() and Open()
	// won't be called. The implementation needs to manually parse the configuration if needed.
	LifecycleOnDeleted(ctx context.Context, config config.Config) error

	mustEmbedUnimplementedSource()
}

// SourceConfig represents the configuration containing all configuration keys
// that a source expects. The type needs to implement [Validatable], which will
// be used to automatically validate the config when configuring the connector.
type SourceConfig interface {
	Validatable

	mustEmbedUnimplementedSourceConfig()
}

// NewSourcePlugin takes a Source and wraps it into an adapter that converts it
// into a pconnector.SourcePlugin. If the Source is nil it will wrap
// UnimplementedSource instead.
func NewSourcePlugin(impl Source, cfg pconnector.PluginConfig, parameters config.Parameters) pconnector.SourcePlugin {
	if impl == nil {
		// prevent nil pointers
		impl = UnimplementedSource{}
	}

	return &sourcePluginAdapter{
		impl:       impl,
		cfg:        cfg,
		parameters: parameters,
	}
}

type sourcePluginAdapter struct {
	impl       Source
	cfg        pconnector.PluginConfig
	parameters config.Parameters

	state internal.ConnectorStateWatcher

	// readDone will be closed after runRead stops running.
	readDone chan struct{}

	// lastPosition stores the position of the last record sent to Conduit.
	lastPosition opencdc.Position

	openCancel context.CancelFunc
	readCancel context.CancelFunc
	t          *tomb.Tomb
}

func (a *sourcePluginAdapter) Configure(ctx context.Context, req pconnector.SourceConfigureRequest) (pconnector.SourceConfigureResponse, error) {
	ctx = internal.Enrich(ctx, a.cfg)

	err := a.state.DoWithLock(ctx, internal.DoWithLockOptions{
		ExpectedStates:       []internal.ConnectorState{internal.StateInitial},
		StateBefore:          internal.StateConfiguring,
		StateAfter:           internal.StateConfigured,
		WaitForExpectedState: false,
	}, func(_ internal.ConnectorState) error {
		cfg := a.impl.Config()
		err := Util.ParseConfig(ctx, req.Config, cfg, a.parameters)
		if err != nil {
			return fmt.Errorf("failed to parse configuration: %w", err)
		}

		return nil
	})

	return pconnector.SourceConfigureResponse{}, err
}

func (a *sourcePluginAdapter) Open(ctx context.Context, req pconnector.SourceOpenRequest) (pconnector.SourceOpenResponse, error) {
	ctx = internal.Enrich(ctx, a.cfg)

	err := a.state.DoWithLock(ctx, internal.DoWithLockOptions{
		ExpectedStates:       []internal.ConnectorState{internal.StateConfigured},
		StateBefore:          internal.StateStarting,
		StateAfter:           internal.StateStarted,
		WaitForExpectedState: false,
	}, func(_ internal.ConnectorState) error {
		// detach context, so we can control when it's canceled
		ctxOpen := ccontext.Detach(ctx)
		ctxOpen, a.openCancel = context.WithCancel(ctxOpen)

		startDone := make(chan struct{})
		defer close(startDone)
		go func() {
			// for duration of the Start call we propagate the cancellation of ctx to
			// ctxOpen, after Start returns we decouple the context and let it live
			// until the plugin should stop running
			select {
			case <-ctx.Done():
				a.openCancel()
			case <-startDone:
				// start finished before ctx was canceled, leave context open
			}
		}()

		return a.impl.Open(ctxOpen, req.Position)
	})

	return pconnector.SourceOpenResponse{}, err
}

func (a *sourcePluginAdapter) Run(ctx context.Context, stream pconnector.SourceRunStream) (err error) {
	ctx = internal.Enrich(ctx, a.cfg)

	err = a.state.DoWithLock(ctx, internal.DoWithLockOptions{
		ExpectedStates:       []internal.ConnectorState{internal.StateStarted},
		StateBefore:          internal.StateInitiatingRun,
		StateAfter:           internal.StateRunning,
		WaitForExpectedState: false,
	}, func(_ internal.ConnectorState) error {
		t, ctx := newRunTomb(ctx)
		readCtx, readCancel := context.WithCancel(ctx)

		a.t = t
		a.readCancel = readCancel
		a.readDone = make(chan struct{})

		// runRead must not run before both goroutines are registered on the
		// tomb. If the connector's first Read returns immediately with an error
		// (e.g. a policy refusal or a configuration error), runRead can return
		// before the t.Go(runAck) call below, dropping the tomb's alive count
		// to 0 and closing its Dead channel; the t.Go(runAck) call then panics
		// with "tomb.Go called after all goroutines terminated". Gating runRead
		// on start — closed only after runAck is registered — guarantees
		// alive >= 1 for the entire registration window, so the tomb cannot die
		// in between the two t.Go calls.
		start := make(chan struct{})
		t.Go(func() error {
			defer close(a.readDone)
			<-start
			return a.runRead(readCtx, stream.Server())
		})
		t.Go(func() error {
			return a.runAck(ctx, stream.Server())
		})
		close(start)
		return nil
	})
	if err != nil {
		return err
	}

	defer func() {
		if err != nil {
			a.state.Set(internal.StateErrored)
		} else {
			a.state.Set(internal.StateStopped)
		}
	}()

	<-a.t.Dying() // stop as soon as it's dying
	return a.t.Err()
}

// newRunTomb returns a tomb that is killed when parent is cancelled, and a
// context derived from parent that is cancelled when either the parent is
// cancelled or the tomb starts dying.
//
// It replaces tomb.WithContext, which has a data race: it starts a goroutine
// that calls Kill when parent is done while the creating goroutine is still
// running addChild, which reads the tomb's reason without holding its lock.
// With an already (or concurrently) cancelled parent both run at once. Here
// the tomb is never touched outside of Kill, which is synchronised.
func newRunTomb(parent context.Context) (*tomb.Tomb, context.Context) {
	t := new(tomb.Tomb)
	ctx, cancel := context.WithCancel(parent)
	// The goroutine is deliberately not registered with t.Go: it must not keep
	// the tomb alive once the tracked goroutines are done. It exits as soon as
	// the tomb is dying, which is also what happens when Kill is called here.
	go func() {
		defer cancel()
		select {
		case <-t.Dying():
		case <-parent.Done():
			t.Kill(parent.Err())
		}
	}()
	return t, ctx
}

func (a *sourcePluginAdapter) runRead(ctx context.Context, stream pconnector.SourceRunStreamServer) error {
	// TODO make backoff params configurable (https://github.com/ConduitIO/conduit/issues/184)
	b := &backoff.Backoff{
		Factor: 2,
		Min:    time.Millisecond * 100,
		Max:    time.Second * 5,
	}

	batching := true
	readFn := a.impl.ReadN

	for {
		recs, err := readFn(ctx, 1) // default is to read 1 record, the batch middleware can override it
		if err != nil {
			switch {
			case errors.Is(err, ErrBackoffRetry):
				// the plugin wants us to retry reading later
				_, _, err := cchan.ChanOut[time.Time](time.After(b.Duration())).Recv(ctx)
				if err != nil {
					//nolint:nilerr // The plugin is using the SDK for long-polling
					// and relying on the SDK to check for a cancelled context.
					return nil
				}
				continue

			case errors.Is(err, context.Canceled):
				return nil // not an actual error

			case errors.Is(err, ErrUnimplemented) && batching:
				Logger(ctx).Info().Msg("source does not support batch reads, falling back to single reads")

				// the plugin doesn't support batch reads, fallback to single reads
				readFn = func(ctx context.Context, _ int) ([]opencdc.Record, error) {
					rec, err := a.impl.Read(ctx)
					if err != nil {
						return nil, err
					}
					return []opencdc.Record{rec}, nil
				}
				batching = false
				continue

			default:
				return fmt.Errorf("read plugin error: %w", err)
			}
		}

		if len(recs) == 0 {
			continue
		}

		err = stream.Send(pconnector.SourceRunResponse{Records: recs})
		if err != nil {
			return fmt.Errorf("read stream error: %w", err)
		}
		a.lastPosition = recs[len(recs)-1].Position // store last sent position

		// reset backoff retry
		b.Reset()
	}
}

func (a *sourcePluginAdapter) runAck(ctx context.Context, stream pconnector.SourceRunStreamServer) error {
	for {
		batch, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil // stream is closed, not an error
			}
			return fmt.Errorf("ack stream error: %w", err)
		}

		for _, ack := range batch.AckPositions {
			err = a.impl.Ack(ctx, ack)
			// implementing Ack is optional
			if err != nil && !errors.Is(err, ErrUnimplemented) {
				return fmt.Errorf("ack plugin error: %w", err)
			}
		}
	}
}

func (a *sourcePluginAdapter) Stop(ctx context.Context, _ pconnector.SourceStopRequest) (pconnector.SourceStopResponse, error) {
	ctx = internal.Enrich(ctx, a.cfg)

	ctx, cancel := context.WithTimeout(ctx, stopTimeout)
	defer cancel()

	err := a.state.DoWithLock(ctx, internal.DoWithLockOptions{
		ExpectedStates: []internal.ConnectorState{
			internal.StateRunning, internal.StateStopping, internal.StateTornDown, internal.StateErrored,
		},
		StateBefore:          internal.StateInitiatingStop,
		StateAfter:           internal.StateStopping,
		WaitForExpectedState: true, // wait for one of the expected states
	}, func(state internal.ConnectorState) error {
		if state != internal.StateRunning {
			// stop already executed or we errored out, in any case we don't do anything
			Logger(ctx).Warn().Str("state", state.String()).Msg("connector state is not \"Running\", skipping stop")
			return nil
		}

		// stop reading new messages
		a.openCancel()
		a.readCancel()
		return nil
	})
	if err != nil {
		return pconnector.SourceStopResponse{}, fmt.Errorf("failed to stop connector: %w", err)
	}

	Logger(ctx).Debug().Msg("waiting for Read to stop running ...")
	// wait for read to actually stop running with a timeout, in case the
	// connector gets stuck
	_, _, err = cchan.ChanOut[struct{}](a.readDone).Recv(ctx)
	if err != nil {
		Logger(ctx).Warn().Err(err).Msg("failed to wait for Read to stop running")
		return pconnector.SourceStopResponse{}, fmt.Errorf("failed to stop connector: %w", err)
	}

	Logger(ctx).Debug().Msg("stop successful")
	return pconnector.SourceStopResponse{
		LastPosition: a.lastPosition,
	}, nil
}

func (a *sourcePluginAdapter) Teardown(ctx context.Context, _ pconnector.SourceTeardownRequest) (pconnector.SourceTeardownResponse, error) {
	ctx = internal.Enrich(ctx, a.cfg)

	err := a.state.DoWithLock(ctx, internal.DoWithLockOptions{
		ExpectedStates: nil, // Teardown can be called from any state
		StateBefore:    internal.StateTearingDown,
		StateAfter:     internal.StateTornDown,
	}, func(internal.ConnectorState) error {
		// cancel open and read context, in case Stop was not called (can happen in
		// case the stop was triggered by an error)
		// teardown can be called without "open" or "read" being called previously
		// e.g. when Conduit is validating a connector configuration,
		// it will call "configure" and then "teardown".
		if a.openCancel != nil {
			a.openCancel()
		}
		// guard: teardown-cancels-run-read tests=^TestSourcePluginAdapter_Teardown_WaitsForInFlightRead
		if a.readCancel != nil {
			a.readCancel()
		}

		// Invariant 3: the connector never sees Read or ReadN concurrently
		// with, or after, its own Teardown. In passthrough mode
		// (sdk.batch.size 0, sdk.batch.delay 0), or without the batch
		// middleware, runRead calls the connector's ReadN/Read directly, so
		// wait for it to return. The wait is bounded like the batch
		// middleware's: when it expires, return CodeSourceReaderNotStopped and
		// do NOT call the connector's Teardown beside the live Read. Records
		// that Read returns afterwards are never acked and replay from the
		// last acked position.
		// guard: teardown-skips-connector-on-stuck-read tests=^TestSourcePluginAdapter_(Teardown_BoundedWaitForStuckRead|Run_Stuck)$
		if err := a.waitForRead(ctx); err != nil {
			Logger(ctx).Error().Err(err).
				Str("code", CodeSourceReaderNotStopped).
				Msg("Read did not return after its context was cancelled, skipping the connector's Teardown")
			// Release Run so it returns the coded error to the caller instead
			// of blocking on a Read that may never return.
			a.t.Kill(err)
			return err
		}

		var waitErr error
		if a.t != nil {
			waitErr = a.waitForRun(ctx, teardownTimeout) // wait for Run to stop running
			if waitErr != nil {
				// just log error and continue to call Teardown to keep guarantee
				Logger(ctx).Warn().Err(waitErr).Msg("failed to wait for Run to stop running")
				// kill tomb to release Run
				a.t.Kill(errors.New("forceful teardown"))
			}
		}

		err := a.impl.Teardown(ctx)
		if err == nil {
			err = waitErr
		}
		return err
	})

	return pconnector.SourceTeardownResponse{}, err
}

func (a *sourcePluginAdapter) LifecycleOnCreated(ctx context.Context, req pconnector.SourceLifecycleOnCreatedRequest) (pconnector.SourceLifecycleOnCreatedResponse, error) {
	ctx = internal.Enrich(ctx, a.cfg)

	return pconnector.SourceLifecycleOnCreatedResponse{}, a.impl.LifecycleOnCreated(ctx, req.Config)
}

func (a *sourcePluginAdapter) LifecycleOnUpdated(ctx context.Context, req pconnector.SourceLifecycleOnUpdatedRequest) (pconnector.SourceLifecycleOnUpdatedResponse, error) {
	ctx = internal.Enrich(ctx, a.cfg)

	return pconnector.SourceLifecycleOnUpdatedResponse{}, a.impl.LifecycleOnUpdated(ctx, req.ConfigBefore, req.ConfigAfter)
}

func (a *sourcePluginAdapter) LifecycleOnDeleted(ctx context.Context, req pconnector.SourceLifecycleOnDeletedRequest) (pconnector.SourceLifecycleOnDeletedResponse, error) {
	ctx = internal.Enrich(ctx, a.cfg)

	return pconnector.SourceLifecycleOnDeletedResponse{}, a.impl.LifecycleOnDeleted(ctx, req.Config)
}

// waitForRead returns nil once Run's read loop has exited (or Run never
// started it), or a [CodeSourceReaderNotStopped] error when
// sourceReaderExitTimeout or ctx expires first. Callers cancel the read
// context first.
func (a *sourcePluginAdapter) waitForRead(ctx context.Context) error {
	if a.readDone == nil {
		return nil // Run was never called
	}
	return waitReaderExit(ctx, a.readDone, sourceReaderExitTimeout)
}

// waitForRun returns once the Run function returns or the context gets
// cancelled, whichever happens first. If the context gets cancelled the context
// error will be returned.
func (a *sourcePluginAdapter) waitForRun(ctx context.Context, timeout time.Duration) error {
	// wait for all acks to be sent back to Conduit, stop waiting if context
	// gets cancelled or timeout is reached
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return csync.Run(
		ctx,
		func() { _ = a.t.Wait() }, // ignore tomb error, it will be returned in Run anyway
	)
}

// SourceUtil provides utility methods for implementing a source. Use it by
// calling Util.Source.*.
type SourceUtil struct{}

// NewRecordCreate can be used to instantiate a record with OperationCreate.
func (SourceUtil) NewRecordCreate(
	position opencdc.Position,
	metadata opencdc.Metadata,
	key opencdc.Data,
	payload opencdc.Data,
) opencdc.Record {
	if metadata == nil {
		metadata = make(map[string]string)
	}
	metadata.SetReadAt(time.Now())
	return opencdc.Record{
		Position:  position,
		Operation: opencdc.OperationCreate,
		Metadata:  metadata,
		Key:       key,
		Payload: opencdc.Change{
			After: payload,
		},
	}
}

// NewRecordSnapshot can be used to instantiate a record with OperationSnapshot.
func (SourceUtil) NewRecordSnapshot(
	position opencdc.Position,
	metadata opencdc.Metadata,
	key opencdc.Data,
	payload opencdc.Data,
) opencdc.Record {
	if metadata == nil {
		metadata = make(map[string]string)
	}
	metadata.SetReadAt(time.Now())
	return opencdc.Record{
		Position:  position,
		Operation: opencdc.OperationSnapshot,
		Metadata:  metadata,
		Key:       key,
		Payload: opencdc.Change{
			After: payload,
		},
	}
}

// NewRecordUpdate can be used to instantiate a record with OperationUpdate.
func (SourceUtil) NewRecordUpdate(
	position opencdc.Position,
	metadata opencdc.Metadata,
	key opencdc.Data,
	payloadBefore opencdc.Data,
	payloadAfter opencdc.Data,
) opencdc.Record {
	if metadata == nil {
		metadata = make(map[string]string)
	}
	metadata.SetReadAt(time.Now())
	return opencdc.Record{
		Position:  position,
		Operation: opencdc.OperationUpdate,
		Metadata:  metadata,
		Key:       key,
		Payload: opencdc.Change{
			Before: payloadBefore,
			After:  payloadAfter,
		},
	}
}

// NewRecordDelete can be used to instantiate a record with OperationDelete.
func (SourceUtil) NewRecordDelete(
	position opencdc.Position,
	metadata opencdc.Metadata,
	key opencdc.Data,
	payloadBefore opencdc.Data,
) opencdc.Record {
	if metadata == nil {
		metadata = make(map[string]string)
	}
	metadata.SetReadAt(time.Now())
	return opencdc.Record{
		Position:  position,
		Operation: opencdc.OperationDelete,
		Metadata:  metadata,
		Key:       key,
		Payload: opencdc.Change{
			Before: payloadBefore,
		},
	}
}

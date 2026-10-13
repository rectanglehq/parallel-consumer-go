package parallelconsumer

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

const processorShutdownTimeout = 10 * time.Second

type batchCompletion[K, V any] struct {
	batch *scheduledBatch[K, V]
	err   error
	ended time.Time
}

type processorImpl[K, V any] struct {
	options       Options[K, V]
	poller        *consumerPoller[K, V]
	scheduler     *workScheduler[K, V]
	bufferLimit   int
	loadFactor    *LoadFactor
	mu            sync.Mutex
	partitions    map[TopicPartition]*partitionProgress
	commitGuard   sync.Mutex
	completions   chan batchCompletion[K, V]
	notify        chan struct{}
	runStarted    atomic.Bool
	closed        atomic.Bool
	paused        atomic.Bool
	autoPaused    bool
	activeBatches int
	activeRecords int
	runCancel     context.CancelFunc
	runDone       chan struct{}
}

// NewProcessor validates options and installs the rebalance handler before
// processing starts. Run serializes client operations on its poll owner and
// closes the consumer when it returns.
func NewProcessor[K, V any](options Options[K, V]) (Processor[K, V], error) {
	validated, err := options.Validate()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	factor, err := validated.NewLoadFactor(now)
	if err != nil {
		return nil, err
	}
	base := validated.InFlightTarget()
	load := factor.Current()
	maxInt := int(^uint(0) >> 1)
	if base > maxInt/load {
		return nil, errors.New("parallelconsumer: buffer target overflows int")
	}
	bufferLimit := base * load
	if validated.MessageBufferSize > bufferLimit {
		bufferLimit = validated.MessageBufferSize
	}
	p := &processorImpl[K, V]{
		options:     validated,
		poller:      newConsumerPoller(validated.Consumer, bufferLimit),
		scheduler:   newWorkScheduler(validated),
		bufferLimit: bufferLimit,
		loadFactor:  factor,
		partitions:  make(map[TopicPartition]*partitionProgress),
		completions: make(chan batchCompletion[K, V], validated.MaxConcurrency),
		notify:      make(chan struct{}, 1),
	}
	if err := validated.Consumer.SetRebalanceHandler(p); err != nil {
		return nil, fmt.Errorf("parallelconsumer: install rebalance handler: %w", err)
	}
	return p, nil
}

func (p *processorImpl[K, V]) Run(ctx context.Context, handler Handler[K, V]) error {
	if handler == nil {
		return errors.New("parallelconsumer: handler is required")
	}
	if !p.runStarted.CompareAndSwap(false, true) {
		return errors.New("parallelconsumer: Run may only be called once")
	}
	if p.closed.Load() {
		return ErrClosed
	}
	runCtx, cancelRun := context.WithCancel(ctx)
	p.mu.Lock()
	p.runCancel = cancelRun
	p.runDone = make(chan struct{})
	runDone := p.runDone
	p.mu.Unlock()
	pollCtx, cancelPoller := context.WithCancel(context.Background())
	pollerDone := make(chan struct{})
	go func() {
		defer close(pollerDone)
		p.poller.run(pollCtx)
	}()

	err := p.controlLoop(runCtx, handler)
	cancelRun()
	// Commit only the completion state already observed by the control loop.
	// Workers that did not report completion remain replayable.
	commitCtx, cancelCommit := context.WithTimeout(context.Background(), processorShutdownTimeout)
	commitErr := p.commitOwned(commitCtx, nil)
	cancelCommit()
	closeCtx, cancelClose := context.WithTimeout(context.Background(), processorShutdownTimeout)
	closeErr := p.poller.close(closeCtx)
	cancelClose()
	cancelPoller()
	<-pollerDone
	p.closed.Store(true)
	p.mu.Lock()
	close(runDone)
	p.mu.Unlock()
	return errors.Join(err, commitErr, closeErr)
}

func (p *processorImpl[K, V]) controlLoop(ctx context.Context, handler Handler[K, V]) error {
	ticker := time.NewTicker(p.options.CommitInterval)
	defer ticker.Stop()
	var retryTimer *time.Timer
	var retryTimerC <-chan time.Time
	defer func() {
		if retryTimer != nil {
			retryTimer.Stop()
		}
	}()
	for {
		if delay, ok := p.scheduler.retryWait(time.Now()); ok {
			if retryTimer == nil {
				retryTimer = time.NewTimer(delay)
			} else {
				if !retryTimer.Stop() {
					select {
					case <-retryTimer.C:
					default:
					}
				}
				retryTimer.Reset(delay)
			}
			retryTimerC = retryTimer.C
		} else {
			if retryTimer != nil {
				if !retryTimer.Stop() {
					select {
					case <-retryTimer.C:
					default:
					}
				}
			}
			retryTimerC = nil
		}
		select {
		case outcome, ok := <-p.poller.outcomesChan():
			if !ok {
				return errors.New("parallelconsumer: consumer poller stopped")
			}
			if outcome.err != nil {
				return fmt.Errorf("parallelconsumer: consumer poll: %w", outcome.err)
			}
			p.admitPolled(outcome.result.Records)
			if err := p.dispatch(ctx, handler); err != nil {
				return err
			}
			p.updateBackpressure(ctx)
		case completion := <-p.completions:
			p.finish(completion)
			if err := p.dispatch(ctx, handler); err != nil {
				return err
			}
			p.updateBackpressure(ctx)
		case <-ticker.C:
			if err := p.commitOwned(ctx, nil); err != nil {
				return err
			}
		case <-retryTimerC:
			retryTimerC = nil
			if err := p.dispatch(ctx, handler); err != nil {
				return err
			}
			if err := p.updateBackpressure(ctx); err != nil {
				return err
			}
		case <-p.notify:
			if err := p.applyManualPause(ctx); err != nil {
				return err
			}
			if err := p.updateBackpressure(ctx); err != nil {
				return err
			}
			if err := p.dispatch(ctx, handler); err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (p *processorImpl[K, V]) admitPolled(records []Record[K, V]) {
	p.mu.Lock()
	defer p.mu.Unlock()
	accepted := make([]Record[K, V], 0, len(records))
	epochs := make(map[TopicPartition]uint64)
	for _, record := range records {
		tp := record.TopicPartition()
		progress := p.partitions[tp]
		if progress == nil || !progress.owned {
			continue
		}
		if !progress.admit(record.Offset) {
			continue
		}
		accepted = append(accepted, record)
		epochs[tp] = progress.epoch
	}
	p.scheduler.enqueueWithEpoch(accepted, func(record Record[K, V]) uint64 {
		return epochs[record.TopicPartition()]
	})
}

func (p *processorImpl[K, V]) dispatch(ctx context.Context, handler Handler[K, V]) error {
	for {
		p.mu.Lock()
		if p.paused.Load() || p.autoPaused || p.activeBatches >= p.options.MaxConcurrency {
			p.mu.Unlock()
			return nil
		}
		batch := p.scheduler.takeBatch(time.Now(), p.options.BatchSize)
		if batch == nil {
			p.mu.Unlock()
			return nil
		}
		p.activeBatches++
		p.activeRecords += len(batch.records)
		p.mu.Unlock()
		go func(batch *scheduledBatch[K, V]) {
			err := invokeHandler(ctx, handler, recordsFor(batch))
			p.completions <- batchCompletion[K, V]{batch: batch, err: err, ended: time.Now()}
		}(batch)
	}
}

func invokeHandler[K, V any](ctx context.Context, handler Handler[K, V], records []Record[K, V]) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("handler panic: %v", recovered)
		}
	}()
	return handler(ctx, records)
}

func recordsFor[K, V any](batch *scheduledBatch[K, V]) []Record[K, V] {
	records := make([]Record[K, V], len(batch.records))
	for i, item := range batch.records {
		records[i] = item.record
	}
	return records
}

func (p *processorImpl[K, V]) finish(completion batchCompletion[K, V]) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.scheduler.finishBatch(completion.batch, completion.err, completion.ended)
	p.activeBatches--
	p.activeRecords -= len(completion.batch.records)
	if completion.err != nil {
		return
	}
	for _, item := range completion.batch.records {
		if progress := p.partitions[item.record.TopicPartition()]; progress != nil && progress.owned && progress.epoch == item.epoch {
			progress.complete(item.record.Offset)
		}
	}
}

func (p *processorImpl[K, V]) commitOwned(ctx context.Context, only map[TopicPartition]struct{}) error {
	p.commitGuard.Lock()
	defer p.commitGuard.Unlock()
	requests := make(CommitRequest)
	snapshots := make(map[TopicPartition]struct {
		progress *partitionProgress
		epoch    uint64
		offset   OffsetAndMetadata
	})
	p.mu.Lock()
	for tp, progress := range p.partitions {
		if only != nil {
			if _, include := only[tp]; !include {
				continue
			}
		}
		offset, dirty, err := progress.commitValue()
		if err != nil {
			p.mu.Unlock()
			return err
		}
		if dirty {
			requests[tp] = offset
			snapshots[tp] = struct {
				progress *partitionProgress
				epoch    uint64
				offset   OffsetAndMetadata
			}{progress: progress, epoch: progress.epoch, offset: offset}
		}
	}
	p.mu.Unlock()
	if len(requests) == 0 {
		return nil
	}
	if err := p.poller.commit(ctx, requests); err != nil {
		return fmt.Errorf("parallelconsumer: synchronous offset commit: %w", err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for tp, snapshot := range snapshots {
		if current := p.partitions[tp]; current == snapshot.progress && current.epoch == snapshot.epoch {
			current.commitSucceeded(snapshot.offset.Offset)
		}
	}
	return nil
}

func (p *processorImpl[K, V]) updateBackpressure(ctx context.Context) error {
	p.mu.Lock()
	queued := p.scheduler.queuedRecords() + p.activeRecords
	threshold := p.bufferLimit
	shouldPause := queued >= threshold
	if p.autoPaused && queued <= p.options.InFlightTarget() {
		shouldPause = false
	}
	if shouldPause == p.autoPaused {
		p.mu.Unlock()
		return nil
	}
	p.autoPaused = shouldPause
	partitions := p.ownedPartitionsLocked()
	p.mu.Unlock()
	if len(partitions) == 0 {
		return nil
	}
	if shouldPause {
		return p.poller.pause(ctx, partitions)
	}
	if !p.paused.Load() {
		return p.poller.resume(ctx, partitions)
	}
	return nil
}

func (p *processorImpl[K, V]) ownedPartitionsLocked() []TopicPartition {
	partitions := make([]TopicPartition, 0, len(p.partitions))
	for tp, state := range p.partitions {
		if state.owned {
			partitions = append(partitions, tp)
		}
	}
	return partitions
}

func (p *processorImpl[K, V]) applyManualPause(ctx context.Context) error {
	partitions := func() []TopicPartition {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.ownedPartitionsLocked()
	}()
	if len(partitions) == 0 {
		return nil
	}
	if p.paused.Load() || p.autoPaused {
		return p.poller.pause(ctx, partitions)
	}
	return p.poller.resume(ctx, partitions)
}

func (p *processorImpl[K, V]) Pause() {
	p.paused.Store(true)
	select {
	case p.notify <- struct{}{}:
	default:
	}
}

func (p *processorImpl[K, V]) Resume() {
	p.paused.Store(false)
	select {
	case p.notify <- struct{}{}:
	default:
	}
}

func (p *processorImpl[K, V]) Close(ctx context.Context) error {
	if p.closed.Load() {
		return nil
	}
	p.mu.Lock()
	cancel := p.runCancel
	done := p.runDone
	p.mu.Unlock()
	if cancel == nil {
		if p.closed.CompareAndSwap(false, true) {
			return p.options.Consumer.Close()
		}
		return nil
	}
	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *processorImpl[K, V]) OnPartitionsAssigned(_ context.Context, assignments map[TopicPartition]OffsetAndMetadata, generation uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for tp, committed := range assignments {
		progress, err := newPartitionProgress(generation, committed.Offset, committed.Metadata, p.options.MetadataPolicy)
		if err != nil {
			return fmt.Errorf("parallelconsumer: restore %s[%d]: %w", tp.Topic, tp.Partition, err)
		}
		if progress.Unreadable != nil {
			log.Printf("parallelconsumer: ignoring unreadable offset metadata for %s[%d]: %v", tp.Topic, tp.Partition, progress.Unreadable)
		}
		p.partitions[tp] = progress
	}
	return nil
}

func (p *processorImpl[K, V]) OnPartitionsRevoked(ctx context.Context, partitions []TopicPartition, generation uint64) error {
	selected := make(map[TopicPartition]struct{}, len(partitions))
	for _, tp := range partitions {
		selected[tp] = struct{}{}
	}
	var commitErr error
	if p.commitGuard.TryLock() {
		requests := make(CommitRequest)
		p.mu.Lock()
		for tp := range selected {
			if progress := p.partitions[tp]; progress != nil && progress.owned && progress.epoch == generation {
				if offset, dirty, err := progress.commitValue(); err == nil && dirty {
					requests[tp] = offset
				}
			}
		}
		p.mu.Unlock()
		if len(requests) != 0 {
			if err := p.options.Consumer.CommitSync(ctx, requests); err != nil {
				commitErr = fmt.Errorf("parallelconsumer: revocation commit: %w", err)
			} else {
				p.mu.Lock()
				for tp, committed := range requests {
					if progress := p.partitions[tp]; progress != nil && progress.owned && progress.epoch == generation {
						progress.commitSucceeded(committed.Offset)
					}
				}
				p.mu.Unlock()
			}
		}
		p.commitGuard.Unlock()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.scheduler.discardPartitions(selected)
	for tp := range selected {
		if progress := p.partitions[tp]; progress != nil && (generation == 0 || progress.epoch == generation) {
			progress.owned = false
			delete(p.partitions, tp)
		}
	}
	return commitErr
}

func (p *processorImpl[K, V]) OnPartitionsLost(_ context.Context, partitions []TopicPartition, generation uint64) {
	selected := make(map[TopicPartition]struct{}, len(partitions))
	for _, tp := range partitions {
		selected[tp] = struct{}{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.scheduler.discardPartitions(selected)
	for tp := range selected {
		if progress := p.partitions[tp]; progress != nil && (generation == 0 || progress.epoch == generation) {
			progress.owned = false
			delete(p.partitions, tp)
		}
	}
}

var _ Processor[string, string] = (*processorImpl[string, string])(nil)
var _ RebalanceHandler = (*processorImpl[string, string])(nil)

func checkedBufferTarget(base, factor int) (int, error) {
	if base < 1 || factor < 1 || base > math.MaxInt/factor {
		return 0, errors.New("parallelconsumer: invalid buffer target")
	}
	return base * factor, nil
}

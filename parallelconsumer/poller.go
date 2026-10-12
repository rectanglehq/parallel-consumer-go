package parallelconsumer

import (
	"context"
	"errors"
	"sync"
)

type pollOutcome[K, V any] struct {
	result PollResult[K, V]
	err    error
}

type consumerCommand struct {
	commit     CommitRequest
	partitions []TopicPartition
	operation  consumerOperation
	ctx        context.Context
	done       chan error
}

type consumerOperation uint8

const (
	consumerCommit consumerOperation = iota
	consumerPause
	consumerResume
	consumerClose
)

// consumerPoller keeps consumer operations on one goroutine because Kafka
// clients commonly combine polling, group membership, and rebalance callbacks
// on the same owner. Canceling Poll lets that goroutine handle control requests
// without concurrent calls into the client.
type consumerPoller[K, V any] struct {
	consumer   Consumer[K, V]
	maxRecords int
	commands   chan consumerCommand
	outcomes   chan pollOutcome[K, V]
	wakeMu     sync.Mutex
	wakePoll   context.CancelFunc
}

func newConsumerPoller[K, V any](consumer Consumer[K, V], maxRecords int) *consumerPoller[K, V] {
	return &consumerPoller[K, V]{
		consumer:   consumer,
		maxRecords: maxRecords,
		commands:   make(chan consumerCommand, 16),
		outcomes:   make(chan pollOutcome[K, V], 1),
	}
}

func (p *consumerPoller[K, V]) outcomesChan() <-chan pollOutcome[K, V] {
	return p.outcomes
}

func (p *consumerPoller[K, V]) run(ctx context.Context) {
	defer close(p.outcomes)
	var pending *pollOutcome[K, V]
	for {
		if pending != nil {
			select {
			case p.outcomes <- *pending:
				pending = nil
			case command := <-p.commands:
				if p.execute(command) {
					return
				}
			case <-ctx.Done():
				return
			}
			continue
		}
		// Process commands already queued before beginning another potentially
		// blocking poll. Commands sent during Poll cancel its context below.
		select {
		case command := <-p.commands:
			if p.execute(command) {
				return
			}
			continue
		default:
		}

		if ctx.Err() != nil {
			return
		}
		pollCtx, cancelPoll := context.WithCancel(ctx)
		p.wakeMu.Lock()
		p.wakePoll = cancelPoll
		p.wakeMu.Unlock()
		if len(p.commands) != 0 {
			cancelPoll()
		}
		result, err := p.consumer.Poll(pollCtx, p.maxRecords)
		cancelPoll()
		p.wakeMu.Lock()
		p.wakePoll = nil
		p.wakeMu.Unlock()
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, context.Canceled) {
			// The parent cancellation is handled above. Any other cancellation
			// is a requested wake-up, not a processor failure.
			continue
		}
		if err != nil || len(result.Records) != 0 {
			pending = &pollOutcome[K, V]{result: result, err: err}
		}
	}
}

// request interrupts Poll and waits for the poll owner to perform the operation.
// Rebalance callbacks already run on that owner and must call the consumer
// directly instead of waiting on this handoff.
func (p *consumerPoller[K, V]) request(ctx context.Context, command consumerCommand) error {
	command.ctx = ctx
	command.done = make(chan error, 1)
	select {
	case p.commands <- command:
	case <-ctx.Done():
		return ctx.Err()
	}
	p.wakeMu.Lock()
	cancelPoll := p.wakePoll
	p.wakeMu.Unlock()
	if cancelPoll != nil {
		cancelPoll()
	}
	select {
	case err := <-command.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *consumerPoller[K, V]) execute(command consumerCommand) bool {
	var err error
	switch command.operation {
	case consumerCommit:
		err = p.consumer.CommitSync(command.ctx, command.commit)
	case consumerPause:
		err = p.consumer.Pause(command.ctx, command.partitions)
	case consumerResume:
		err = p.consumer.Resume(command.ctx, command.partitions)
	case consumerClose:
		err = p.consumer.Close()
		command.done <- err
		return true
	}
	command.done <- err
	return false
}

func (p *consumerPoller[K, V]) commit(ctx context.Context, offsets CommitRequest) error {
	return p.request(ctx, consumerCommand{operation: consumerCommit, commit: offsets})
}

func (p *consumerPoller[K, V]) pause(ctx context.Context, partitions []TopicPartition) error {
	return p.request(ctx, consumerCommand{operation: consumerPause, partitions: partitions})
}

func (p *consumerPoller[K, V]) resume(ctx context.Context, partitions []TopicPartition) error {
	return p.request(ctx, consumerCommand{operation: consumerResume, partitions: partitions})
}

func (p *consumerPoller[K, V]) close(ctx context.Context) error {
	return p.request(ctx, consumerCommand{operation: consumerClose})
}

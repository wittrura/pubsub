package pubsub

import (
	"context"
	"errors"
)

type Broker struct {
	topics map[string]map[chan string]*subscriber

	subscribe chan subscribeCommand
	publish   chan publishCommand
	close     chan closeCommand
	cancel    chan cancelCommand

	isClosed bool
}

func NewBroker() *Broker {
	b := &Broker{
		topics:    make(map[string]map[chan string]*subscriber),
		subscribe: make(chan subscribeCommand, 256),
		publish:   make(chan publishCommand, 256),
		close:     make(chan closeCommand, 256),
		cancel:    make(chan cancelCommand, 256),
	}
	go b.run()
	return b
}

func (b *Broker) Subscribe(topic string) (<-chan string, error) {
	return b.SubscribeWithContext(context.Background(), topic)
}

func (b *Broker) SubscribeWithContext(ctx context.Context, topic string) (<-chan string, error) {
	ch := make(chan subscribeReply, 1)
	defer close(ch)
	b.subscribe <- subscribeCommand{topic: topic, reply: ch, ctx: ctx}
	reply := <-ch

	return reply.subscriber, reply.err
}

func (b *Broker) Publish(topic string, msg string) error {
	ch := make(chan publishreply, 1)
	defer close(ch)
	b.publish <- publishCommand{topic: topic, msg: msg, reply: ch}
	reply := <-ch

	return reply.err
}

func (b *Broker) Close() error {
	ch := make(chan closeReply, 1)
	defer close(ch)
	b.close <- closeCommand{reply: ch}
	reply := <-ch

	return reply.err
}

var ErrClosed = errors.New("broker is closed")

type subscribeCommand struct {
	topic string
	ctx   context.Context
	reply chan subscribeReply
}

type subscribeReply struct {
	subscriber <-chan string
	err        error
}

type publishCommand struct {
	topic string
	msg   string
	reply chan publishreply
}

type publishreply struct {
	err error
}

type closeCommand struct {
	reply chan closeReply
}

type closeReply struct {
	err error
}

type cancelCommand struct {
	topic string
	ch    chan string
}

func (b *Broker) run() {
	for {
		select {
		case cmd := <-b.subscribe:
			if b.isClosed {
				cmd.reply <- subscribeReply{subscriber: nil, err: ErrClosed}
				continue
			}

			subscribers := b.topics[cmd.topic]

			ch := make(chan string, 256)
			if subscribers == nil {
				subscribers = make(map[chan string]*subscriber)
			}
			subscribers[ch] = &subscriber{ch: ch, ctx: cmd.ctx}
			b.topics[cmd.topic] = subscribers
			go func() {
				<-cmd.ctx.Done()
				b.cancel <- cancelCommand{topic: cmd.topic, ch: ch}
			}()

			cmd.reply <- subscribeReply{subscriber: ch, err: nil}
		case cmd := <-b.publish:
			if b.isClosed {
				cmd.reply <- publishreply{err: ErrClosed}
				continue
			}

			subscribers := b.topics[cmd.topic]
			for _, subscriber := range subscribers {
				subscriber.ch <- cmd.msg
			}

			cmd.reply <- publishreply{err: nil}
		case cmd := <-b.close:
			if b.isClosed {
				cmd.reply <- closeReply{err: nil}
				continue
			}

			b.isClosed = true
			for _, subscribers := range b.topics {
				for ch, subscriber := range subscribers {
					delete(subscribers, ch)
					close(subscriber.ch)
				}
			}
			cmd.reply <- closeReply{err: nil}
		case cmd := <-b.cancel:
			subscribers := b.topics[cmd.topic]
			if subscriber, ok := subscribers[cmd.ch]; ok {
				delete(subscribers, subscriber.ch)
				close(subscriber.ch)
			}
		}
	}
}

type subscriber struct {
	ch  chan string
	ctx context.Context
}

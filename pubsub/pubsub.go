package pubsub

import (
	"errors"
)

type Broker struct {
	topics map[string][]chan string

	subscribe chan subscribeCommand
	publish   chan publishCommand
	close     chan closeCommand

	isClosed bool
}

func NewBroker() *Broker {
	b := &Broker{
		topics:    make(map[string][]chan string),
		subscribe: make(chan subscribeCommand, 256),
		publish:   make(chan publishCommand, 256),
		close:     make(chan closeCommand, 256),
	}
	go b.run()
	return b
}

func (b *Broker) Subscribe(topic string) (<-chan string, error) {
	ch := make(chan subscribeReply, 1)
	defer close(ch)
	b.subscribe <- subscribeCommand{topic: topic, reply: ch}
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
			subscribers = append(subscribers, ch)
			b.topics[cmd.topic] = subscribers

			cmd.reply <- subscribeReply{subscriber: ch, err: nil}
		case cmd := <-b.publish:
			if b.isClosed {
				cmd.reply <- publishreply{err: ErrClosed}
				continue
			}

			subscribers := b.topics[cmd.topic]
			for _, subscriber := range subscribers {
				subscriber <- cmd.msg
			}

			cmd.reply <- publishreply{err: nil}
		case cmd := <-b.close:
			if b.isClosed {
				cmd.reply <- closeReply{err: nil}
				continue
			}

			b.isClosed = true
			for _, subscribers := range b.topics {
				for _, subscriber := range subscribers {
					close(subscriber)
				}
			}
			cmd.reply <- closeReply{err: nil}
		}
	}
}

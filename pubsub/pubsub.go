package pubsub

import "sync"

type Broker struct {
	topics map[string][]chan string

	sync.RWMutex
}

func NewBroker() *Broker {
	return &Broker{
		topics: make(map[string][]chan string),
	}
}

func (b *Broker) Subscribe(topic string) (<-chan string, error) {
	b.Lock()
	defer b.Unlock()

	subscribers := b.topics[topic]

	ch := make(chan string, 256)
	subscribers = append(subscribers, ch)
	b.topics[topic] = subscribers

	return ch, nil
}

func (b *Broker) Publish(topic string, msg string) error {
	b.RLock()
	subscribers := b.topics[topic]
	b.RUnlock()

	for _, subscriber := range subscribers {
		subscriber <- msg
	}

	return nil
}

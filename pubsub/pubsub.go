package pubsub

type Broker struct {
	topics map[string][]chan string
}

func NewBroker() *Broker {
	return &Broker{
		topics: make(map[string][]chan string),
	}
}

func (b *Broker) Subscribe(topic string) (<-chan string, error) {
	subscribers, ok := b.topics[topic]

	if !ok {
		subscribers = []chan string{}
	}

	ch := make(chan string, 16)
	subscribers = append(subscribers, ch)
	b.topics[topic] = subscribers

	return ch, nil
}

func (b *Broker) Publish(topic string, msg string) error {
	subscribers := b.topics[topic]

	for _, subscriber := range subscribers {
		subscriber <- msg
	}

	return nil
}

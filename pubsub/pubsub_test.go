package pubsub_test

import (
	"testing"
	"time"

	. "example.com/pubsub/pubsub"
)

// recvOne waits for exactly one message from ch within d.
// It fails the test if nothing is received in time.
func recvOne[T any](t *testing.T, ch <-chan T, d time.Duration) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(d):
		t.Fatalf("timed out waiting for message")
		var zero T
		return zero
	}
}

func TestBroker_SubscribeReturnsChannel(t *testing.T) {
	b := NewBroker()

	ch, err := b.Subscribe("news")
	if err != nil {
		t.Fatalf("Subscribe returned error: %v", err)
	}
	if ch == nil {
		t.Fatalf("Subscribe returned nil channel")
	}
}

func TestBroker_PublishDeliversToSubscriber(t *testing.T) {
	b := NewBroker()

	ch, err := b.Subscribe("news")
	if err != nil {
		t.Fatalf("Subscribe returned error: %v", err)
	}

	want := "hello"
	if err := b.Publish("news", want); err != nil {
		t.Fatalf("Publish returned error: %v", err)
	}

	got := recvOne(t, ch, 200*time.Millisecond)
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestBroker_PublishToTopicWithNoSubscribersDoesNotError(t *testing.T) {
	b := NewBroker()

	if err := b.Publish("no-subs", "ignored"); err != nil {
		t.Fatalf("Publish returned error for topic with no subscribers: %v", err)
	}
}

func TestBroker_MultiplePublishesDeliveredInOrderToSingleSubscriber(t *testing.T) {
	b := NewBroker()

	ch, err := b.Subscribe("news")
	if err != nil {
		t.Fatalf("Subscribe returned error: %v", err)
	}

	msgs := []string{"a", "b", "c"}
	for _, m := range msgs {
		if err := b.Publish("news", m); err != nil {
			t.Fatalf("Publish(%q) returned error: %v", m, err)
		}
	}

	for i, want := range msgs {
		got := recvOne(t, ch, 200*time.Millisecond)
		if got != want {
			t.Fatalf("message %d: got %q, want %q", i, got, want)
		}
	}
}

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

// assertNoMessage ensures ch does not receive a message within d.
func assertNoMessage[T any](t *testing.T, ch <-chan T, d time.Duration) {
	t.Helper()
	select {
	case v := <-ch:
		t.Fatalf("expected no message, but received: %#v", v)
	case <-time.After(d):
		// ok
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

func TestBroker_Fanout_MultipleSubscribersReceiveSameMessage(t *testing.T) {
	b := NewBroker()

	sub1, err := b.Subscribe("news")
	if err != nil {
		t.Fatalf("Subscribe(sub1) returned error: %v", err)
	}
	sub2, err := b.Subscribe("news")
	if err != nil {
		t.Fatalf("Subscribe(sub2) returned error: %v", err)
	}

	want := "hello"
	if err := b.Publish("news", want); err != nil {
		t.Fatalf("Publish returned error: %v", err)
	}

	got1 := recvOne(t, sub1, 200*time.Millisecond)
	got2 := recvOne(t, sub2, 200*time.Millisecond)

	if got1 != want {
		t.Fatalf("sub1 got %q, want %q", got1, want)
	}
	if got2 != want {
		t.Fatalf("sub2 got %q, want %q", got2, want)
	}
}

func TestBroker_TopicIsolation_SubscribersOnlyReceiveTheirTopic(t *testing.T) {
	b := NewBroker()

	newsSub, err := b.Subscribe("news")
	if err != nil {
		t.Fatalf("Subscribe(news) returned error: %v", err)
	}
	sportsSub, err := b.Subscribe("sports")
	if err != nil {
		t.Fatalf("Subscribe(sports) returned error: %v", err)
	}

	if err := b.Publish("news", "n1"); err != nil {
		t.Fatalf("Publish(news) returned error: %v", err)
	}
	if err := b.Publish("sports", "s1"); err != nil {
		t.Fatalf("Publish(sports) returned error: %v", err)
	}

	gotNews := recvOne(t, newsSub, 200*time.Millisecond)
	if gotNews != "n1" {
		t.Fatalf("newsSub got %q, want %q", gotNews, "n1")
	}
	gotSports := recvOne(t, sportsSub, 200*time.Millisecond)
	if gotSports != "s1" {
		t.Fatalf("sportsSub got %q, want %q", gotSports, "s1")
	}

	// Ensure no cross-talk.
	assertNoMessage(t, newsSub, 50*time.Millisecond)
	assertNoMessage(t, sportsSub, 50*time.Millisecond)
}

func TestBroker_PublishBurst_DoesNotBlockWhenSubscriberNotReadingYet(t *testing.T) {
	b := NewBroker()

	ch, err := b.Subscribe("news")
	if err != nil {
		t.Fatalf("Subscribe returned error: %v", err)
	}

	// Publish a small burst before reading anything.
	// This test intentionally asserts that Publish completes promptly
	// even when the subscriber isn't actively draining yet.
	const burst = 8

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range burst {
			if err := b.Publish("news", "x"); err != nil {
				// Fail by panicking in goroutine; the test will surface it as a panic.
				panic(err)
			}
		}
	}()

	select {
	case <-done:
		// ok
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("Publish burst appears to block; expected it to complete promptly")
	}

	// Drain exactly burst messages to avoid leaving blocked sends in future tests.
	for range burst {
		_ = recvOne(t, ch, 200*time.Millisecond)
	}
}

func TestBroker_Fanout_OrderPreservedPerSubscriber(t *testing.T) {
	b := NewBroker()

	sub1, err := b.Subscribe("news")
	if err != nil {
		t.Fatalf("Subscribe(sub1) returned error: %v", err)
	}
	sub2, err := b.Subscribe("news")
	if err != nil {
		t.Fatalf("Subscribe(sub2) returned error: %v", err)
	}

	msgs := []string{"a", "b", "c"}
	for _, m := range msgs {
		if err := b.Publish("news", m); err != nil {
			t.Fatalf("Publish(%q) returned error: %v", m, err)
		}
	}

	for i, want := range msgs {
		got1 := recvOne(t, sub1, 200*time.Millisecond)
		if got1 != want {
			t.Fatalf("sub1 message %d: got %q, want %q", i, got1, want)
		}
		got2 := recvOne(t, sub2, 200*time.Millisecond)
		if got2 != want {
			t.Fatalf("sub2 message %d: got %q, want %q", i, got2, want)
		}
	}
}

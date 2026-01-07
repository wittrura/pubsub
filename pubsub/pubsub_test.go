package pubsub_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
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

func TestBroker_ConcurrentSubscribeSameTopic_DoesNotPanicOrRace(t *testing.T) {
	b := NewBroker()

	const subs = 100

	var wg sync.WaitGroup
	wg.Add(subs)

	for range subs {
		go func() {
			defer wg.Done()
			ch, err := b.Subscribe("news")
			if err != nil {
				t.Errorf("Subscribe returned error: %v", err)
				return
			}
			if ch == nil {
				t.Errorf("Subscribe returned nil channel")
			}
		}()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// ok
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("concurrent Subscribe did not complete in time (possible deadlock)")
	}
}

func TestBroker_ConcurrentPublishSameTopic_DoesNotPanicOrRace(t *testing.T) {
	b := NewBroker()

	// Ensure there is at least one subscriber so Publish actually iterates channels.
	ch, err := b.Subscribe("news")
	if err != nil {
		t.Fatalf("Subscribe returned error: %v", err)
	}

	const pubs = 100

	var wg sync.WaitGroup
	wg.Add(pubs)

	for i := range pubs {
		go func(i int) {
			defer wg.Done()
			if err := b.Publish("news", fmt.Sprintf("m-%d", i)); err != nil {
				t.Errorf("Publish returned error: %v", err)
			}
		}(i)
	}

	// Wait for publishes to finish; we don't assert all deliveries yet (that can be flaky
	// depending on buffering), but this should not panic or data race.
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// ok
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("concurrent Publish did not complete in time (possible deadlock)")
	}

	// Drain at least one message to ensure subscriber is functional.
	_ = recvOne(t, ch, 200*time.Millisecond)
}

func TestBroker_ConcurrentSubscribeAndPublish_NoPanicAndReceivesSomeMessages(t *testing.T) {
	b := NewBroker()

	const (
		subs      = 50
		pubs      = 200
		topic     = "news"
		deadline  = 800 * time.Millisecond
		drainTime = 400 * time.Millisecond
	)

	// Start a handful of subscribers concurrently.
	subsChans := make([]<-chan string, 0, subs)

	var subMu sync.Mutex
	var subWG sync.WaitGroup
	subWG.Add(subs)

	for range subs {
		go func() {
			defer subWG.Done()
			ch, err := b.Subscribe(topic)
			if err != nil {
				t.Errorf("Subscribe returned error: %v", err)
				return
			}
			subMu.Lock()
			subsChans = append(subsChans, ch)
			subMu.Unlock()
		}()
	}

	// In parallel, publish a bunch of messages.
	var pubWG sync.WaitGroup
	pubWG.Add(pubs)

	for i := range pubs {
		go func(i int) {
			defer pubWG.Done()
			_ = b.Publish(topic, fmt.Sprintf("m-%d", i))
		}(i)
	}

	// Wait for completion (or deadlock).
	allDone := make(chan struct{})
	go func() {
		subWG.Wait()
		pubWG.Wait()
		close(allDone)
	}()

	select {
	case <-allDone:
		// ok
	case <-time.After(deadline):
		t.Fatalf("concurrent Subscribe/Publish did not complete in time (possible deadlock)")
	}

	// Now confirm at least one subscriber received at least one message.
	// We intentionally keep this weak to avoid flakiness due to timing/buffering.
	subMu.Lock()
	localSubs := append([]<-chan string(nil), subsChans...)
	subMu.Unlock()

	if len(localSubs) == 0 {
		t.Fatalf("expected at least one subscriber channel")
	}

	received := make(chan struct{}, 1)
	stop := time.After(drainTime)

	// Try to read from a few subscriber channels until we get at least one message.
	for _, ch := range localSubs {
		go func(ch <-chan string) {
			select {
			case <-ch:
				select {
				case received <- struct{}{}:
				default:
				}
			case <-stop:
				return
			}
		}(ch)
	}

	select {
	case <-received:
		// ok
	case <-time.After(drainTime + 100*time.Millisecond):
		t.Fatalf("expected at least one subscriber to receive at least one message under concurrency")
	}
}

func TestBroker_Close_IsIdempotent(t *testing.T) {
	b := NewBroker()

	if err := b.Close(); err != nil {
		t.Fatalf("first Close() returned error: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("second Close() returned error: %v", err)
	}
}

func TestBroker_PublishAfterClose_ReturnsErrClosed(t *testing.T) {
	b := NewBroker()

	if err := b.Close(); err != nil {
		t.Fatalf("Close() returned error: %v", err)
	}

	err := b.Publish("news", "x")
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("expected errors.Is(err, ErrClosed)=true; got err=%v", err)
	}
}

func TestBroker_SubscribeAfterClose_ReturnsErrClosed(t *testing.T) {
	b := NewBroker()

	if err := b.Close(); err != nil {
		t.Fatalf("Close() returned error: %v", err)
	}

	ch, err := b.Subscribe("news")
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if ch != nil {
		t.Fatalf("expected nil channel on error, got non-nil")
	}
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("expected errors.Is(err, ErrClosed)=true; got err=%v", err)
	}
}

func TestBroker_Close_ClosesSubscriberChannels(t *testing.T) {
	b := NewBroker()

	ch, err := b.Subscribe("news")
	if err != nil {
		t.Fatalf("Subscribe returned error: %v", err)
	}

	// Publish one message so the subscriber channel is definitely "live".
	if err := b.Publish("news", "hello"); err != nil {
		t.Fatalf("Publish returned error: %v", err)
	}

	// Drain the message.
	select {
	case <-ch:
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("timed out waiting to drain message")
	}

	if err := b.Close(); err != nil {
		t.Fatalf("Close() returned error: %v", err)
	}

	// After Close, the channel must be closed.
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatalf("expected subscriber channel to be closed (ok=false), but it was open")
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("timed out waiting for subscriber channel to close")
	}
}

func TestBroker_Close_RacingWithPublish_DoesNotDeadlockOrPanic(t *testing.T) {
	b := NewBroker()

	// Ensure there is at least one subscriber so Publish has work to do.
	ch, err := b.Subscribe("news")
	if err != nil {
		t.Fatalf("Subscribe returned error: %v", err)
	}

	stopDrain := make(chan struct{})
	var drainWG sync.WaitGroup
	drainWG.Add(1)
	go func() {
		defer drainWG.Done()
		for {
			select {
			case <-stopDrain:
				return
			case _, ok := <-ch:
				if !ok {
					return
				}
			}
		}
	}()

	// Fire publishes concurrently while closing.
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			_ = b.Publish("news", "x") // may succeed or return ErrClosed; both are fine
		}
	}()

	go func() {
		defer wg.Done()
		// Give publisher a moment to start.
		time.Sleep(10 * time.Millisecond)
		_ = b.Close()
	}()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// ok
	case <-time.After(1 * time.Second):
		t.Fatalf("publish/close race did not complete in time (possible deadlock)")
	}

	close(stopDrain)
	drainWG.Wait()
}

func TestBroker_Close_RacingWithSubscribe_DoesNotDeadlockOrPanic(t *testing.T) {
	b := NewBroker()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			ch, err := b.Subscribe("news")
			if err == nil && ch == nil {
				t.Errorf("Subscribe returned (nil, nil)")
				return
			}
			// If it succeeds, don't read; Close must still be able to close it.
		}
	}()

	go func() {
		defer wg.Done()
		time.Sleep(10 * time.Millisecond)
		_ = b.Close()
	}()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// ok
	case <-time.After(1 * time.Second):
		t.Fatalf("subscribe/close race did not complete in time (possible deadlock)")
	}
}

func TestBroker_SubscribeWithContext_CancelClosesSubscriberChannel(t *testing.T) {
	b := NewBroker()

	ctx, cancel := context.WithCancel(context.Background())
	ch, err := b.SubscribeWithContext(ctx, "news")
	if err != nil {
		t.Fatalf("SubscribeWithContext returned error: %v", err)
	}
	if ch == nil {
		t.Fatalf("SubscribeWithContext returned nil channel")
	}

	// Ensure it's live.
	if err := b.Publish("news", "hello"); err != nil {
		t.Fatalf("Publish returned error: %v", err)
	}
	select {
	case <-ch:
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("timed out waiting to receive initial message")
	}

	// Cancel should close the subscriber channel.
	cancel()

	select {
	case _, ok := <-ch:
		if ok {
			t.Fatalf("expected channel to be closed after cancel")
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatalf("timed out waiting for subscriber channel to close after cancel")
	}
}

func TestBroker_SubscribeWithContext_AfterCancel_NoFurtherMessagesDelivered(t *testing.T) {
	b := NewBroker()

	ctx, cancel := context.WithCancel(context.Background())
	ch, err := b.SubscribeWithContext(ctx, "news")
	if err != nil {
		t.Fatalf("SubscribeWithContext returned error: %v", err)
	}

	cancel()

	// Wait for close.
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatalf("expected closed channel after cancel")
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatalf("timed out waiting for channel close")
	}

	// Publish should not block and should not deliver to the canceled subscriber.
	if err := b.Publish("news", "x"); err != nil {
		// If broker is still open, this should be nil; cancellation should not close broker.
		t.Fatalf("Publish returned unexpected error: %v", err)
	}
}

func TestBroker_SubscribeWithContext_AfterClose_ReturnsErrClosed(t *testing.T) {
	b := NewBroker()
	_ = b.Close()

	ch, err := b.SubscribeWithContext(context.Background(), "news")
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if ch != nil {
		t.Fatalf("expected nil channel on error, got non-nil")
	}
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("expected errors.Is(err, ErrClosed)=true; got err=%v", err)
	}
}

func TestBroker_CancelRacingWithPublish_DoesNotPanicOrDeadlock(t *testing.T) {
	b := NewBroker()

	ctx, cancel := context.WithCancel(context.Background())
	ch, err := b.SubscribeWithContext(ctx, "news")
	if err != nil {
		t.Fatalf("SubscribeWithContext returned error: %v", err)
	}

	// Drain in background so we don't accidentally block publishers due to buffering.
	stopDrain := make(chan struct{})
	var drainWG sync.WaitGroup
	drainWG.Add(1)
	go func() {
		defer drainWG.Done()
		for {
			select {
			case <-stopDrain:
				return
			case _, ok := <-ch:
				if !ok {
					return
				}
			}
		}
	}()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			_ = b.Publish("news", "x") // may succeed; cancellation should not crash it
		}
	}()

	go func() {
		defer wg.Done()
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// ok
	case <-time.After(1 * time.Second):
		t.Fatalf("cancel/publish race did not complete in time (possible deadlock)")
	}

	close(stopDrain)
	drainWG.Wait()
}

func TestBroker_CancelRacingWithClose_DoesNotPanicOrDeadlock(t *testing.T) {
	b := NewBroker()

	ctx, cancel := context.WithCancel(context.Background())
	ch, err := b.SubscribeWithContext(ctx, "news")
	if err != nil {
		t.Fatalf("SubscribeWithContext returned error: %v", err)
	}

	// Drain in background to avoid blocking on sends.
	stopDrain := make(chan struct{})
	var drainWG sync.WaitGroup
	drainWG.Add(1)
	go func() {
		defer drainWG.Done()
		for {
			select {
			case <-stopDrain:
				return
			case _, ok := <-ch:
				if !ok {
					return
				}
			}
		}
	}()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()

	go func() {
		defer wg.Done()
		_ = b.Close()
	}()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// ok
	case <-time.After(1 * time.Second):
		t.Fatalf("cancel/close race did not complete in time (possible deadlock)")
	}

	close(stopDrain)
	drainWG.Wait()
}

func assertChannelClosed(t *testing.T, ch <-chan string, d time.Duration) {
	t.Helper()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatalf("expected channel to be closed (ok=false), but it was open")
		}
	case <-time.After(d):
		t.Fatalf("timed out waiting for channel to close")
	}
}

func TestBroker_Close_ClosesAllSubscriberChannels_MultipleSubscribers(t *testing.T) {
	b := NewBroker()

	const n = 10
	subs := make([]<-chan string, 0, n)

	for range n {
		ch, err := b.Subscribe("news")
		if err != nil {
			t.Fatalf("Subscribe returned error: %v", err)
		}
		subs = append(subs, ch)
	}

	if err := b.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}

	for i, ch := range subs {
		t.Run("sub_"+string(rune('A'+i)), func(t *testing.T) {
			assertChannelClosed(t, ch, 300*time.Millisecond)
		})
	}
}

func TestBroker_SubscribeWithContext_Cancel_ClosesEachChannel_MultipleSubscribers(t *testing.T) {
	b := NewBroker()

	const n = 10
	subs := make([]<-chan string, 0, n)
	cancels := make([]context.CancelFunc, 0, n)

	for range n {
		ctx, cancel := context.WithCancel(context.Background())
		ch, err := b.SubscribeWithContext(ctx, "news")
		if err != nil {
			t.Fatalf("SubscribeWithContext returned error: %v", err)
		}
		subs = append(subs, ch)
		cancels = append(cancels, cancel)
	}

	// Cancel all subscriptions.
	for _, cancel := range cancels {
		cancel()
	}

	// Every subscriber channel should be closed.
	for i, ch := range subs {
		t.Run("sub_"+string(rune('A'+i)), func(t *testing.T) {
			assertChannelClosed(t, ch, 500*time.Millisecond)
		})
	}
}

func TestBroker_CloseAfterSomeCancels_ClosesRemainingSubscriberChannels(t *testing.T) {
	b := NewBroker()

	// Create a few subscriptions we will cancel, and a few we won't.
	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithCancel(context.Background())

	c1, err := b.SubscribeWithContext(ctx1, "news")
	if err != nil {
		t.Fatalf("SubscribeWithContext returned error: %v", err)
	}
	c2, err := b.SubscribeWithContext(ctx2, "news")
	if err != nil {
		t.Fatalf("SubscribeWithContext returned error: %v", err)
	}

	keep1, err := b.Subscribe("news")
	if err != nil {
		t.Fatalf("Subscribe returned error: %v", err)
	}
	keep2, err := b.Subscribe("news")
	if err != nil {
		t.Fatalf("Subscribe returned error: %v", err)
	}

	// Cancel two of them.
	cancel1()
	cancel2()

	assertChannelClosed(t, c1, 500*time.Millisecond)
	assertChannelClosed(t, c2, 500*time.Millisecond)

	// Now Close must still close the remaining subscriptions.
	if err := b.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}

	assertChannelClosed(t, keep1, 300*time.Millisecond)
	assertChannelClosed(t, keep2, 300*time.Millisecond)
}

package slackutil

import (
	"context"
	"testing"
	"time"
)

func TestNewRateLimiter_InitialTokens(t *testing.T) {
	rl := NewRateLimiter(10)
	defer rl.Close()

	ctx := context.Background()

	// Should be able to consume all initial tokens without blocking.
	for i := range 10 {
		done := make(chan error, 1)
		go func() {
			done <- rl.Wait(ctx)
		}()

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("token %d: unexpected error: %v", i, err)
			}
		case <-time.After(100 * time.Millisecond):
			t.Fatalf("token %d: timed out waiting for token", i)
		}
	}
}

func TestRateLimiter_BlocksWhenExhausted(t *testing.T) {
	rl := NewRateLimiter(1)
	defer rl.Close()

	ctx := context.Background()

	// Consume the single initial token.
	if err := rl.Wait(ctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// The next Wait should block since the bucket is empty.
	ctx2, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()

	err := rl.Wait(ctx2)
	if err == nil {
		t.Error("expected error when context expires, got nil")
	}
}

func TestRateLimiter_ContextCancellation(t *testing.T) {
	rl := NewRateLimiter(1)
	defer rl.Close()

	// Exhaust the token.
	ctx := context.Background()
	if err := rl.Wait(ctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	ctx2, cancel := context.WithCancel(ctx)
	cancel() // Cancel immediately.

	err := rl.Wait(ctx2)
	if err == nil {
		t.Error("expected error from cancelled context")
	}
}

func TestRateLimiter_TokenReplenishment(t *testing.T) {
	// 600 requests per minute = 10 per second = one every 100ms.
	rl := NewRateLimiter(600)
	defer rl.Close()

	ctx := context.Background()

	// Drain all initial tokens.
	for range 600 {
		if err := rl.Wait(ctx); err != nil {
			t.Fatalf("unexpected error draining tokens: %v", err)
		}
	}

	// Wait for replenishment (should take ~100ms for one token at 600/min).
	ctx2, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()

	err := rl.Wait(ctx2)
	if err != nil {
		t.Errorf("expected token to be replenished, got error: %v", err)
	}
}

func TestRateLimiter_ZeroRate(t *testing.T) {
	// Zero or negative rates should default to 1 per minute.
	rl := NewRateLimiter(0)
	defer rl.Close()

	ctx := context.Background()

	// Should get at least one token.
	ctx2, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	if err := rl.Wait(ctx2); err != nil {
		t.Errorf("expected at least one token, got error: %v", err)
	}
}

func TestRateLimiter_NegativeRate(t *testing.T) {
	rl := NewRateLimiter(-5)
	defer rl.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	if err := rl.Wait(ctx); err != nil {
		t.Errorf("expected at least one token, got error: %v", err)
	}
}

func TestRateLimiter_Close(t *testing.T) {
	rl := NewRateLimiter(1)

	// Exhaust the token.
	ctx := context.Background()
	if err := rl.Wait(ctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	rl.Close()

	// Wait after close should return an error.
	err := rl.Wait(ctx)
	if err == nil {
		t.Error("expected error after Close()")
	}
}

func TestRateLimiter_DoubleClose(t *testing.T) {
	rl := NewRateLimiter(10)
	rl.Close()
	// Second close should not panic.
	rl.Close()
}

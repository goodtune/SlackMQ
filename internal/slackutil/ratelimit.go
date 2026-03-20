package slackutil

import (
	"context"
	"time"
)

// RateLimiter provides a simple token-bucket style rate limiter for Slack API calls.
// It allows up to requestsPerMinute calls per minute, distributing tokens evenly.
type RateLimiter struct {
	tokens chan struct{}
	done   chan struct{}
}

// NewRateLimiter creates a rate limiter that allows the specified number of
// requests per minute. Tokens are replenished at a steady interval.
func NewRateLimiter(requestsPerMinute int) *RateLimiter {
	if requestsPerMinute <= 0 {
		requestsPerMinute = 1
	}

	interval := time.Minute / time.Duration(requestsPerMinute)

	r := &RateLimiter{
		tokens: make(chan struct{}, requestsPerMinute),
		done:   make(chan struct{}),
	}

	// Fill the bucket initially.
	for range requestsPerMinute {
		r.tokens <- struct{}{}
	}

	// Replenish tokens at a steady rate.
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-r.done:
				return
			case <-ticker.C:
				select {
				case r.tokens <- struct{}{}:
				default:
					// Bucket is full, discard the token.
				}
			}
		}
	}()

	return r
}

// Wait blocks until a token is available or the context is cancelled.
func (r *RateLimiter) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.done:
		return context.Canceled
	case <-r.tokens:
		return nil
	}
}

// Close stops the rate limiter's background goroutine.
func (r *RateLimiter) Close() {
	select {
	case <-r.done:
		// Already closed.
	default:
		close(r.done)
	}
}

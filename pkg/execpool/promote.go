package execpool

import (
	"context"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/toolmeta"
)

type promoteDeadlineKey struct{}
type promotedJobObserverKey struct{}

// WithPromoteDeadline sets a bash promotion target without changing when ctx
// is canceled. Each dispatch sends the remaining time, not the daemon clock.
func WithPromoteDeadline(ctx context.Context, deadline time.Time) context.Context {
	return context.WithValue(ctx, promoteDeadlineKey{}, deadline)
}

func promoteAfter(ctx context.Context, tool string) *durationpb.Duration {
	deadline, _ := ctx.Value(promoteDeadlineKey{}).(time.Time)
	if tool != "bash" || deadline.IsZero() {
		return nil
	}
	delay := time.Until(deadline)
	if delay <= 0 {
		// Zero means to use the executor's configured delay.
		delay = time.Second
	}
	return durationpb.New(delay)
}

// WithPromotedJobObserver observes a typed bash handoff as soon as the daemon
// receives it, even if cancellation prevents reading the stream's trailers.
func WithPromotedJobObserver(ctx context.Context, observe func(handle, text string)) context.Context {
	return context.WithValue(ctx, promotedJobObserverKey{}, observe)
}

func observePromotedJob(ctx context.Context, tool string, result *executorpb.Result, decoded toolmeta.Result) {
	if tool != "bash" || result.GetPromotedJob() == "" {
		return
	}
	if observe, _ := ctx.Value(promotedJobObserverKey{}).(func(string, string)); observe != nil {
		observe(result.GetPromotedJob(), decoded.Text)
	}
}

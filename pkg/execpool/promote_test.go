package execpool

import (
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

func TestPromoteDeadlineRemainingFloorAndAbsent(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := t.Context()
	ck.Nil(promoteAfter(ctx, "bash"))
	ck.Eq(time.Second, promoteAfter(WithPromoteDeadline(ctx, time.Now().Add(-time.Second)), "bash").AsDuration())
	deadline := time.Now().Add(30 * time.Second)
	before := time.Until(deadline)
	got := promoteAfter(WithPromoteDeadline(ctx, deadline), "bash").AsDuration()
	ck.True(got <= before && got >= time.Until(deadline), "expected remaining time, got %s", got)
	ck.Nil(promoteAfter(WithPromoteDeadline(ctx, deadline), "read"))
}

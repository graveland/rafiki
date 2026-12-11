package execpool

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/secrets/scrub"

	"github.com/multigres/testkit/assert"
)

const scrubSecret = "exec-secret-value"

// scrubFakeExecutor answers the two calls scrubbing touches, over a real
// Connect transport so the fake exercises the same stream decode the executor
// does.
type scrubFakeExecutor struct {
	executorpbconnect.UnimplementedExecutorServiceHandler
	exec   func(*executorpb.ExecuteRequest, *connect.ServerStream[executorpb.ExecuteResponse]) error
	output func(since int64) *executorpb.JobOutputResponse
}

func (f *scrubFakeExecutor) Execute(_ context.Context, req *connect.Request[executorpb.ExecuteRequest], stream *connect.ServerStream[executorpb.ExecuteResponse]) error {
	return f.exec(req.Msg, stream)
}

func (f *scrubFakeExecutor) JobOutput(_ context.Context, req *connect.Request[executorpb.JobOutputRequest]) (*connect.Response[executorpb.JobOutputResponse], error) {
	return connect.NewResponse(f.output(req.Msg.Since)), nil
}

func scrubber() ScrubberFunc {
	return func(got string) *scrub.Scrubber {
		if got != "u1" {
			return nil
		}
		return scrub.New([]scrub.Value{{Name: "github", Field: "token", Value: []byte(scrubSecret)}})
	}
}

func newScrubClient(t *testing.T, p *Pool, owner string, h executorpbconnect.ExecutorServiceHandler) *executorClient {
	t.Helper()
	_, handler := executorpbconnect.NewExecutorServiceHandler(h)
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	ec := &executorClient{
		inner:       executorpbconnect.NewExecutorServiceClient(srv.Client(), srv.URL),
		inflight:    &inFlight{},
		ownerUserID: owner,
	}
	ec.scrubLookup = func() *scrub.Scrubber { return p.scrubberFor(owner) }
	return ec
}

func textResult(text string) *executorpb.ExecuteResponse {
	return &executorpb.ExecuteResponse{
		Event: &executorpb.ExecuteResponse_Result{
			Result: &executorpb.Result{
				Content: []*executorpb.ContentBlock{
					{Block: &executorpb.ContentBlock_Text{Text: text}},
				},
			},
		},
	}
}

func TestWorkspaceExecuteResultIsScrubbed(t *testing.T) {
	c := assert.NewAborting(t)
	p := New(nil)
	p.SetScrubber(scrubber())
	fake := &scrubFakeExecutor{exec: func(_ *executorpb.ExecuteRequest, stream *connect.ServerStream[executorpb.ExecuteResponse]) error {
		return stream.Send(textResult("token=" + scrubSecret + "!"))
	}}
	ec := newScrubClient(t, p, "u1", fake)

	res, err := (&workspaceClient{executorClient: ec}).Execute(context.Background(), "bash", nil)
	c.NoError(err)
	c.Eq("token=[secret:github.token]!", res.Text)
}

func TestExecuteResultScrubsAValueSplitAcrossTextBlocks(t *testing.T) {
	c := assert.NewAborting(t)
	p := New(nil)
	p.SetScrubber(scrubber())
	fake := &scrubFakeExecutor{exec: func(_ *executorpb.ExecuteRequest, stream *connect.ServerStream[executorpb.ExecuteResponse]) error {
		return stream.Send(&executorpb.ExecuteResponse{
			Event: &executorpb.ExecuteResponse_Result{
				Result: &executorpb.Result{
					Content: []*executorpb.ContentBlock{
						{Block: &executorpb.ContentBlock_Text{Text: scrubSecret[:7]}},
						{Block: &executorpb.ContentBlock_Text{Text: scrubSecret[7:]}},
					},
				},
			},
		})
	}}
	ec := newScrubClient(t, p, "u1", fake)

	res, err := ec.Execute(context.Background(), "bash", nil)
	c.NoError(err)
	c.Eq("[secret:github.token]", res.Text, "the decoded concatenation must be scrubbed too")
}

func TestExecuteFailureMessageIsScrubbed(t *testing.T) {
	c := assert.NewAborting(t)
	p := New(nil)
	p.SetScrubber(scrubber())
	fake := &scrubFakeExecutor{exec: func(_ *executorpb.ExecuteRequest, stream *connect.ServerStream[executorpb.ExecuteResponse]) error {
		return stream.Send(&executorpb.ExecuteResponse{
			Event: &executorpb.ExecuteResponse_Failed{
				Failed: &executorpb.Failure{Code: executorpb.Failure_CODE_TOOL_FAILED, Message: "cannot read " + scrubSecret},
			},
		})
	}}
	ec := newScrubClient(t, p, "u1", fake)

	_, err := ec.Execute(context.Background(), "bash", nil)
	c.Error(err)
	c.StrContains(err.Error(), "[secret:github.token]")
	c.NotStrContains(err.Error(), scrubSecret)
}

func TestJobOutputRereadsAHiddenValueAtEverySplit(t *testing.T) {
	c := assert.NewAborting(t)
	p := New(nil)
	p.SetScrubber(scrubber())
	before := strings.Repeat("b", 120)
	after := strings.Repeat("a", 120)
	full := before + scrubSecret + after

	// The job has written `before` plus split bytes of the value when the
	// first poll happens; the second poll sees the finished job.
	for split := 0; split <= len(scrubSecret); split++ {
		written := int64(len(before) + split)
		fake := &scrubFakeExecutor{output: func(since int64) *executorpb.JobOutputResponse {
			if since == 0 {
				return &executorpb.JobOutputResponse{
					Data:   []byte(full[:written]),
					Total:  written,
					Exited: false,
					Found:  true,
				}
			}
			if since > int64(len(full)) {
				since = int64(len(full))
			}
			return &executorpb.JobOutputResponse{
				Data:   []byte(full[since:]),
				Total:  int64(len(full)),
				Exited: true,
				Found:  true,
			}
		}}
		ec := newScrubClient(t, p, "u1", fake)

		first, err := ec.JobOutput(context.Background(), "job-1", 0)
		c.NoError(err)
		c.NotEmpty(first.Data, "split at %d must release the filler prefix", split)
		c.Eq(int64(len(before)), first.Total, "split at %d: Total shortened by exactly the held bytes", split)

		second, err := ec.JobOutput(context.Background(), "job-1", first.Total)
		c.NoError(err)
		c.Eq(before+"[secret:github.token]"+after, first.Data+second.Data, "split at %d", split)
	}
}

func TestJobOutputReleasesTextThatCannotBeginAForm(t *testing.T) {
	c := assert.NewAborting(t)
	p := New(nil)
	p.SetScrubber(scrubber())
	full := strings.Repeat("server log line\n", 10)
	fake := &scrubFakeExecutor{output: func(since int64) *executorpb.JobOutputResponse {
		if since > int64(len(full)) {
			since = int64(len(full))
		}
		return &executorpb.JobOutputResponse{
			Data:   []byte(full[since:]),
			Total:  int64(len(full)),
			Exited: false,
			Found:  true,
		}
	}}
	ec := newScrubClient(t, p, "u1", fake)

	snap, err := ec.JobOutput(context.Background(), "job-1", 0)
	c.NoError(err)
	c.Eq(int64(len(full)), snap.Total, "a running job's ordinary tail is not withheld")
	c.Eq(full, snap.Data)
}

func TestJobOutputScrubsAnExitedJobWhole(t *testing.T) {
	c := assert.NewAborting(t)
	p := New(nil)
	p.SetScrubber(scrubber())
	full := "before " + scrubSecret + " after"
	fake := &scrubFakeExecutor{output: func(since int64) *executorpb.JobOutputResponse {
		if since > int64(len(full)) {
			since = int64(len(full))
		}
		return &executorpb.JobOutputResponse{
			Data:   []byte(full[since:]),
			Total:  int64(len(full)),
			Exited: true,
			Found:  true,
		}
	}}
	ec := newScrubClient(t, p, "u1", fake)

	snap, err := ec.JobOutput(context.Background(), "job-1", 0)
	c.NoError(err)
	c.Eq(int64(len(full)), snap.Total, "a finished job reports its real total")
	c.Eq("before [secret:github.token] after", snap.Data)
}

func TestUnownedExecutorIsNotScrubbed(t *testing.T) {
	c := assert.NewAborting(t)
	p := New(nil)
	p.SetScrubber(scrubber())
	fake := &scrubFakeExecutor{exec: func(_ *executorpb.ExecuteRequest, stream *connect.ServerStream[executorpb.ExecuteResponse]) error {
		return stream.Send(textResult(scrubSecret))
	}}
	ec := newScrubClient(t, p, "", fake)

	res, err := ec.Execute(context.Background(), "bash", nil)
	c.NoError(err)
	c.Eq(scrubSecret, res.Text, "an empty owner id has no secrets to hide")
}

func TestScrubberInstalledAfterTheConnectionIsUsed(t *testing.T) {
	c := assert.NewAborting(t)
	p := New(nil)
	fake := &scrubFakeExecutor{exec: func(_ *executorpb.ExecuteRequest, stream *connect.ServerStream[executorpb.ExecuteResponse]) error {
		return stream.Send(textResult(scrubSecret))
	}}
	ec := newScrubClient(t, p, "u1", fake)

	before, err := ec.Execute(context.Background(), "bash", nil)
	c.NoError(err)
	c.Eq(scrubSecret, before.Text, "no scrubber installed yet")

	p.SetScrubber(scrubber())
	after, err := ec.Execute(context.Background(), "bash", nil)
	c.NoError(err)
	c.Eq("[secret:github.token]", after.Text, "the connection resolves the installed scrubber per call")
}

func TestScrubForResolvesTheExecutorsOwner(t *testing.T) {
	c := assert.NewAborting(t)
	p := New(nil)
	p.SetScrubber(scrubber())
	p.live["e1"] = &liveConn{executor: executors.Executor{ID: "e1", OwnerUserID: "u1"}}

	c.Eq("[secret:github.token]", p.ScrubFor("e1")(scrubSecret))
	c.Eq(scrubSecret, p.ScrubFor("unknown")(scrubSecret), "an unknown executor is identity")

	p.SetScrubber(nil)
	c.Eq(scrubSecret, p.ScrubFor("e1")(scrubSecret), "clearing the scrubber restores identity")
}

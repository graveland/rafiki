// SPDX-License-Identifier: Apache-2.0

package session_test

import (
	"encoding/base64"
	"strings"
	"testing"
	"time"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/tui/session"

	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func textEvent(childID, text string) *rafikiv1.Event {
	return &rafikiv1.Event{
		ChildId: childID,
		Payload: &rafikiv1.Event_UserMessage{UserMessage: &rafikiv1.UserMessage{
			Content: []*rafikiv1.ContentBlock{{
				Index: 0,
				Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: text}},
			}},
		}},
	}
}

func TestApplyUserMessage(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_test")
	s.Apply(textEvent("c_test", "hello"))
	c.Require().Len(s.Blocks, 1, "blocks = %d, want 1", len(s.Blocks))
	b := s.Blocks[0]
	c.False(b.Kind != session.KindUser || b.Text != "hello" || !b.Final, "block = %+v, want KindUser text=hello final=true", b)
}

func TestApplyIgnoresAnotherChildsEvent(t *testing.T) {
	s := session.New("c_mine")
	s.Apply(textEvent("c_theirs", "not for me"))
	assert.NewAborting(t).Empty(s.Blocks, "blocks = %d, want 0 -- a session must ignore another child's event", len(s.Blocks))
}

func TestApplyAssistantMessage(t *testing.T) {
	s := session.New("c_test")
	s.Apply(&rafikiv1.Event{
		ChildId: "c_test",
		Payload: &rafikiv1.Event_AssistantMessage{AssistantMessage: &rafikiv1.AssistantMessage{
			Content: []*rafikiv1.ContentBlock{{
				Index: 0,
				Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: "hi back"}},
			}},
		}},
	})
	assert.NewAborting(t).Len(s.Blocks, 1, "blocks = %d, want 1", len(s.Blocks))
	if s.Blocks[0].Kind != session.KindAssistant || !s.Blocks[0].Final {
		t.Errorf("kind=%v final=%v, want KindAssistant final=true", s.Blocks[0].Kind, s.Blocks[0].Final)
	}
}

func TestStreamingTurn(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_test")

	s.Apply(&rafikiv1.Event{ChildId: "c_test",
		Payload: &rafikiv1.Event_TurnStart{TurnStart: &rafikiv1.TurnStart{}}})
	c.Require().False(len(s.Blocks) != 1 || s.Blocks[0].Final, "TurnStart should create a non-final block")

	s.Apply(&rafikiv1.Event{ChildId: "c_test",
		Payload: &rafikiv1.Event_ContentBlockDelta{ContentBlockDelta: &rafikiv1.ContentBlockDelta{
			Delta: &rafikiv1.ContentBlockDelta_Text{Text: "streaming"},
		}}})
	c.Eq("streaming", s.LastAssistant().Text, "text")

	s.Apply(&rafikiv1.Event{ChildId: "c_test",
		Payload: &rafikiv1.Event_TurnEnd{TurnEnd: &rafikiv1.TurnEnd{}}})
	c.Require().True(s.LastAssistant().Final, "TurnEnd should finalize the block")
}

func TestToolExecution(t *testing.T) {
	s := session.New("c_test")
	s.Apply(&rafikiv1.Event{ChildId: "c_test",
		Payload: &rafikiv1.Event_TurnStart{TurnStart: &rafikiv1.TurnStart{}}})

	s.Apply(&rafikiv1.Event{ChildId: "c_test",
		Payload: &rafikiv1.Event_ToolExecutionStart{ToolExecutionStart: &rafikiv1.ToolExecutionStart{
			ToolUseId: "tu_1", Name: "bash",
		}}})
	last := s.LastAssistant()
	assert.NewAborting(t).False(len(last.ToolCalls) != 1 || !last.ToolCalls[0].Running, "ToolExecutionStart should add a running tool call")

	s.Apply(&rafikiv1.Event{ChildId: "c_test",
		Payload: &rafikiv1.Event_ToolExecutionEnd{ToolExecutionEnd: &rafikiv1.ToolExecutionEnd{
			ToolUseId: "tu_1", Duration: durationpb.New(1500 * time.Millisecond),
		}}})
	last = s.LastAssistant()
	if last.ToolCalls[0].Running || last.ToolCalls[0].DurationMs != 1500 {
		t.Errorf("running=%v durationMs=%d, want false/1500",
			last.ToolCalls[0].Running, last.ToolCalls[0].DurationMs)
	}
}

func TestCursorTracksHighestOrdinalAndZeroIsLegal(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_test")
	c.Require().False(s.HasCursor, "a fresh session must have no cursor")

	zero := int32(0)
	ev := textEvent("c_test", "first")
	ev.Ordinal = &zero
	s.Apply(ev)
	if !s.HasCursor || s.Cursor != 0 {
		t.Fatalf("cursor = %d hasCursor = %v, want 0/true -- ordinal 0 is legal",
			s.Cursor, s.HasCursor)
	}

	five := int32(5)
	ev5 := textEvent("c_test", "later")
	ev5.Ordinal = &five
	s.Apply(ev5)

	two := int32(2)
	ev2 := textEvent("c_test", "out of order")
	ev2.Ordinal = &two
	s.Apply(ev2)

	c.Eq(5, s.Cursor, "cursor")
}

// The rail and focus subscriptions overlap on the durable tier, so a focused
// child's turn_end and error events arrive on BOTH. Without ordinal dedupe an
// error appends its block twice and the transcript grows phantom entries.
func TestDuplicateOrdinalIsIgnored(t *testing.T) {
	c := assert.NewAborting(t)
	s := session.New("c_1")
	errEv := func(ord int32) *rafikiv1.Event {
		return &rafikiv1.Event{ChildId: "c_1", Ordinal: &ord,
			Payload: &rafikiv1.Event_Error{Error: &rafikiv1.ErrorEvent{
				Code: "boom", Message: "upstream died"}}}
	}
	s.Apply(errEv(4))
	s.Apply(errEv(4)) // same ordinal, delivered by the other subscription
	c.Len(s.Blocks, 1, "blocks = %d, want 1 -- the duplicate must be dropped", len(s.Blocks))
	s.Apply(errEv(5))
	c.Len(s.Blocks, 2, "blocks = %d, want 2 -- a genuinely new ordinal must still apply", len(s.Blocks))
}

// Anthropic puts tool_result in the USER message following the tool_use, and
// TextFromContent reads text blocks only — so those messages rendered as EMPTY
// user bubbles and every tool's output was dropped. One blank bubble per tool
// call, no output anywhere.
func TestToolResultAttachesToItsCallAndAddsNoBubble(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_1")
	s.Apply(&rafikiv1.Event{ChildId: "c_1", Payload: &rafikiv1.Event_AssistantMessage{
		AssistantMessage: &rafikiv1.AssistantMessage{Content: []*rafikiv1.ContentBlock{{
			Block: &rafikiv1.ContentBlock_ToolUse{ToolUse: &rafikiv1.ToolUseBlock{
				Id: "tu_1", Name: "bash", InputJson: `{"command":"ls"}`}},
		}}},
	}})
	s.Apply(&rafikiv1.Event{ChildId: "c_1", Payload: &rafikiv1.Event_UserMessage{
		UserMessage: &rafikiv1.UserMessage{Content: []*rafikiv1.ContentBlock{{
			Block: &rafikiv1.ContentBlock_ToolResult{ToolResult: &rafikiv1.ToolResultBlock{
				ToolUseId: "tu_1",
				Content: []*rafikiv1.ContentBlock{{
					Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: "a.go\nb.go"}}}},
			}}},
		}},
	}})

	c.Require().Len(s.Blocks, 1, "got %d blocks, want 1 — a results-only message must add no user bubble", len(s.Blocks))
	calls := s.Blocks[0].ToolCalls
	c.Require().Len(calls, 1, "got %d tool calls, want 1", len(calls))
	c.Eq(`{"command":"ls"}`, calls[0].Input, "input")
	c.Eq("a.go\nb.go", calls[0].Result, "result")
}

// A user message with real text alongside results still renders its text.
func TestUserTextAlongsideAResultStillRenders(t *testing.T) {
	s := session.New("c_1")
	s.Apply(&rafikiv1.Event{ChildId: "c_1", Payload: &rafikiv1.Event_UserMessage{
		UserMessage: &rafikiv1.UserMessage{Content: []*rafikiv1.ContentBlock{
			{Block: &rafikiv1.ContentBlock_ToolResult{ToolResult: &rafikiv1.ToolResultBlock{ToolUseId: "tu_x"}}},
			{Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: "and also this"}}},
		}},
	}})
	if len(s.Blocks) != 1 || s.Blocks[0].Text != "and also this" {
		t.Fatalf("blocks = %+v, want the user's text preserved", s.Blocks)
	}
}

// The assistant message naming a tool_use is published BEFORE the tool runs, so
// tool_execution_start is normally not new. Appending unconditionally listed
// every call twice — invisible while fundi published no assistant messages,
// immediate once it did.
func TestToolExecutionStartDoesNotDuplicateAKnownCall(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_1")
	s.Apply(&rafikiv1.Event{ChildId: "c_1", Payload: &rafikiv1.Event_AssistantMessage{
		AssistantMessage: &rafikiv1.AssistantMessage{Content: []*rafikiv1.ContentBlock{{
			Block: &rafikiv1.ContentBlock_ToolUse{ToolUse: &rafikiv1.ToolUseBlock{
				Id: "tu_1", Name: "bash"}},
		}}},
	}})
	s.Apply(&rafikiv1.Event{ChildId: "c_1", Payload: &rafikiv1.Event_ToolExecutionStart{
		ToolExecutionStart: &rafikiv1.ToolExecutionStart{ToolUseId: "tu_1", Name: "bash"}}})

	c.Require().Eq(1, len(s.Blocks[0].ToolCalls), "got")
	c.True(s.Blocks[0].ToolCalls[0].Running, "tool_execution_start must mark the known call running")
}

// tool_execution_end is the more direct witness of a failure — it carries the
// tool's own error. A stored tool_result block whose is_error is absent must
// not turn that ✗ back into a ✓: it is the one direction that must never
// happen silently.
func TestAToolResultCannotDowngradeAKnownFailure(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_1")
	s.Apply(&rafikiv1.Event{ChildId: "c_1", Payload: &rafikiv1.Event_AssistantMessage{
		AssistantMessage: &rafikiv1.AssistantMessage{Content: []*rafikiv1.ContentBlock{{
			Block: &rafikiv1.ContentBlock_ToolUse{ToolUse: &rafikiv1.ToolUseBlock{
				Id: "tu_1", Name: "bash"}},
		}}},
	}})
	s.Apply(&rafikiv1.Event{ChildId: "c_1", Payload: &rafikiv1.Event_ToolExecutionEnd{
		ToolExecutionEnd: &rafikiv1.ToolExecutionEnd{ToolUseId: "tu_1", IsError: true}}})
	s.Apply(&rafikiv1.Event{ChildId: "c_1", Payload: &rafikiv1.Event_UserMessage{
		UserMessage: &rafikiv1.UserMessage{Content: []*rafikiv1.ContentBlock{{
			Block: &rafikiv1.ContentBlock_ToolResult{ToolResult: &rafikiv1.ToolResultBlock{
				ToolUseId: "tu_1", // is_error absent
				Content: []*rafikiv1.ContentBlock{{
					Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: "boom"}}}},
			}}},
		}},
	}})

	c.True(s.Blocks[0].ToolCalls[0].IsError, "a tool_result with no is_error downgraded a known failure to success")
	c.Eq("boom", s.Blocks[0].ToolCalls[0].Result, "result")
}

// An image block used to render as nothing at all, which is indistinguishable
// from a tool that returned nothing. The cockpit cannot draw pixels — a
// graphics escape written into a bubbletea View is parsed into ultraviolet's
// cell grid, has nowhere to live, and is dropped — so the image is carried as
// data on the block and named by the renderer instead.
func TestImageBlockIsNamedRatherThanDropped(t *testing.T) {
	c := assert.NewCollecting(t)
	// A real 1x1 PNG, so DecodeConfig has a header to read.
	png, err := base64.StdEncoding.DecodeString(
		"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==")
	c.Require().NoError(err)

	s := session.New("c_1")
	s.Apply(&rafikiv1.Event{ChildId: "c_1", Payload: &rafikiv1.Event_UserMessage{
		UserMessage: &rafikiv1.UserMessage{Content: []*rafikiv1.ContentBlock{{
			Block: &rafikiv1.ContentBlock_Image{Image: &rafikiv1.ImageBlock{
				MediaType: "image/png", Data: png}},
		}}},
	}})

	c.Require().Len(s.Blocks, 1, "got %d blocks, want the image to produce one", len(s.Blocks))
	c.Require().Len(s.Blocks[0].Images, 1, "images on the block")
	c.Eq("image/png", s.Blocks[0].Images[0].GetMediaType(), "image media type")
	c.Eq("", s.Blocks[0].Text, "the image must not leak into the block's text")
}

// An image and its text are different data on the same block: the renderer
// orders them (images before text for a user block), so flattening the image
// into the text would draw it in the wrong place.
func TestUserImageAndTextAreSeparate(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_1")
	s.Apply(&rafikiv1.Event{ChildId: "c_1", Payload: &rafikiv1.Event_UserMessage{
		UserMessage: &rafikiv1.UserMessage{Content: []*rafikiv1.ContentBlock{
			{Block: &rafikiv1.ContentBlock_Image{Image: &rafikiv1.ImageBlock{
				MediaType: "image/png", Data: []byte{1}}}},
			{Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: "look"}}},
		}},
	}})

	c.Require().Len(s.Blocks, 1, "blocks")
	c.Eq("look", s.Blocks[0].Text, "text")
	c.Require().Len(s.Blocks[0].Images, 1, "images")
	c.Eq("image/png", s.Blocks[0].Images[0].GetMediaType(), "image media type")
	c.NotStrContains(s.Blocks[0].Text, "\U0001f5bc", "the image must not be flattened into the text")
}

// A tool_result's images belong to the CALL it answers, not to a user block.
func TestToolResultImagesLandOnTheCall(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_1")
	s.Apply(&rafikiv1.Event{ChildId: "c_1", Payload: &rafikiv1.Event_AssistantMessage{
		AssistantMessage: &rafikiv1.AssistantMessage{Content: []*rafikiv1.ContentBlock{{
			Block: &rafikiv1.ContentBlock_ToolUse{ToolUse: &rafikiv1.ToolUseBlock{
				Id: "tu_1", Name: "read"}},
		}}},
	}})
	s.Apply(&rafikiv1.Event{ChildId: "c_1", Payload: &rafikiv1.Event_UserMessage{
		UserMessage: &rafikiv1.UserMessage{Content: []*rafikiv1.ContentBlock{{
			Block: &rafikiv1.ContentBlock_ToolResult{ToolResult: &rafikiv1.ToolResultBlock{
				ToolUseId: "tu_1",
				Content: []*rafikiv1.ContentBlock{
					{Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: "shot"}}},
					{Block: &rafikiv1.ContentBlock_Image{Image: &rafikiv1.ImageBlock{
						MediaType: "image/png", Data: []byte{1}}}},
				},
			}}},
		}},
	}})

	c.Require().Len(s.Blocks, 1, "a results-only message must add no user bubble")
	c.Require().Len(s.Blocks[0].ToolCalls, 1, "tool calls")
	call := s.Blocks[0].ToolCalls[0]
	c.Eq("shot", call.Result, "result")
	c.Require().Len(call.Images, 1, "images on the call")
	c.Eq("image/png", call.Images[0].GetMediaType(), "image media type")
}

// A results-only message that ALSO carries a top-level image must still append
// a block: the image has nowhere else to live, and dropping the len(images)
// clause from the guard would swallow it along with the results.
func TestResultsMessageWithTopLevelImageAppendsABlock(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_1")
	s.Apply(&rafikiv1.Event{ChildId: "c_1", Payload: &rafikiv1.Event_AssistantMessage{
		AssistantMessage: &rafikiv1.AssistantMessage{Content: []*rafikiv1.ContentBlock{{
			Block: &rafikiv1.ContentBlock_ToolUse{ToolUse: &rafikiv1.ToolUseBlock{
				Id: "tu_1", Name: "read"}},
		}}},
	}})
	s.Apply(&rafikiv1.Event{ChildId: "c_1", Payload: &rafikiv1.Event_UserMessage{
		UserMessage: &rafikiv1.UserMessage{Content: []*rafikiv1.ContentBlock{
			{Block: &rafikiv1.ContentBlock_ToolResult{ToolResult: &rafikiv1.ToolResultBlock{
				ToolUseId: "tu_1",
				Content: []*rafikiv1.ContentBlock{{
					Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: "shot"}}},
				}}}},
			{Block: &rafikiv1.ContentBlock_Image{Image: &rafikiv1.ImageBlock{
				MediaType: "image/png", Data: []byte{1}}}},
		}},
	}})

	c.Require().Len(s.Blocks, 2, "blocks")
	last := s.Blocks[1]
	c.Eq(session.KindUser, last.Kind, "last block kind")
	c.Require().Len(last.Images, 1, "images on the appended block")
	c.Eq("image/png", last.Images[0].GetMediaType(), "image media type")
}

// Images are part of what a block draws, so they are part of its
// fingerprint -- an image arriving on a live block must invalidate the cache.
func TestFingerprintChangesWhenAnImageArrives(t *testing.T) {
	c := assert.NewCollecting(t)
	img := &rafikiv1.ImageBlock{MediaType: "image/png", Data: []byte{1}}

	user := session.Block{Kind: session.KindUser, Text: "x"}
	withImage := session.Block{Kind: session.KindUser, Text: "x",
		Images: []*rafikiv1.ImageBlock{img}}
	c.NotEq(user.Fingerprint(), withImage.Fingerprint(), "user block fingerprint")

	plain := session.Block{Kind: session.KindAssistant,
		ToolCalls: []session.ToolCall{{ID: "t"}}}
	callImage := session.Block{Kind: session.KindAssistant,
		ToolCalls: []session.ToolCall{{ID: "t", Images: []*rafikiv1.ImageBlock{img}}}}
	c.NotEq(plain.Fingerprint(), callImage.Fingerprint(), "tool-call fingerprint")
}

// An undecodable or unknown image still gets named — the point is that
// something is there, not that we could parse it.
func TestUnreadableImageStillGetsAPlaceholder(t *testing.T) {
	c := assert.NewCollecting(t)
	got := session.ImagePlaceholder(&rafikiv1.ImageBlock{
		MediaType: "image/webp", Data: []byte("not really an image"),
	})
	c.StrContains(got, "image/webp", "placeholder")
	c.Eq("", session.ImagePlaceholder(nil), "a nil image must render as nothing")
}

// A tool result that arrives AFTER its assistant message must not be walled
// off behind the finalization watermark. renderer.Lines treats every block
// below Finalized as immutable and caches it once, so a block finalized
// before its tool calls resolve is frozen forever showing no result.
func TestAssistantBlockIsNotFinalizedUntilItsToolsResolve(t *testing.T) {
	c := assert.NewAborting(t)
	s := session.New("c1")

	s.Apply(&rafikiv1.Event{
		ChildId: "c1",
		Payload: &rafikiv1.Event_AssistantMessage{
			AssistantMessage: &rafikiv1.AssistantMessage{
				Content: []*rafikiv1.ContentBlock{{
					Index: 0,
					Block: &rafikiv1.ContentBlock_ToolUse{ToolUse: &rafikiv1.ToolUseBlock{
						Id: "tu_1", Name: "bash", InputJson: `{"command":"ls"}`,
					}},
				}},
			},
		},
	})

	c.Eq(0, s.Finalized, "Finalized")

	s.Apply(&rafikiv1.Event{
		ChildId: "c1",
		Payload: &rafikiv1.Event_UserMessage{
			UserMessage: &rafikiv1.UserMessage{
				Content: []*rafikiv1.ContentBlock{{
					Index: 0,
					Block: &rafikiv1.ContentBlock_ToolResult{ToolResult: &rafikiv1.ToolResultBlock{
						ToolUseId: "tu_1",
						Content: []*rafikiv1.ContentBlock{{
							Index: 0,
							Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: "go.mod"}},
						}},
					}},
				}},
			},
		},
	})

	c.Eq(1, s.Finalized, "Finalized")
}

// The anti-stall guard. A tool call that never returns must not park the
// watermark forever: every block after it would stay in the live region and
// be re-rendered on every tick, which is the 10.9ms-per-Update regime the
// two-axis renderer design exists to avoid.
func TestTurnEndSettlesBlocksWithUnansweredToolCalls(t *testing.T) {
	c := assert.NewAborting(t)
	s := session.New("c1")

	s.Apply(&rafikiv1.Event{
		ChildId: "c1",
		Payload: &rafikiv1.Event_AssistantMessage{
			AssistantMessage: &rafikiv1.AssistantMessage{
				Content: []*rafikiv1.ContentBlock{{
					Index: 0,
					Block: &rafikiv1.ContentBlock_ToolUse{ToolUse: &rafikiv1.ToolUseBlock{
						Id: "tu_orphan", Name: "bash",
					}},
				}},
			},
		},
	})
	c.Eq(0, s.Finalized, "Finalized")

	s.Apply(&rafikiv1.Event{
		ChildId: "c1",
		Payload: &rafikiv1.Event_TurnEnd{TurnEnd: &rafikiv1.TurnEnd{}},
	})

	c.Eq(len(s.Blocks), s.Finalized, "Finalized")
}

// ── compaction boundaries (design §7) ─────────────────────────────────────

func compactionEvent(childID string, pre, post *int32) *rafikiv1.Event {
	return &rafikiv1.Event{
		ChildId: childID,
		Payload: &rafikiv1.Event_CompactionBoundary{CompactionBoundary: &rafikiv1.CompactionBoundary{
			Trigger:    "auto",
			PreTokens:  pre,
			PostTokens: post,
		}},
	}
}

func i32(v int32) *int32 { return &v }

// A live event carries both tokens: the divider shows the rewrite as a ratio.
func TestCompactionBoundaryShowsBothTokenCounts(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_test")
	s.Apply(compactionEvent("c_test", i32(150000), i32(12000)))

	c.Require().Len(s.Blocks, 1, "blocks = %d, want 1", len(s.Blocks))
	b := s.Blocks[0]
	c.False(b.Kind != session.KindSystem || !b.Final, "block = kind %v final %v, want KindSystem final=true", b.Kind, b.Final)
	c.Eq("— context compacted · 150k → 12k tokens —", b.Text, "text")
}

// A reattach-synthesized event (built from a stored kind='compaction_summary'
// row, not the live stream) can only ever supply pre_tokens, approximate: no
// "→" and no post count.
func TestCompactionBoundaryWithPreTokensOnlyIsApproximate(t *testing.T) {
	s := session.New("c_test")
	s.Apply(compactionEvent("c_test", i32(90000), nil))

	b := s.Blocks[0]
	assert.NewCollecting(t).False(!strings.Contains(b.Text, "~") || strings.Contains(b.Text, "→"), "text = %q, want the approximate pre-only divider", b.Text)
}

// A boundary carrying the summary draws it after the divider as an injected
// block with its own kind, which is what the cockpit collapses and ^O expands;
// a boundary without one draws the divider alone.
func TestCompactionBoundarySummaryIsAnInjectedBlock(t *testing.T) {
	c := assert.NewAborting(t)
	s := session.New("c_test")
	ev := compactionEvent("c_test", i32(90000), nil)
	ev.GetCompactionBoundary().Summary = "the earlier context, restated"
	s.Apply(ev)

	c.Require().Len(s.Blocks, 2, "the divider and the summary")
	c.Eq(session.KindSystem, s.Blocks[0].Kind, "the divider stays a system block")
	sum := s.Blocks[1]
	c.Eq(session.KindInjected, sum.Kind, "the summary is injected, never user speech")
	c.Eq("compaction-summary", sum.InjectedKind, "summary kind")
	c.Eq("the earlier context, restated", sum.Text, "summary text")
	c.True(sum.Final, "the summary is final")

	bare := session.New("c_test")
	bare.Apply(compactionEvent("c_test", i32(90000), nil))
	c.Len(bare.Blocks, 1, "no summary, no extra block")
}

func TestCompactionBoundaryShowsAgentHandover(t *testing.T) {
	for _, tc := range []struct {
		name   string
		bytes  *int32
		source string
		want   string
	}{
		{"present", i32(128), "memory", "\u2014 context compacted by the agent (hand-over 128 bytes, from memory) \u2014"},
		{"zero", i32(0), "memory", "\u2014 context compacted by the agent (hand-over 0 bytes, from memory) \u2014"},
		{"absent", nil, "memory", "\u2014 context compacted by the agent \u2014"},
		{"missing_source", i32(128), "", "\u2014 context compacted by the agent (hand-over 128 bytes) \u2014"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			s := session.New("c_test")
			ev := compactionEvent("c_test", i32(90000), nil)
			cb := ev.GetCompactionBoundary()
			cb.Trigger = "compact"
			cb.HandoverBytes = tc.bytes
			cb.HandoverSource = tc.source
			s.Apply(ev)
			c.Require().Len(s.Blocks, 1, "divider only")
			c.Eq(session.KindSystem, s.Blocks[0].Kind, "divider kind")
			c.Eq(tc.want, s.Blocks[0].Text, "divider text")
		})
	}
}

func TestCompactionBoundaryWithoutTokensIsBare(t *testing.T) {
	s := session.New("c_test")
	s.Apply(compactionEvent("c_test", nil, nil))

	assert.NewCollecting(t).Eq("— context compacted —", s.Blocks[0].Text, "text")
}

// The cockpit clears its ⏳ pending echo only when an event appends a KindUser
// block — that predicate is the whole pending state machine, and the session's
// only contribution to it is which Kind it appends. A compaction boundary is
// mid-conversation, never the acknowledgement of a sent prompt, so it lands as
// a KindSystem divider and leaves the echo (and the user_message that finally
// confirms it) alone.
func TestCompactionBoundaryDoesNotClearPending(t *testing.T) {
	c := assert.NewAborting(t)
	s := session.New("c_test")
	// A prompt is in flight: the pending echo sits at the tail of the blocks.
	// The session never creates one itself (the cockpit renders its own ⏳ from
	// its pending field), so seed it by hand the way the state machine sees it.
	s.Blocks = append(s.Blocks, session.Block{Kind: session.KindPendingUser, Text: "go for it"})
	n := len(s.Blocks)

	s.Apply(compactionEvent("c_test", i32(150000), i32(12000)))
	c.Len(s.Blocks, n+1, "blocks = %d, want %d: the divider must append exactly one block", len(s.Blocks), n+1)
	if last := s.Blocks[len(s.Blocks)-1]; last.Kind != session.KindSystem {
		t.Errorf("compaction appended kind %v; a KindUser block here would clear the cockpit's ⏳ as if the sent message had come back", last.Kind)
	}

	// The confirming user_message still lands after the divider.
	s.Apply(textEvent("c_test", "go for it"))
	c.Len(s.Blocks, n+2, "blocks = %d, want %d: the confirming message must still append", len(s.Blocks), n+2)
	if last := s.Blocks[len(s.Blocks)-1]; last.Kind != session.KindUser || last.Text != "go for it" {
		t.Errorf("last block = kind %v text %q, want the confirming KindUser message", last.Kind, last.Text)
	}
	if s.Blocks[0].Kind != session.KindPendingUser || s.Blocks[0].Text != "go for it" {
		t.Errorf("pending echo = kind %v text %q, want it untouched by the compaction event", s.Blocks[0].Kind, s.Blocks[0].Text)
	}
}

// A compaction boundary is mid-conversation: unlike the Error and ChildExited
// cases it must NOT settleAll, or every tool call still in flight would be
// forced to resolve early. settleAll moves the watermark rather than touching
// Running, so the watermark — not Running alone — is what proves it was not
// called.
func TestCompactionBoundaryDoesNotSettleRunningToolCalls(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_test")
	s.Apply(&rafikiv1.Event{
		ChildId: "c_test",
		Payload: &rafikiv1.Event_AssistantMessage{
			AssistantMessage: &rafikiv1.AssistantMessage{
				Content: []*rafikiv1.ContentBlock{{
					Index: 0,
					Block: &rafikiv1.ContentBlock_ToolUse{ToolUse: &rafikiv1.ToolUseBlock{
						Id: "tu_1", Name: "bash", InputJson: `{"command":"sleep 60"}`,
					}},
				}},
			},
		},
	})
	s.Apply(&rafikiv1.Event{
		ChildId: "c_test",
		Payload: &rafikiv1.Event_ToolExecutionStart{ToolExecutionStart: &rafikiv1.ToolExecutionStart{
			ToolUseId: "tu_1", Name: "bash",
		}},
	})

	s.Apply(compactionEvent("c_test", i32(150000), i32(12000)))

	last := s.LastAssistant()
	c.True(last.ToolCalls[0].Running, "the tool call's Running was cleared by a compaction boundary; nothing mid-conversation may resolve an in-flight call")
	c.NotEq(len(s.Blocks), s.Finalized, "Finalized")
}

func retryEvent(childID string, willRetry bool, attempt int32, reason string) *rafikiv1.Event {
	return &rafikiv1.Event{
		ChildId: childID,
		Payload: &rafikiv1.Event_Retry{Retry: &rafikiv1.Retry{
			Attempt:   attempt,
			WillRetry: willRetry,
			Reason:    reason,
		}},
	}
}

// scheduleEvent is the will_retry=true half as the live daemon publishes it:
// the cause rides in reason, the fire instant structurally in
// resume_at. Anchored to time.Local because the session renders the
// instant in the viewer's zone — the same digits assert on any machine.
func scheduleEvent(childID string, resumeAt time.Time) *rafikiv1.Event {
	return &rafikiv1.Event{
		ChildId: childID,
		Payload: &rafikiv1.Event_Retry{Retry: &rafikiv1.Retry{
			Attempt:     1,
			WillRetry:   true,
			Reason:      "rate limited (HTTP 429)",
			ResumeAt:    timestamppb.New(resumeAt),
			MaxAttempts: 3,
		}},
	}
}

// The daemon's rate-limit auto-resume is Event_Retry's only producer: a
// scheduled resume must appear in the transcript as a system block naming
// when it fires, exactly as the rail's ⟳ names it in the tree — in the
// VIEWER's local zone, since the producing daemon's clock zone is arbitrary
// (a container runs UTC).
func TestRetryNoticeAppendsSystemBlock(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_test")
	s.Apply(scheduleEvent("c_test", time.Date(2026, 9, 26, 15, 4, 5, 0, time.Local)))

	c.Require().Len(s.Blocks, 1, "blocks = %d, want 1", len(s.Blocks))
	b := s.Blocks[0]
	c.False(b.Kind != session.KindSystem || !b.Final, "block = kind %v final %v, want KindSystem final=true", b.Kind, b.Final)
	c.StrContains(b.Text, "auto-resume scheduled for 15:04:05", "text")
	c.StrContains(b.Text, "rate limited (HTTP 429); ", "text")
	c.StrContains(b.Text, "(attempt 1/3)", "text")
}

// A schedule event with no fire instant — a producer that names none, or a
// row written before resume_at existed — falls back to the reason
// text verbatim rather than rendering a bogus zero time.
func TestRetryScheduleWithoutInstantFallsBackToReason(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_test")
	s.Apply(retryEvent("c_test", true, 1, "rate limited (HTTP 429); auto-resume scheduled for 01:10:30 (attempt 1/3)"))

	c.Require().Len(s.Blocks, 1, "blocks = %d, want 1", len(s.Blocks))
	c.StrContains(s.Blocks[0].Text, "01:10:30", "text")
}

// The resolution half (fired, cleared by a success, abandoned) clears the
// rail's glyph and must NOT append a transcript block: the turn that follows
// appends its own, and a "firing" divider between them would be noise.
func TestRetryResolutionAppendsNoBlock(t *testing.T) {
	s := session.New("c_test")
	s.Apply(scheduleEvent("c_test", time.Date(2026, 9, 26, 15, 4, 5, 0, time.Local)))
	s.Apply(retryEvent("c_test", false, 1, "auto-resume 1 firing"))

	assert.NewAborting(t).Len(s.Blocks, 1, "blocks = %d, want 1: the will_retry=false half appends nothing", len(s.Blocks))
}

// A retry notice is mid-conversation, not turn-ending: like the compaction
// boundary it must not settleAll, or a future mid-turn producer would freeze
// its in-flight tool calls without their results.
func TestRetryNoticeDoesNotSettleRunningToolCalls(t *testing.T) {
	s := session.New("c_test")
	s.Apply(&rafikiv1.Event{
		ChildId: "c_test",
		Payload: &rafikiv1.Event_AssistantMessage{
			AssistantMessage: &rafikiv1.AssistantMessage{
				Content: []*rafikiv1.ContentBlock{{
					Index: 0,
					Block: &rafikiv1.ContentBlock_ToolUse{ToolUse: &rafikiv1.ToolUseBlock{
						Id: "tu_1", Name: "bash", InputJson: `{"command":"sleep 60"}`,
					}},
				}},
			},
		},
	})
	s.Apply(&rafikiv1.Event{ChildId: "c_test", Payload: &rafikiv1.Event_ToolExecutionStart{
		ToolExecutionStart: &rafikiv1.ToolExecutionStart{ToolUseId: "tu_1", Name: "bash"},
	}})

	s.Apply(scheduleEvent("c_test", time.Date(2026, 9, 26, 15, 4, 5, 0, time.Local)))

	assert.NewCollecting(t).NotEq(len(s.Blocks), s.Finalized, "Finalized")
}

// A script child's stdout lands as a KindScriptOutput block carrying its
// stream name; stderr is distinguishable from stdout.
func TestApplyScriptOutput(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_s")
	s.Apply(&rafikiv1.Event{ChildId: "c_s", Payload: &rafikiv1.Event_ScriptOutput{
		ScriptOutput: &rafikiv1.ScriptOutput{Stream: "stdout", Text: "step 1\n"},
	}})
	s.Apply(&rafikiv1.Event{ChildId: "c_s", Payload: &rafikiv1.Event_ScriptOutput{
		ScriptOutput: &rafikiv1.ScriptOutput{Stream: "stderr", Text: "warn\n"},
	}})
	c.Require().Len(s.Blocks, 2, "blocks")
	c.Eq(session.KindScriptOutput, s.Blocks[0].Kind, "block[0] kind")
	c.Eq("stdout", s.Blocks[0].Stream, "block[0] stream")
	c.Eq("stderr", s.Blocks[1].Stream, "block[1] stream")
}

// ApplyHistory folds a script_output the same way, and — the invariant —
// never touches the cursor: a replayed log event's ordinal is the EVENT log's,
// and a session fed through ApplyHistory keeps whatever cursor its live feed
// established.
func TestApplyHistoryScriptOutputDoesNotMoveTheCursor(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_s")
	ord := int32(41)
	s.ApplyHistory(&rafikiv1.Event{ChildId: "c_s", Ordinal: &ord,
		Payload: &rafikiv1.Event_ScriptOutput{ScriptOutput: &rafikiv1.ScriptOutput{
			Stream: "stdout", Text: "from the log replay"}}})
	c.Require().Len(s.Blocks, 1, "blocks")
	c.False(s.HasCursor, "ApplyHistory set the cursor; the two ordinal spaces are unrelated")
}

// A ScriptReport renders as a system line naming the caller's kind.
func TestApplyScriptReport(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_s")
	s.Apply(&rafikiv1.Event{ChildId: "c_s", Payload: &rafikiv1.Event_ScriptReport{
		ScriptReport: &rafikiv1.ScriptReport{Kind: "progress", DataJson: `{"step": 3}`},
	}})
	c.Require().Len(s.Blocks, 1, "blocks")
	c.Eq(session.KindSystem, s.Blocks[0].Kind, "block kind")
	c.StrContains(s.Blocks[0].Text, "report: progress", "report text")
	c.StrContains(s.Blocks[0].Text, `"step": 3`, "report payload")
}

// scriptOut builds one ScriptOutput event for a child's stream.
func scriptOut(childID, stream, text string) *rafikiv1.Event {
	return &rafikiv1.Event{
		ChildId: childID,
		Payload: &rafikiv1.Event_ScriptOutput{ScriptOutput: &rafikiv1.ScriptOutput{
			Stream: stream, Text: text,
		}},
	}
}

// Adjacent ScriptOutput events of the SAME stream join when the prior block's
// text does not end with '\n': the daemon's coalescer splits an oversized line
// into pieces that carry no newline, and rendering those as separate blocks
// breaks the line mid-way. A block ending in '\n' opens the next normally,
// and a stderr event never joins a stdout block.
func TestApplyScriptOutputJoinsSplitPieces(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_script")
	// Shape 1: a single whole line.
	s.Apply(scriptOut("c_script", "stdout", "line one\n"))
	// Shapes 2+3: split piece 1, then split piece 2 + the remainder
	// (coalesced with nothing — the pieces carry no newline).
	s.Apply(scriptOut("c_script", "stdout", "a very long line, piece "))
	s.Apply(scriptOut("c_script", "stdout", "two and the remainder\n"))
	// A following whole line opens its own block.
	s.Apply(scriptOut("c_script", "stdout", "after\n"))

	c.Require().Len(s.Blocks, 3, "blocks = %d, want 3 (whole line, joined oversized line, after)", len(s.Blocks))
	c.Eq("line one\n", s.Blocks[0].Text, "block 0")
	c.Eq("a very long line, piece two and the remainder\n", s.Blocks[1].Text,
		"the oversized line's pieces did not join into one whole line")
	c.Eq("after\n", s.Blocks[2].Text, "block 2")

	// The joined block keeps the FIRST fragment's shape (final, same stream).
	c.True(s.Blocks[1].Final, "joined block not final")
	c.Eq("stdout", s.Blocks[1].Stream, "joined block stream")

	// Stream alternation never joins across streams, and a join never crosses
	// a non-ScriptOutput block.
	s2 := session.New("c_script2")
	s2.Apply(scriptOut("c_script2", "stdout", "out mid-line"))
	s2.Apply(scriptOut("c_script2", "stderr", "err line\n"))
	s2.Apply(scriptOut("c_script2", "stdout", "out again\n"))
	c.Require().Len(s2.Blocks, 3, "blocks = %d, want 3", len(s2.Blocks))
	c.Eq("out mid-line", s2.Blocks[0].Text, "stdout block joined across streams")
	c.Eq("err line\n", s2.Blocks[1].Text, "stderr block")
	c.Eq("stdout", s2.Blocks[2].Stream, "third block stream")

	// ApplyHistory folds through the same rule.
	s3 := session.New("c_script3")
	s3.ApplyHistory(scriptOut("c_script3", "stderr", "piece "))
	s3.ApplyHistory(scriptOut("c_script3", "stderr", "joined\n"))
	c.Require().Len(s3.Blocks, 1, "history blocks = %d, want 1", len(s3.Blocks))
	c.Eq("piece joined\n", s3.Blocks[0].Text, "history join")
}

// systemMessage builds one SystemMessage event: a stored system-role row the
// child's harness injected (a heartbeat nudge, an environment update, a
// file-changed notice).
func systemMessage(childID, text string) *rafikiv1.Event {
	return &rafikiv1.Event{
		ChildId: childID,
		Payload: &rafikiv1.Event_SystemMessage{SystemMessage: &rafikiv1.SystemMessage{
			Content: []*rafikiv1.ContentBlock{{
				Index: 0,
				Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: text}},
			}},
		}},
	}
}

// An injected system-role message is real history but not conversation, so it
// lands in its OWN kind: KindSystem already means an error or a compaction
// boundary, and those must stay always-visible. It is also mid-conversation --
// it must not resolve an in-flight tool call, and it must not clear the
// cockpit's ⏳ pending echo (that clears on KindUser only).
func TestSessionAppliesSystemMessage(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_test")
	s.Apply(&rafikiv1.Event{
		ChildId: "c_test",
		Payload: &rafikiv1.Event_AssistantMessage{
			AssistantMessage: &rafikiv1.AssistantMessage{
				Content: []*rafikiv1.ContentBlock{{
					Index: 0,
					Block: &rafikiv1.ContentBlock_ToolUse{ToolUse: &rafikiv1.ToolUseBlock{
						Id: "tu_1", Name: "bash", InputJson: `{"command":"sleep 60"}`,
					}},
				}},
			},
		},
	})
	s.Apply(&rafikiv1.Event{ChildId: "c_test", Payload: &rafikiv1.Event_ToolExecutionStart{
		ToolExecutionStart: &rafikiv1.ToolExecutionStart{ToolUseId: "tu_1", Name: "bash"},
	}})

	s.Apply(systemMessage("c_test", "heartbeat: keep going"))

	c.Require().Len(s.Blocks, 2, "blocks")
	got := s.Blocks[1]
	c.Eq(session.KindInjected, got.Kind, "an injected message must not land in KindSystem (errors and compaction boundaries) or KindUser (which clears the pending echo); kind")
	c.Eq("heartbeat: keep going", got.Text, "text")
	c.True(got.Final, "an injected block is settled the moment it is appended")

	last := s.LastAssistant()
	c.Require().NotNil(last, "the assistant block is gone")
	c.Require().Len(last.ToolCalls, 1, "tool calls")
	c.True(last.ToolCalls[0].Running, "an injected message resolved an in-flight tool call")
	c.NotEq(len(s.Blocks), s.Finalized, "Finalized: an injected message settled the live region")
}

// injectedUserMessage builds one user-role message carrying the harness's own
// injected blocks ahead of (or instead of) the user's own text.
func injectedUserMessage(childID string, injected, content []string) *rafikiv1.Event {
	blocks := func(texts []string) []*rafikiv1.ContentBlock {
		out := make([]*rafikiv1.ContentBlock, 0, len(texts))
		for i, t := range texts {
			out = append(out, &rafikiv1.ContentBlock{
				Index: int32(i),
				Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: t}},
			})
		}
		return out
	}
	return &rafikiv1.Event{
		ChildId: childID,
		Payload: &rafikiv1.Event_UserMessage{UserMessage: &rafikiv1.UserMessage{
			Injected: blocks(injected),
			Content:  blocks(content),
		}},
	}
}

// Injected blocks are the harness's words and precede the user's own, each list
// keeping the wire's order. They are never interleaved or reordered.
func TestInjectedBlocksPrecedeUserBlock(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_test")
	s.Apply(injectedUserMessage("c_test", []string{"A", "B"}, []string{"hi"}))

	c.Require().Len(s.Blocks, 3, "blocks")
	c.Eq(session.KindInjected, s.Blocks[0].Kind, "block[0] kind")
	c.Eq("A", s.Blocks[0].Text, "block[0] text")
	c.Eq(session.KindInjected, s.Blocks[1].Kind, "block[1] kind")
	c.Eq("B", s.Blocks[1].Text, "block[1] text")
	c.Eq(session.KindUser, s.Blocks[2].Kind, "block[2] kind")
	c.Eq("hi", s.Blocks[2].Text, "block[2] text")
}

// An injected-only message appends its injected block and NO KindUser block --
// a user block is what clears the cockpit's pending echo, and nothing the
// harness says on its own behalf acknowledges a prompt.
func TestInjectedOnlyMessageAppendsNoUserBlock(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_test")
	s.Apply(injectedUserMessage("c_test", []string{"A"}, nil))

	c.Require().Len(s.Blocks, 1, "blocks")
	c.Eq(session.KindInjected, s.Blocks[0].Kind, "block[0] kind")
	c.Eq("A", s.Blocks[0].Text, "block[0] text")
	for _, b := range s.Blocks {
		c.NotEq(session.KindUser, b.Kind, "an injected-only message appended a KindUser block")
	}
}

// The wire carries WHAT was injected, and the session keeps it: a client that
// decorates every injected message the same way cannot tell a daemon restart
// from a settled subagent, which is the whole reason the kind is on the wire.
func TestInjectedKindRidesTheBlock(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_test")

	ev := injectedUserMessage("c_test", []string{"a job exited"}, nil)
	ev.GetUserMessage().Injected[0].InjectedKind = "jobs"
	s.Apply(ev)

	c.Require().Len(s.Blocks, 1, "blocks")
	c.Eq(session.KindInjected, s.Blocks[0].Kind, "kind")
	c.Eq("jobs", s.Blocks[0].InjectedKind, "the injected kind is kept")
}

// A system-role row names its kind on the block; the session takes the first
// one it is given, because the message is one block per injected thing.
func TestSystemMessageKindRidesTheBlock(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_test")

	ev := systemMessage("c_test", "the daemon restarted")
	ev.GetSystemMessage().Content[0].InjectedKind = "daemon-restart"
	s.Apply(ev)

	c.Require().Len(s.Blocks, 1, "blocks")
	c.Eq("daemon-restart", s.Blocks[0].InjectedKind, "the injected kind is kept")
}

// ── provisional user blocks ───────────────────────────────────────────────

// linkedTextEvent is a stored user message the daemon linked to the send it
// delivered.
func linkedTextEvent(childID, messageID, text string) *rafikiv1.Event {
	ev := textEvent(childID, text)
	ev.GetUserMessage().MessageId = messageID
	return ev
}

// A claude send is acknowledged before its captured row exists. The provisional
// block has to hold the place ABOVE the reply already streaming: appending the
// canonical message when capture supplies it lands the prompt below the answer
// and moves the whole transcript under the reader.
func TestProvisionalUserBlockHoldsItsPlaceAboveTheReply(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_1")

	s.InsertProvisional("row-1", "hello")
	c.Require().Len(s.Blocks, 1, "the accepted send takes its own place")
	c.True(s.Blocks[0].Provisional, "and says it is provisional")
	c.Eq("row-1", s.Blocks[0].MessageID, "the block names the inbox row")
	c.Eq(0, s.Finalized, "the provisional block is in the live region, where its replacement can reach it")

	s.Apply(deltaEvent("c_1", "answering"))
	c.Require().Len(s.Blocks, 2, "the reply streams below the send")

	s.Apply(linkedTextEvent("c_1", "row-1", "hello"))

	c.Require().Len(s.Blocks, 2, "the canonical row replaced the provisional block instead of joining it")
	c.Eq(session.KindUser, s.Blocks[0].Kind, "block[0] kind")
	c.Eq("hello", s.Blocks[0].Text, "block[0] text")
	c.False(s.Blocks[0].Provisional, "the canonical row is not provisional")
	c.Eq("row-1", s.Blocks[0].MessageID, "block[0] message id")
	c.Eq(session.KindAssistant, s.Blocks[1].Kind, "block[1] kind")
	c.Eq("answering", s.Blocks[1].Text, "the reply is still below the prompt")
}

// The injected blocks ride with the message, so they take the provisional
// block's index and the user's own words land after them.
func TestLinkedMessageBringsItsInjectedBlocksAhead(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_1")

	s.InsertProvisional("row-1", "hello")
	s.Apply(deltaEvent("c_1", "answering"))

	ev := injectedUserMessage("c_1", []string{"A"}, []string{"hello"})
	ev.GetUserMessage().MessageId = "row-1"
	s.Apply(ev)

	c.Require().Len(s.Blocks, 3, "blocks")
	c.Eq(session.KindInjected, s.Blocks[0].Kind, "block[0] kind")
	c.Eq("A", s.Blocks[0].Text, "block[0] text")
	c.Eq(session.KindUser, s.Blocks[1].Kind, "block[1] kind")
	c.Eq("hello", s.Blocks[1].Text, "block[1] text")
	c.False(s.Blocks[1].Provisional, "block[1] is canonical")
	c.Eq(session.KindAssistant, s.Blocks[2].Kind, "block[2] kind")
}

// Nothing linked the send to a captured row, and the turn it asked for is over,
// so the block stands for a message this transcript will never receive.
func TestTurnEndDropsAnUnlinkedProvisional(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_1")

	s.InsertProvisional("row-1", "hello")
	s.Apply(deltaEvent("c_1", "answering"))
	s.Apply(turnEndEvent("c_1"))

	c.Require().Len(s.Blocks, 1, "blocks")
	c.Eq(session.KindAssistant, s.Blocks[0].Kind, "only the reply remains")
	c.Eq(len(s.Blocks), s.Finalized, "the watermark cannot stand past the shorter transcript")
}

// A message the daemon could not link is somebody else's row: it adds a block
// and leaves the send standing.
func TestUnlinkedUserMessageDoesNotTouchAProvisional(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_1")

	s.InsertProvisional("row-1", "hello")
	s.Apply(textEvent("c_1", "somebody else"))

	c.Require().Len(s.Blocks, 2, "blocks")
	c.True(s.Blocks[0].Provisional, "the send still holds its place")
	c.Eq("hello", s.Blocks[0].Text, "block[0] text")
	c.Eq("somebody else", s.Blocks[1].Text, "block[1] text")
}

// The receipt and the linked capture race, and each side may arrive first: the
// id already in the transcript is what says the send is done.
func TestInsertProvisionalIsIdempotent(t *testing.T) {
	c := assert.NewCollecting(t)

	s := session.New("c_1")
	s.Apply(linkedTextEvent("c_1", "row-1", "hello"))
	s.InsertProvisional("row-1", "hello")
	c.Len(s.Blocks, 1, "a send already captured is not inserted a second time")
	c.False(s.Blocks[0].Provisional, "and the canonical row does not become provisional")

	twice := session.New("c_1")
	twice.InsertProvisional("row-1", "hello")
	twice.InsertProvisional("row-1", "hello")
	c.Len(twice.Blocks, 1, "a standing provisional block is not duplicated")

	twice.InsertProvisional("", "no send")
	c.Len(twice.Blocks, 1, "an empty id names no send and inserts nothing")
}

// An error settles every block, the provisional one included. The linked
// capture then replaces a block BELOW the watermark and inserts the injected
// ones below it, so the watermark has to come back — left alone it names rows
// that have moved, and renderer.Lines only drops its cache when it moves back.
func TestLinkedCaptureAfterASettleReopensTheWatermark(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_1")

	s.InsertProvisional("row-1", "hello")
	s.Apply(&rafikiv1.Event{ChildId: "c_1", Payload: &rafikiv1.Event_Error{
		Error: &rafikiv1.ErrorEvent{Code: "upstream", Message: "died"}}})
	c.Require().Eq(len(s.Blocks), s.Finalized, "an error settles everything, the provisional block included")

	ev := injectedUserMessage("c_1", []string{"A"}, []string{"hello"})
	ev.GetUserMessage().MessageId = "row-1"
	s.Apply(ev)

	c.Require().Len(s.Blocks, 3, "blocks")
	c.Eq(session.KindInjected, s.Blocks[0].Kind, "block[0] kind")
	c.Eq(session.KindUser, s.Blocks[1].Kind, "block[1] kind")
	c.False(s.Blocks[1].Provisional, "block[1] is canonical")
	c.Eq(0, s.Finalized, "the watermark is reopened at the row that changed, and stays there for the renderer")
}

// A linked capture can carry nothing of the user's own — a results-only or
// injected-only row — and then the provisional block is dropped and the id is
// the only trace left. A receipt joining afterwards must not put it back.
func TestLinkedCaptureWithoutContentIsRemembered(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_1")

	s.InsertProvisional("row-1", "hello")
	ev := injectedUserMessage("c_1", []string{"A"}, nil)
	ev.GetUserMessage().MessageId = "row-1"
	s.Apply(ev)

	c.Require().Len(s.Blocks, 1, "the linked capture left only what it injected")
	c.Eq(session.KindInjected, s.Blocks[0].Kind, "block[0] kind")

	s.InsertProvisional("row-1", "hello")
	c.Len(s.Blocks, 1, "a send already linked is never inserted again")
}

// ── inserting below a settled watermark ──────────────────────────────────

func childExitedEvent(childID string) *rafikiv1.Event {
	return &rafikiv1.Event{ChildId: childID,
		Payload: &rafikiv1.Event_ChildExited{ChildExited: &rafikiv1.ChildExited{}}}
}

// A settleAll that appends nothing — a child exit — leaves the open placeholder
// trailing and settles it. A provisional block then lands AHEAD of that
// placeholder, below the watermark, and the renderer had already cached the
// rows from there down. The watermark has to be reopened at the insert, or the
// next frame draws the rows it cached before the send arrived: the new block
// invisible and the old ones shifted under it.
//
// An ERROR settles just as hard but appends its own block first, so the
// placeholder is no longer trailing and the insert goes through the append
// branch, which moves nothing.
func TestProvisionalInsertAfterASettleReopensTheWatermark(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_1")

	s.Apply(turnStartEvent("c_1"))
	s.Apply(childExitedEvent("c_1"))
	c.Require().Eq(len(s.Blocks), s.Finalized, "a child exit settles everything, the placeholder included")

	s.InsertProvisional("row-1", "hello")

	c.Require().Len(s.Blocks, 2, "blocks")
	c.Eq(session.KindUser, s.Blocks[0].Kind, "the send lands ahead of the placeholder")
	c.Eq(session.KindAssistant, s.Blocks[1].Kind, "block[1] is the placeholder")
	c.Eq(0, s.Finalized, "the watermark is reopened where the send was inserted")
}

// The same hazard on the ordinary path: a child that exits mid-turn settles the
// placeholder, and the user message that lands ahead of it moves rows the
// renderer has already cached.
func TestUserMessageAfterASettleReopensTheWatermark(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_1")

	s.Apply(turnStartEvent("c_1"))
	s.Apply(childExitedEvent("c_1"))
	c.Require().Eq(len(s.Blocks), s.Finalized, "a child exit settles everything, the placeholder included")

	s.Apply(textEvent("c_1", "a steer"))

	c.Require().Len(s.Blocks, 2, "blocks")
	c.Eq("a steer", s.Blocks[0].Text, "the message lands ahead of the placeholder")
	c.Eq(0, s.Finalized, "the watermark is reopened where the message was inserted")
}

// And the same again on the branch that appends no KindUser block: an
// injected-only message (or a results-only one) still inserts its blocks ahead
// of the settled placeholder, so its caller must leave the reopened watermark
// where it is. Recomputing there walks the watermark forward past the rows that
// just moved, and renderer.Lines — which only drops its cache when the
// watermark moves BACK — then serves the frame it cached before the insert:
// the injected line missing, the placeholder still where it was.
func TestInjectedOnlyMessageAfterASettleReopensTheWatermark(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_1")

	s.Apply(turnStartEvent("c_1"))
	s.Apply(childExitedEvent("c_1"))
	c.Require().Eq(len(s.Blocks), s.Finalized, "a child exit settles everything, the placeholder included")

	s.Apply(injectedUserMessage("c_1", []string{"A"}, nil))

	c.Require().Len(s.Blocks, 2, "blocks")
	c.Eq(session.KindInjected, s.Blocks[0].Kind, "the injected block lands ahead of the placeholder")
	c.Eq("A", s.Blocks[0].Text, "block[0] text")
	c.Eq(session.KindAssistant, s.Blocks[1].Kind, "block[1] is the placeholder")
	c.Eq(0, s.Finalized, "the watermark is reopened at the insert index and stays there for the renderer")
}

// A result-kind ScriptReport is a top-level agent's recorded verdict: it lands
// as a KindResult block with its JSON-string payload decoded — not as a
// "report: result" system line and not as an assistant block (the model did
// not write a conversation turn here).
func TestApplyResultReportIsAResultBlock(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_top")
	s.Apply(&rafikiv1.Event{ChildId: "c_top", Payload: &rafikiv1.Event_ScriptReport{
		ScriptReport: &rafikiv1.ScriptReport{Kind: protocol.ResultKind, DataJson: `"DONE — two findings"`},
	}})
	c.Require().Len(s.Blocks, 1, "blocks")
	c.Eq(session.KindResult, s.Blocks[0].Kind, "block kind")
	c.Eq("DONE — two findings", s.Blocks[0].Text, "decoded verdict")
	c.True(s.Blocks[0].Final, "result block is final")
	c.Nil(s.LastAssistant(), "a result block must not be mistaken for an assistant turn")
	// A structured (non-string) payload survives verbatim.
	c.Eq(`{"findings":2}`, session.ResultText(`{"findings":2}`), "structured result")
}

// AppendResult backfills a verdict a client could not receive as an event, and
// never duplicates one it already holds (a live result block already in the
// session, or a second backfill on a re-fetch).
func TestAppendResultBackfillsOnce(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_top")
	c.True(s.AppendResult(`"DONE"`), "first append")
	c.False(s.AppendResult(`"DONE again"`), "second append must not duplicate")
	c.Require().Len(s.Blocks, 1, "blocks")
	c.Eq(session.KindResult, s.Blocks[0].Kind, "block kind")
	c.Eq("DONE", s.Blocks[0].Text, "text")
	c.True(s.Blocks[0].Final, "backfilled block is final")
}

// The focus replay of the very event the backfill came from must not show the
// verdict twice; a genuinely new (different) result still appends.
func TestBackfilledResultIsNotDuplicatedByItsReplay(t *testing.T) {
	c := assert.NewCollecting(t)
	s := session.New("c_top")
	c.True(s.AppendResult(`"DONE"`), "backfill")
	s.Apply(&rafikiv1.Event{ChildId: "c_top", Payload: &rafikiv1.Event_ScriptReport{
		ScriptReport: &rafikiv1.ScriptReport{Kind: protocol.ResultKind, DataJson: `"DONE"`},
	}})
	c.Len(s.Blocks, 1, "replayed backfilled result must not append a second block")
	s.Apply(&rafikiv1.Event{ChildId: "c_top", Payload: &rafikiv1.Event_ScriptReport{
		ScriptReport: &rafikiv1.ScriptReport{Kind: protocol.ResultKind, DataJson: `"NEXT"`},
	}})
	c.Require().Len(s.Blocks, 2, "a new result appends")
	c.Eq("NEXT", s.Blocks[1].Text, "second verdict text")
}

// A stored tool_result carries the call's start and end, so a transcript read
// from history still shows how long the call took. A live duration from
// tool_execution_end outranks it, and a zero live duration (start never seen)
// leaves the result's duration alone.
func TestToolResultTimesFillDuration(t *testing.T) {
	c := assert.NewAborting(t)
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	end := start.Add(1500 * time.Millisecond)
	toolUse := &rafikiv1.ContentBlock{
		Index: 0,
		Block: &rafikiv1.ContentBlock_ToolUse{ToolUse: &rafikiv1.ToolUseBlock{Id: "tu_1", Name: "bash"}},
	}
	applyResult := func(s *session.Session) {
		s.Apply(&rafikiv1.Event{ChildId: "c_test",
			Payload: &rafikiv1.Event_UserMessage{UserMessage: &rafikiv1.UserMessage{
				Content: []*rafikiv1.ContentBlock{{
					Index: 0,
					Block: &rafikiv1.ContentBlock_ToolResult{ToolResult: &rafikiv1.ToolResultBlock{
						ToolUseId: "tu_1",
						Content: []*rafikiv1.ContentBlock{{
							Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: "out"}},
						}},
						StartedAt: timestamppb.New(start),
						EndedAt:   timestamppb.New(end),
					}},
				}},
			}}})
	}
	newSession := func() *session.Session {
		s := session.New("c_test")
		s.Apply(&rafikiv1.Event{ChildId: "c_test",
			Payload: &rafikiv1.Event_AssistantMessage{AssistantMessage: &rafikiv1.AssistantMessage{
				Content: []*rafikiv1.ContentBlock{toolUse},
			}}})
		return s
	}

	// History only: the duration comes from the result block's times.
	s := newSession()
	applyResult(s)
	call := s.LastAssistant().ToolCalls[0]
	c.True(call.HasResult, "has result")
	c.Eq(int64(1500), call.DurationMs, "duration from the result times")

	// A live duration already given wins over the result's times.
	s = newSession()
	s.Apply(&rafikiv1.Event{ChildId: "c_test",
		Payload: &rafikiv1.Event_ToolExecutionEnd{ToolExecutionEnd: &rafikiv1.ToolExecutionEnd{
			ToolUseId: "tu_1", Duration: durationpb.New(2 * time.Second),
		}}})
	applyResult(s)
	c.Eq(int64(2000), s.LastAssistant().ToolCalls[0].DurationMs, "the live duration wins")

	// A zero live duration is the start-never-seen sentinel and does not
	// erase a duration the result block gave.
	s = newSession()
	applyResult(s)
	s.Apply(&rafikiv1.Event{ChildId: "c_test",
		Payload: &rafikiv1.Event_ToolExecutionEnd{ToolExecutionEnd: &rafikiv1.ToolExecutionEnd{
			ToolUseId: "tu_1", Duration: durationpb.New(0),
		}}})
	c.Eq(int64(1500), s.LastAssistant().ToolCalls[0].DurationMs, "zero live duration leaves the result's duration")

	// A live end event with no duration at all leaves it alone too.
	s = newSession()
	applyResult(s)
	s.Apply(&rafikiv1.Event{ChildId: "c_test",
		Payload: &rafikiv1.Event_ToolExecutionEnd{ToolExecutionEnd: &rafikiv1.ToolExecutionEnd{
			ToolUseId: "tu_1",
		}}})
	call = s.LastAssistant().ToolCalls[0]
	c.False(call.Running, "the live end still clears running")
	c.Eq(int64(1500), call.DurationMs, "an end with no duration leaves the result's duration")
}

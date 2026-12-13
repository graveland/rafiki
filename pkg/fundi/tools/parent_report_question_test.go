package tools

import (
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

// questionOperatorSentence is the exact sentence agent_report's description
// carries: with no parent the note still reaches the operator, but a QUESTION
// from a top-level agent is refused, so the child is told to ask with
// question_create instead.
const questionOperatorSentence = ` With no parent, your note still reaches the operator, but kind "question" from a TOP-LEVEL agent is refused`

// TestAgentReportDescriptionMentionsOperator pins the fundi face's wording: the
// description the child's model reads carries the exact operator sentence, so a
// top-level child knows a question goes to question_create now.
func TestAgentReportDescriptionMentionsOperator(t *testing.T) {
	ck := assert.NewAborting(t)
	desc := AgentReportBlueprint{}.Description()
	ck.True(strings.Contains(desc, questionOperatorSentence),
		"the fundi agent_report description must carry the operator sentence; got %q", desc)
}

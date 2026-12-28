// SPDX-License-Identifier: Apache-2.0

package demo

import (
	"crypto/rand"
	"fmt"
	"regexp"
	"strings"

	"go.graveland.dev/rafiki/pkg/inject"
)

// reply is one answer of the model: text, then at most one tool call. A reply with a
// refusal is an error of the provider instead.
type reply struct {
	Text    string
	Tool    string
	Input   map[string]any
	Refusal string
}

// scene is what the model does after one prompt, one reply for each request. The
// last one has no tool call, which ends the turn.
type scene struct {
	name string
	// words start the scene when the prompt has one of them.
	words []string
	play  func(prompt string) []reply
}

// Notice is said by every scene that a visitor could take for a real model.
const Notice = "This is a demonstration: my answers come from a script, not from a language model."

var help = Notice + ` The rest is real, so try these words in a message:

- **files**: I look at the files of a small project with a shell command
- **question**: I ask you something and wait for your answer
- **result**: I finish and record a result
- **notify**: I send you a notification that needs no answer
- **remember**: I propose a change to your standing instructions, for you to approve
- **explain**: I write a longer answer with a table and code
- **fail**: my model refuses, so that you see how trouble looks`

// scenes are tried in order, and the first with a matching word is played.
var scenes = []scene{
	{"fail", []string{"fail", "error", "trouble", "break"}, func(string) []reply {
		return []reply{{Refusal: "The scripted model refuses this request, because you asked to see a failure."}}
	}},
	{"remember", []string{"remember", "memory", "rule", "instruction"}, func(string) []reply {
		return []reply{
			{Text: "I can propose that as a standing instruction. It counts only when you approve it.", Tool: "memory_put", Input: map[string]any{
				"path": MemoryPrefix + ".prices-" + strings.ToLower(rand.Text()[:4]),
				"body": "# Prices\n\nAsk me before you change a price on the menu.\n",
			}},
			{Text: "Proposed. You find it under \"Memory approvals\", with what it would change."},
		}
	}},
	{"question", []string{"question", "ask", "decide", "decision"}, func(string) []reply {
		return []reply{
			{Text: "The new menu page is ready, and one decision is yours. I will ask you.", Tool: "question_create", Input: map[string]any{
				"title": "Publish the new menu page now, or test it first?",
				"body": "I would **test it first**: it takes ten minutes, and the bakery is open.\n\n" +
					"| | Publish now | Test first |\n|---|---|---|\n| Ready | at once | in ten minutes |\n| If something is wrong | customers see it | nobody does |\n\n" +
					"The change replaces `menu.json` and restarts the site. Going back takes a minute either way.",
				"options": []map[string]any{
					{"key": "test", "label": "Test it first", "detail": "I open the page on the test site and check every price."},
					{"key": "now", "label": "Publish it now", "detail": "I replace the page right away."},
				},
				"recommended": "test",
				"reason":      "Ten minutes cost nothing, and a wrong price would.",
			}},
			{Text: "I asked whether to publish or to test first, and wait for your answer. You can also reply with a question of your own."},
		}
	}},
	{"result", []string{"result", "finish", "done", "report"}, func(string) []reply {
		return []reply{
			{Text: "Checking the prices one last time.", Tool: "bash", Input: map[string]any{"command": "grep -c price menu.json"}},
			{Text: "All of them are there. I record the result.", Tool: "agent_result", Input: map[string]any{
				"result": "DONE: the menu page has all prices\nEvery item in `menu.json` has a price, and the page shows them.",
			}},
			{Text: "Finished. The result is in \"For you\" until you have seen it."},
		}
	}},
	{"notify", []string{"notify", "notification"}, func(string) []reply {
		return []reply{
			{Text: "I will let you know.", Tool: "notify_operator", Input: map[string]any{
				"title": "The bread is out of the oven", "body": "This message needs no answer. A tap opens the agent that sent it.",
			}},
			{Text: "Sent. It shows as a notification when this conversation is not in front of you."},
		}
	}},
	{"files", []string{"file", "code", "project", "command", "run", "look"}, func(string) []reply {
		return []reply{
			{Text: "Let me look at the project.", Tool: "bash", Input: map[string]any{"command": "ls -l && wc -l *"}},
			{Text: "The menu has the interesting part.", Tool: "read", Input: map[string]any{"path": "menu.json"}},
			{Text: "It is the web page of a small bakery: `site.py` shows what is in `menu.json`, and `README.md` says how to start it.\n\n" +
				"- The menu has **four items**, each with a price in cents.\n- The page has no tests yet.\n\nThe two commands above really ran on the server of this demonstration."},
		}
	}},
	{"explain", []string{"explain", "long", "story", "describe"}, func(string) []reply {
		return []reply{{Text: Notice + `

## How the menu page works

A request goes through **three steps**, and only the last one knows about HTML:

1. ` + "`load`" + ` reads the menu from the file
2. ` + "`check`" + ` refuses an item without a price
3. ` + "`page`" + ` writes the list

| Step | Fails when | Then |
|---|---|---|
| load | the file is missing | the old page stays |
| check | a price is missing | the item is left out |
| page | never | |

` + "```python\ndef page(menu):\n    rows = [f\"{item['name']}: {item['price'] / 100:.2f}\" for item in menu]\n    return \"\\n\".join(rows)\n```" + `

> A price is a whole number of cents, so that no rounding can change it.

Ask me about the **files** to see the real thing.`}}
	}},
}

// MemoryPrefix is where the scripted proposals go.
const MemoryPrefix = "user.auto-load.demo"

// sceneFor returns the replies to prompt.
func sceneFor(prompt string) []reply {
	words := strings.FieldsFunc(strings.ToLower(prompt), func(r rune) bool { return (r < 'a' || r > 'z') && r != '-' })
	for _, s := range scenes {
		for _, want := range s.words {
			for _, word := range words {
				if word == want || word == want+"s" {
					return s.play(prompt)
				}
			}
		}
	}
	return []reply{{Text: help}}
}

var questionHead = regexp.MustCompile(`^(q_\S+) .* rev (\d+)$`)

// questionScene returns the replies to an operator's action on a question, which
// arrives as the frame of questions.RenderFrame. Free text in it is quoted, so each
// line that starts like an action is one, and the last is the news.
func questionScene(frame string) []reply {
	lines := strings.Split(frame, "\n")
	answered, action := false, ""
	for _, line := range lines[1:] {
		for _, prefix := range []string{"answered by ", "reply from ", "withdrawn by "} {
			if strings.HasPrefix(line, prefix) {
				action, answered = prefix, prefix == "answered by "
			}
		}
	}
	head := questionHead.FindStringSubmatch(lines[0])
	switch {
	case answered:
		return []reply{
			{Text: "Thank you, that settles it.", Tool: "agent_result", Input: map[string]any{
				"result": "DONE: the menu page follows your answer\nYou decided, and I did the rest.",
			}},
			{Text: "I went on with your answer and recorded the result."},
		}
	case action == "reply from " && head != nil:
		var rev int64
		if _, err := fmt.Sscan(head[2], &rev); err != nil {
			break
		}
		return []reply{
			{Tool: "question_reply", Input: map[string]any{
				"id": head[1], "rev": rev,
				"text": "The test takes ten minutes and nobody sees the page meanwhile. (A real agent would answer what you wrote. " + Notice + ")",
			}},
			{Text: "I replied in the thread. The question stays open until you answer it."},
		}
	}
	return []reply{{Text: "Then I leave it as it is."}}
}

// injectedScene returns the replies to text that rafiki wrote.
func injectedScene(kind inject.Kind, body string) []reply {
	if kind == inject.KindQuestion {
		return questionScene(body)
	}
	return []reply{{Text: "Noted. There is nothing for me to do."}}
}

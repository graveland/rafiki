#!/usr/bin/env bash
# Minimal stand-in for `pi --mode rpc` used by controller tests.
# Behavior:
#   - On any get_state command, replies with a canned response immediately.
#   - On set_session_name, replies with success.
#   - On `__emit_event:<json>` command, echoes the JSON to stdout as an event.
#   - On a user message whose text is `__claude_init:<id>`, emits a claude
#     system/init carrying <id> and an assistant frame, and adopts <id> as the
#     session it holds.
#   - On a user message whose text is exactly `/clear`, emits a claude
#     system/init carrying `<held id>-cleared` and an assistant frame, and
#     adopts that as the session it now holds.
#   - On `__exit:<code>`, exits with that code.
#   - On `{"type":"__ctrl_test_emit",...}`, emits a test event then acks.
#   - On `{"type":"__ctrl_test_burst"}`, emits $FAKE_PI_BURST_TURNS complete
#     turns in ONE write (then exits, if $FAKE_PI_BURST_THEN_EXIT is set).
#   - On EOF, exits 0 after a brief delay (simulating shutdown handlers).
#
# Anything else: echoes a generic success response.
#
# $FAKE_PI_IGNORE_GET_STATE leaves the readiness probe unanswered, which is how a
# test reaches the daemon's "stalled" spawn outcome.
#
# Session identity:
#   By default each invocation creates a fresh session using $$ (PID) for
#   uniqueness. If --session <path> was passed on the command line the script
#   reports that path as the session file (simulating a resumed session), with
#   a derived SESSION_ID so integration tests can distinguish resumed vs fresh.

# If RAFIKI_TEST_SPAWN_LOG is set, append one line recording this invocation
# before doing anything else. Used by tests that need to count how many real
# OS processes were actually forked (e.g. a concurrent-Resume race test),
# which per-process bookkeeping in the controller can't prove on its own.
# Opt-in and off by default, so it does not affect any existing test.
if [ -n "$RAFIKI_TEST_SPAWN_LOG" ]; then
    printf 'spawn pid=%s\n' "$$" >> "$RAFIKI_TEST_SPAWN_LOG"
fi

# Allow tests to slow the shutdown.
SHUTDOWN_DELAY="${FAKE_PI_SHUTDOWN_DELAY:-0}"

# Parse --session <path> from argv so integration tests can verify whether
# RespawnChild correctly omits it for new_session (fresh) vs switch_session.
SESSION_FILE_ARG=""
args=("$@")
i=0
while [ "$i" -lt "${#args[@]}" ]; do
    if [ "${args[$i]}" = "--session" ]; then
        i=$((i+1))
        SESSION_FILE_ARG="${args[$i]}"
    fi
    i=$((i+1))
done

# Session info: unique per process unless --session was passed.
if [ -n "$SESSION_FILE_ARG" ]; then
    # Resuming an existing session: report the provided session file so tests
    # can assert that the session file is unchanged when --session is passed.
    SESSION_FILE="$SESSION_FILE_ARG"
    SESSION_ID="${FAKE_PI_SESSION_ID:-fake-sid-resume-$(basename "$SESSION_FILE_ARG" .jsonl)}"
else
    # Fresh session: use $$ (PID) for uniqueness so each invocation gets
    # distinct sessionId and sessionFile values.
    SESSION_FILE="${FAKE_PI_SESSION_FILE:-/tmp/fake/session-$$.jsonl}"
    SESSION_ID="${FAKE_PI_SESSION_ID:-fake-sid-$$}"
fi

SESSION_NAME="${FAKE_PI_SESSION_NAME:-}"
MODEL="${FAKE_PI_MODEL:-fake/model-1}"

if [ -n "$FAKE_CLAUDE_EARLY_INIT" ]; then
  SESSION_ID="early-accepted"
  for arg in "$@"; do
    if [ "$arg" = "--resume" ]; then SESSION_ID="early-unwitnessed"; break; fi
  done
  printf '{"type":"system","subtype":"init","session_id":"%s","model":"claude-test"}\n' "$SESSION_ID"
fi

while IFS= read -r line; do
  case "$line" in
    '{"type":"get_state"'*)
      if [ -n "$FAKE_PI_IGNORE_GET_STATE" ]; then
        # Deliberately silent. The daemon's spawn path waits for
        # response.get_state to release spawning→idle, so swallowing the probe
        # is how a test reaches the "stalled" spawn outcome.
        continue
      fi
      id=$(printf '%s' "$line" | sed -E 's/.*"id":"([^"]*)".*/\1/' 2>/dev/null)
      [ "$id" = "$line" ] && id=""
      printf '{"type":"response","command":"get_state","id":"%s","success":true,"data":{"sessionId":"%s","sessionFile":"%s","sessionName":"%s","model":{"id":"%s","provider":"fake"},"isStreaming":false,"messageCount":0,"thinkingLevel":"medium"}}\n' "$id" "$SESSION_ID" "$SESSION_FILE" "$SESSION_NAME" "$MODEL"
      ;;
    '{"type":"set_session_name"'*)
      name=$(printf '%s' "$line" | sed -E 's/.*"name":"([^"]*)".*/\1/')
      SESSION_NAME="$name"
      printf '{"type":"response","command":"set_session_name","success":true}\n'
      ;;
    __emit_event:*)
      json="${line#__emit_event:}"
      printf '%s\n' "$json"
      ;;
    '{"type":"user"'*'"content":"__clear_capture_busy"'*)
      sed -n '1,12p' "$FAKE_CLAUDE_CLEAR_CAPTURE"
      ;;
    '{"type":"user"'*'"content":"__clear_capture_first"'*)
      sed -n '1,13p' "$FAKE_CLAUDE_CLEAR_CAPTURE"
      ;;
    '{"type":"user"'*'"content":"__clear_capture_next"'*)
      sed -n '19,22p' "$FAKE_CLAUDE_CLEAR_CAPTURE"
      ;;
    '{"type":"user"'*'__claude_init:'*)
      # A claude-protocol user message whose text is `__claude_init:<id>`: report
      # a claude system/init carrying <id>, then the first frame of a turn.
      # claude children only forward prompt/steer frames, so this is the way a
      # test makes a claude-kind fake report a session id. The fake ADOPTS <id>
      # so a later `/clear` derives its new id from the id the daemon now holds.
      sid=$(printf '%s' "$line" | sed -E 's/.*__claude_init:([^"]+)".*/\1/')
      SESSION_ID="$sid"
      printf '{"type":"system","subtype":"init","session_id":"%s","model":"claude-test"}\n' "$sid"
      printf '{"type":"assistant","message":{"content":[{"type":"text","text":"hi"}]}}\n'
      printf '{"type":"result","subtype":"success","session_id":"%s","num_turns":1,"result":"hi"}\n' "$sid"
      ;;
    '{"type":"user"'*'"content":"/clear"'*)
      uuid=$(printf '%s' "$line" | sed -E 's/.*"uuid":"([^"]+)".*/\1/')
      if [ -n "$FAKE_CLAUDE_CLEAR_GATE" ]; then
        for ((n=0; n<400; n++)); do
          [ ! -f "$FAKE_CLAUDE_CLEAR_GATE" ] || break
          sleep 0.025
        done
      fi
      if [ "$FAKE_CLAUDE_CLEAR_ECHO_ORDER" = "before" ]; then
        printf '{"type":"user","isReplay":true,"uuid":"%s","session_id":"%s"}\n' "$uuid" "$SESSION_ID"
      fi
      if [ -n "$FAKE_CLAUDE_BUSY_ECHO_CAPTURE" ]; then
        # The earlier turn settles before reset. Replace only the input UUID
        # and the old session id to join the captured frame sequences.
        sed -n '13p' "$FAKE_CLAUDE_CLEAR_CAPTURE"
        sed "s/f4f23369-8afc-448e-a075-401da71ade07/$uuid/g;s/8a12cb29-c205-44f7-bac6-5efedcc56ec4/e68a8ffe-9ddf-4e60-b752-02c9bfbad3ef/g" "$FAKE_CLAUDE_BUSY_ECHO_CAPTURE"
      elif [ -n "$FAKE_CLAUDE_CLEAR_CAPTURE" ]; then
        # Replay the observed frames unchanged except for the managed input UUID.
        sed -n '14,18p' "$FAKE_CLAUDE_CLEAR_CAPTURE" | sed "s/b5fe2371-a01d-49bf-bd77-7c98d0e0682f/$uuid/"
      else
        # The same order, with deterministic session ids for lightweight fakes.
        old="$SESSION_ID"
        SESSION_ID="${SESSION_ID}-cleared"
        if [ "$FAKE_CLAUDE_BAD_CLEAR" = "no-uuid" ]; then
          printf '{"type":"conversation_reset","trigger":"clear","session_id":"%s"}\n' "$old"
        else
          printf '{"type":"conversation_reset","trigger":"clear","session_id":"%s","user_message_uuid":"%s"}\n' "$old" "$uuid"
        fi
        if [ "$FAKE_CLAUDE_BAD_CLEAR" = "assistant" ]; then
          printf '{"type":"assistant","session_id":"%s","message":{"content":[{"type":"text","text":"interposed"}]}}\n' "$old"
        fi
        printf '{"type":"system","subtype":"init","session_id":"%s","model":"claude-test"}\n' "$SESSION_ID"
        if [ "$FAKE_CLAUDE_CLEAR_ECHO_ORDER" = "after" ]; then
          printf '{"type":"user","isReplay":true,"uuid":"%s","session_id":"%s"}\n' "$uuid" "$SESSION_ID"
        fi
        printf '{"type":"result","subtype":"success","session_id":"%s","num_turns":0,"result":""}\n' "$SESSION_ID"
      fi
      ;;
    __exit:*)
      code="${line#__exit:}"
      exit "$code"
      ;;
    '{"type":"__ctrl_test_emit"'*)
      # Emit a test event then ack. Used by integration tests to populate the
      # ring buffer and trigger per-child subscriber delivery without needing a
      # real pi agent loop.
      # Format: {"type":"__ctrl_test_emit","eventType":"<event-type>"}
      evt=$(printf '%s' "$line" | sed -E 's/.*"eventType":"([^"]+)".*/\1/')
      if [ -n "$evt" ] && [ "$evt" != "$line" ]; then
        printf '{"type":"%s"}\n' "$evt"
      fi
      printf '{"type":"response","command":"__ctrl_test_emit","success":true}\n'
      ;;
    '{"type":"__ctrl_test_burst"'*)
      # Emit $FAKE_PI_BURST_TURNS complete turns (agent_start → agent_settled)
      # in a SINGLE write, with nothing between them. That is the point: the
      # whole burst lands in the daemon's stdout pipe at once, so the child's
      # state machine runs the full idle→streaming→idle round trip for every
      # turn far faster than the controller's monitor goroutine can consume the
      # bus. Used by the ctrl_child_status transition-loss test; no ack, so the
      # burst is the only thing on stdout.
      turns="${FAKE_PI_BURST_TURNS:-10}"
      burst=""
      i=0
      while [ "$i" -lt "$turns" ]; do
        burst="${burst}{\"type\":\"agent_start\"}
{\"type\":\"agent_settled\"}
"
        i=$((i+1))
      done
      printf '%s' "$burst"
      # Optionally exit in the same breath, so the process death races the
      # frames it just wrote. Used to prove the daemon still delivers a
      # transition recorded immediately before exit.
      if [ -n "$FAKE_PI_BURST_THEN_EXIT" ]; then
        exit 0
      fi
      ;;
    *)
      printf '{"type":"response","success":true}\n'
      ;;
  esac
done

# Stdin closed; simulate shutdown delay then exit cleanly.
if [ "$SHUTDOWN_DELAY" -gt 0 ]; then
  sleep "$SHUTDOWN_DELAY"
fi
exit 0

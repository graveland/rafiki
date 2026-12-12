-- Operator questions: a record the operator opens, never a retelling.
--
-- conversations.question is the question as it stands (its latest text, the
-- turn it is on and the answer, if any); conversations.question_event is the
-- thread and the history, one row per mutation. Clients always show the
-- question row, so an edit never has to be reconstructed from the thread.
--
-- delivered_seq is the asker's delivery cursor: the highest operator event seq
-- the asker has been given. The question record is therefore its own outbox --
-- an operator action has to reach the asker across crashes and across the asker
-- being down, and no second table is needed to remember how much of the record
-- it has seen.
--
-- `ledger` uses the task ledger's path namespace, so a project's tasks and its
-- questions sit under one path. `owner` is the asking child's owner, and every
-- read and write filters it before anything else: a foreign id is answered
-- exactly like a missing one.
CREATE TABLE IF NOT EXISTS conversations.question (
  id             text PRIMARY KEY,               -- q_<ulid>
  owner          text NOT NULL CHECK (owner <> ''),
  ledger         text NOT NULL,
  group_id       text,
  asked_by       text NOT NULL,                  -- child id
  asked_by_name  text NOT NULL DEFAULT '',
  title          text NOT NULL,
  body           text NOT NULL,
  options        jsonb NOT NULL DEFAULT '[]',    -- [{key,label,detail}]
  recommended    text NOT NULL DEFAULT '',
  reason         text NOT NULL DEFAULT '',
  rev            bigint NOT NULL DEFAULT 1,
  seq            bigint NOT NULL DEFAULT 0,
  delivered_seq  bigint NOT NULL DEFAULT 0,
  state          text NOT NULL DEFAULT 'open' CHECK (state IN ('open','answered','withdrawn')),
  answer_key     text NOT NULL DEFAULT '',
  answer_text    text NOT NULL DEFAULT '',
  answered_rev   bigint,
  answered_at    timestamptz,
  answered_by    text,
  created_at     timestamptz NOT NULL DEFAULT now(),
  updated_at     timestamptz NOT NULL DEFAULT now()
);

-- The queue: one owner's questions in creation order, filtered by state.
CREATE INDEX IF NOT EXISTS question_owner_state_idx
  ON conversations.question (owner, state, created_at, id);

-- An asker's open or undelivered questions: the resume and boot catch-up scan.
CREATE INDEX IF NOT EXISTS question_asker_idx
  ON conversations.question (asked_by) WHERE state = 'open' OR delivered_seq < seq;

CREATE TABLE IF NOT EXISTS conversations.question_event (
  question_id  text NOT NULL REFERENCES conversations.question(id),
  seq          bigint NOT NULL,
  author_kind  text NOT NULL CHECK (author_kind IN ('operator','asker')),
  author       text NOT NULL,
  kind         text NOT NULL CHECK (kind IN ('create','reply','edit','answer','withdraw')),
  rev          bigint NOT NULL,                  -- the revision it was made against
  text         text NOT NULL DEFAULT '',
  created_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (question_id, seq)
);

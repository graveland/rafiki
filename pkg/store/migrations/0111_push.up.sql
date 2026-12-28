-- Push notifications to phones, sent through a relay (pkg/push, pkg/pushdb).
--
-- push_server_key is the one Ed25519 key of this database. It is one row because
-- several daemons can share a database, and a phone gives its permit to the key.
-- The private half is sealed under RAFIKI_SECRETS_KEY.
CREATE TABLE IF NOT EXISTS conversations.push_server_key (
  one_row     boolean PRIMARY KEY DEFAULT true CHECK (one_row),
  key_id      text NOT NULL,
  sealed      bytea NOT NULL,
  public_key  bytea NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now()
);

-- One phone of one user. It belongs to the login token it was added with, and
-- conversations.push_device_live leaves it out as soon as that token or its user
-- is no longer valid, whoever revoked it.
CREATE TABLE IF NOT EXISTS conversations.push_device (
  id                  uuid PRIMARY KEY DEFAULT uuidv7(),
  owner               text NOT NULL CHECK (owner <> ''),
  install_id          text NOT NULL,                  -- chosen by the app
  token_id            uuid NOT NULL REFERENCES conversations.user_token(id) ON DELETE CASCADE,
  name                text NOT NULL,
  relay               text NOT NULL,
  permit              text NOT NULL,
  message_key         bytea NOT NULL,                 -- X25519, public
  kinds               text[] NOT NULL,
  badge               boolean NOT NULL,
  created_at          timestamptz NOT NULL DEFAULT now(),
  updated_at          timestamptz NOT NULL DEFAULT now(),
  gone_at             timestamptz,                    -- the relay no longer has the permit
  last_success_at     timestamptz,
  last_error          text NOT NULL DEFAULT '',
  last_error_at       timestamptz,
  last_count          integer NOT NULL DEFAULT 0,     -- the number the relay has for this permit
  last_background_at  timestamptz,
  UNIQUE (owner, install_id)
);
CREATE INDEX IF NOT EXISTS push_device_token_idx ON conversations.push_device (token_id);
CREATE INDEX IF NOT EXISTS push_device_permit_idx ON conversations.push_device (relay, permit);

CREATE OR REPLACE VIEW conversations.push_device_live AS
SELECT d.*
  FROM conversations.push_device d
  JOIN conversations.user_token t ON t.id = d.token_id AND t.user_id::text = d.owner
  JOIN conversations.users u ON u.id = t.user_id
 WHERE d.gone_at IS NULL AND t.revoked_at IS NULL AND u.deleted_at IS NULL
   AND (t.expires_at IS NULL OR t.expires_at > now());

-- What is due to be sent. A row says only that something about record_id changed;
-- the sender reads the record again, so a row can never announce an old state.
-- version counts the changes, so a change during a send is not lost with the row.
CREATE TABLE IF NOT EXISTS conversations.push_outbox (
  id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  device_id      uuid NOT NULL REFERENCES conversations.push_device(id) ON DELETE CASCADE,
  kind           text NOT NULL,
  record_id      text NOT NULL DEFAULT '',
  agent_id       text NOT NULL DEFAULT '',
  due_at         timestamptz NOT NULL,
  created_at     timestamptz NOT NULL DEFAULT now(),
  claimed_until  timestamptz,
  attempts       integer NOT NULL DEFAULT 0,
  version        bigint NOT NULL DEFAULT 1,
  UNIQUE (device_id, kind, record_id)
);
CREATE INDEX IF NOT EXISTS push_outbox_due_idx ON conversations.push_outbox (due_at);

-- The records a phone was told about and has not been told are closed.
CREATE TABLE IF NOT EXISTS conversations.push_shown (
  device_id  uuid NOT NULL REFERENCES conversations.push_device(id) ON DELETE CASCADE,
  record_id  text NOT NULL,
  shown_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (device_id, record_id)
);

-- Until when a user counts as sitting at a computer with the app open.
CREATE TABLE IF NOT EXISTS conversations.push_activity (
  owner         text PRIMARY KEY,
  active_until  timestamptz NOT NULL
);

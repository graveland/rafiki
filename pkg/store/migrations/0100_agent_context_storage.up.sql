-- Failed compactions remain exclusive and operator-cancellable. If a pre-fix
-- database has multiple open rows, refuse migration rather than pick a winner.
DROP INDEX IF EXISTS conversations.child_compaction_one_unfinished;
CREATE UNIQUE INDEX child_compaction_one_open ON conversations.child_compaction (child_id)
  WHERE phase IN ('admitted', 'draining', 'relaunching', 'delivering', 'failed');
DROP INDEX IF EXISTS conversations.child_compaction_by_daemon;

-- A launch id names one immutable checked prompt artifact, not the latest
-- pending pins. Stage it before releasing a launch; recover by exact runtime id.
CREATE TABLE conversations.child_pin_launch (
  child_id text NOT NULL,
  launch_id text NOT NULL CHECK (launch_id <> ''),
  snapshot jsonb NOT NULL,
  PRIMARY KEY (child_id, launch_id)
);


DROP TABLE conversations.child_pin_launch;
DROP INDEX conversations.child_compaction_one_open;
CREATE UNIQUE INDEX child_compaction_one_unfinished ON conversations.child_compaction (child_id)
  WHERE phase IN ('admitted', 'draining', 'relaunching', 'delivering');
CREATE INDEX child_compaction_by_daemon ON conversations.child_compaction (daemon_id, phase)
  WHERE phase IN ('admitted', 'draining', 'relaunching', 'delivering', 'failed');

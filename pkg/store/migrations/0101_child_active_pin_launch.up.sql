-- Last positively witnessed generation; an outstanding launch intent must
-- not overwrite this. NULL means no confirmed snapshot, not an empty prompt.
ALTER TABLE conversations.child ADD COLUMN active_pin_launch_id text;
ALTER TABLE conversations.child ADD CONSTRAINT child_active_pin_launch_fk
  FOREIGN KEY (child_id, active_pin_launch_id)
  REFERENCES conversations.child_pin_launch (child_id, launch_id);

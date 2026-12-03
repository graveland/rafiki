CREATE INDEX tasks_unfinished_assignee_idx ON conversations.tasks (assignee)
    WHERE assignee IS NOT NULL AND status IN ('pending','in_progress','blocked');

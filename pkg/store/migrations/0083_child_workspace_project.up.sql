ALTER TABLE conversations.child ADD COLUMN workspace_project jsonb;

UPDATE conversations.child
   SET workspace_project = config->'workspaceProject',
       config = config - 'workspaceProject'
 WHERE config ? 'workspaceProject';

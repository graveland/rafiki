UPDATE conversations.child
   SET config = jsonb_set(config, '{workspaceProject}', workspace_project)
 WHERE workspace_project IS NOT NULL;

ALTER TABLE conversations.child DROP COLUMN workspace_project;

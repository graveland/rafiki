package tools

import (
	"context"
	"fmt"

	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"
)

func init() {
	DefaultBlueprint.Register(&TaskAddBlueprint{})
	DefaultBlueprint.Register(&TaskUpdateBlueprint{})
	DefaultBlueprint.Register(&TaskDropBlueprint{})
	DefaultBlueprint.Register(&TaskListBlueprint{})
}

const (
	taskAddDescription = "Add tasks to your task list (task tracking / todo list). " +
		"Use this to decompose work into trackable units at the start of a multi-step " +
		"job, and to add tasks you discover along the way. Each item takes `content` " +
		"(imperative: \"Run the tests\") and `active_form` (present continuous: " +
		"\"Running the tests\"). Pass `parent` (a handle like \"2\") to nest new tasks " +
		"under an existing one. Returns your full list with each task's handle. " +
		"One task per meaningful unit of work - not one per tool call."

	taskUpdateDescription = "Change a task's status or name, or save a decision as a resolution memory. " +
		"Pass a list of changes by task handle; this touches only " +
		"the tasks you name and leaves every other task exactly as it was. Valid " +
		"statuses: pending, in_progress, blocked, completed, failed. Use `blocked` and " +
		"say what you are blocked on rather than leaving work in_progress indefinitely. " +
		"Use `failed` when you tried and could not - not `task_drop`. " +
		"A ledger with an exact auto-load label cannot save a resolution."

	taskDropDescription = "Abandon a task you are not going to do. Requires a " +
		"`reason`, because \"decomposed wrong\", \"turned out unnecessary\" and " +
		"\"superseded by a better approach\" are legitimate and quietly giving up is " +
		"not - if you tried and could not, use task_update with status=failed instead. " +
		"Dropping a task also drops its subtasks. Refuses if the task or any subtask " +
		"is assigned to another agent."

	taskListDescription = "Show your task list. With no arguments, shows your own " +
		"child ledger. Filter by `status`, by `metadata` key=value " +
		"pairs, or by `assignee` to inspect an agent you spawned. Dropped tasks are " +
		"hidden unless you pass include_dropped."
)

// --- task_add ---

var taskLedgerProperty = SchemaProperty{
	Name: "ledger", Type: "string",
	Description: "Ledger scope, e.g. projects.rafiki.memory_v2. Omit for your own agent ledger (child.<your child id>). Notes, discussion and decisions for a task live as memories under <ledger>.tasks.<handle>.",
}

type taskToolBinding struct {
	store    tasks.Store
	owner    string
	childID  string
	assignee string
}

func bindTaskTool(opts ToolOpts) taskToolBinding {
	assignee := opts.ChildID
	if assignee == "" {
		assignee = opts.TaskUserAssignee
	}
	return taskToolBinding{store: opts.Tasks, owner: opts.OwnerUserID, childID: opts.ChildID, assignee: assignee}
}

// ownerlessScope is an exact ledger boundary, not a prefix or an owner grant.
func (t taskToolBinding) ownerlessScope() string {
	if t.childID != "" && t.owner == "" {
		return tasks.ChildLedger("", t.childID).Scope
	}
	return ""
}

func (t taskToolBinding) ledger(verb, scope string, write bool) (tasks.Ledger, error) {
	if scope == "" {
		if t.childID == "" {
			return tasks.Ledger{}, fmt.Errorf("%s: no default ledger for a caller without a child id; pass ledger", verb)
		}
		scope = tasks.ChildLedger(t.owner, t.childID).Scope
	}
	if own := t.ownerlessScope(); own != "" && scope != own {
		return tasks.Ledger{}, fmt.Errorf("%s: an ownerless child may only access its own task ledger", verb)
	}
	valid := recall.ValidPath
	if write {
		valid = recall.ValidLedgerScope
	}
	if err := valid(scope); err != nil {
		return tasks.Ledger{}, fmt.Errorf("%s: ledger: %w", verb, err)
	}
	return tasks.Ledger{OwnerUserID: t.owner, Scope: scope}, t.checkStore(verb)
}

func (t taskToolBinding) checkStore(verb string) error {
	if t.store == nil {
		return fmt.Errorf("%s: task ledger unavailable", verb)
	}
	return nil
}

type TaskAddBlueprint struct{}

func (TaskAddBlueprint) Name() string        { return "task_add" }
func (TaskAddBlueprint) Description() string { return taskAddDescription }
func (TaskAddBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			taskLedgerProperty,
			{
				Name: "items", Type: "array",
				Description: "Tasks to add. One per meaningful unit of work.",
				Items: &Schema{
					Type: "object",
					Properties: []SchemaProperty{
						{Name: "content", Type: "string", Description: "Imperative form: \"Run the tests\""},
						{Name: "active_form", Type: "string", Description: "Present continuous: \"Running the tests\""},
						{Name: "name", Type: "string", Description: "Optional stable task name, unique in the ledger"},
						{Name: "metadata", Type: "object", Description: "Optional key=value annotations (project, priority, etc.)"},
					},
					Required: []string{"content", "active_form"},
				},
			},
			{
				Name: "parent", Type: "string",
				Description: "Handle of the parent task (e.g. \"2\") to nest new tasks under. Omit for top-level tasks.",
			},
		},
		Required: []string{"items"},
	}
}

func (TaskAddBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (TaskAddBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	return &taskAddTool{taskToolBinding: bindTaskTool(opts)}, nil
}

type taskAddTool struct {
	TaskAddBlueprint
	taskToolBinding
}

func (t *taskAddTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	type addItem struct {
		Name       string            `json:"name,omitempty"`
		Content    string            `json:"content"`
		ActiveForm string            `json:"active_form"`
		Metadata   map[string]string `json:"metadata,omitempty"`
	}
	var params struct {
		Ledger string    `json:"ledger,omitempty"`
		Items  []addItem `json:"items"`
		Parent string    `json:"parent,omitempty"`
	}
	if err := input.Unmarshal(&params); err != nil {
		return ToolResult{}, fmt.Errorf("task_add: invalid input: %w", err)
	}
	ledger, err := t.ledger(t.Name(), params.Ledger, true)
	if err != nil {
		return ToolResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}

	newItems := make([]tasks.NewTask, len(params.Items))
	for i, it := range params.Items {
		newItems[i] = tasks.NewTask{
			Name:                  it.Name,
			CreatedByConversation: ConversationIDFromContext(ctx),
			Content:               it.Content,
			ActiveForm:            it.ActiveForm,
			Metadata:              it.Metadata,
		}
	}
	_, err = t.store.Add(ctx, ledger, params.Parent, newItems)
	if err != nil {
		return ToolResult{}, fmt.Errorf("task_add: %w", err)
	}
	all, err := t.store.List(ctx, tasks.ListFilter{Ledger: &ledger, IncludeDropped: false})
	if err != nil {
		return ToolResult{}, fmt.Errorf("task_add: list: %w", err)
	}
	return NewTextResult(tasks.Render(all, false)), nil
}

// --- task_update ---

type TaskUpdateBlueprint struct{}

func (TaskUpdateBlueprint) Name() string        { return "task_update" }
func (TaskUpdateBlueprint) Description() string { return taskUpdateDescription }
func (TaskUpdateBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			taskLedgerProperty,
			{
				Name: "changes", Type: "array",
				Description: "Changes to apply. Each names a task and supplies a status, name, or resolution.",
				Items: &Schema{
					Type: "object",
					Properties: []SchemaProperty{
						{Name: "handle", Type: "string", Description: "Task handle, e.g. \"2\" or \"2.1\""},
						{Name: "status", Type: "string", Description: "One of: pending, in_progress, blocked, completed, failed"},
						{Name: "name", Type: "string", Description: "Set a stable task name, or pass an empty string to clear it"},
						{Name: "resolution", Type: "string", Description: "Save the decision as a memory. Use with completed or without a status change."},
					},
					Required: []string{"handle"},
				},
			},
		},
		Required: []string{"changes"},
	}
}

func (TaskUpdateBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (TaskUpdateBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	return &taskUpdateTool{taskToolBinding: bindTaskTool(opts), recall: opts.Recall}, nil
}

type taskUpdateTool struct {
	TaskUpdateBlueprint
	taskToolBinding
	recall RecallBinding
}

func (t *taskUpdateTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	type updateChange struct {
		Handle     string        `json:"handle"`
		Status     *tasks.Status `json:"status,omitempty"`
		Name       *string       `json:"name,omitempty"`
		Resolution *string       `json:"resolution,omitempty"`
	}
	var params struct {
		Ledger  string         `json:"ledger,omitempty"`
		Changes []updateChange `json:"changes"`
	}
	if err := input.Unmarshal(&params); err != nil {
		return ToolResult{}, fmt.Errorf("task_update: invalid input: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}

	ledger, err := t.ledger(t.Name(), params.Ledger, false)
	if err != nil {
		return ToolResult{}, err
	}
	needsLookup := false
	for _, ch := range params.Changes {
		if ch.Status != nil && !ch.Status.UserSettable() {
			return ToolResult{}, fmt.Errorf("task_update: invalid status %q; valid: pending, in_progress, blocked, completed, failed", *ch.Status)
		}
		if ch.Resolution != nil {
			if err := recall.ValidLedgerScope(ledger.Scope); err != nil {
				return ToolResult{}, fmt.Errorf("task_update: resolution: %w", err)
			}
			if t.recall == nil {
				return ToolResult{}, fmt.Errorf("task_update: resolution needs the memory store")
			}
			if ch.Status != nil && *ch.Status != tasks.StatusCompleted {
				return ToolResult{}, fmt.Errorf("task_update: resolution requires completed or no status")
			}
		}
		if ch.Status == nil && ch.Name == nil && ch.Resolution == nil {
			return ToolResult{}, fmt.Errorf("task_update: supply status, name, or resolution for %q", ch.Handle)
		}
		needsLookup = needsLookup || ch.Name != nil || ch.Resolution != nil
	}
	if writer, ok := t.store.(tasks.ResolutionWriter); ok && needsLookup {
		type actorBinding interface {
			BindTaskResolutionActor(context.Context) context.Context
		}
		if b, ok := t.recall.(actorBinding); ok {
			ctx = b.BindTaskResolutionActor(ctx)
		}
		changes := make([]tasks.ResolutionChange, 0, len(params.Changes))
		for _, ch := range params.Changes {
			changes = append(changes, tasks.ResolutionChange{Ref: ch.Handle, Status: ch.Status, Name: ch.Name, Resolution: ch.Resolution})
		}
		if _, err := writer.UpdateTaskResolution(ctx, ledger, changes); err != nil {
			return ToolResult{}, fmt.Errorf("task_update: %w", err)
		}
		all, err := t.store.List(ctx, tasks.ListFilter{Ledger: &ledger})
		if err != nil {
			return ToolResult{}, fmt.Errorf("task_update: list: %w", err)
		}
		return NewTextResult(tasks.Render(all, false)), nil
	}

	if needsLookup {
		// Resolve against the bound ledger before writing anything. Memory keys
		// use stable handles, even if a change named the task by its alias.
		rows, err := t.store.List(ctx, tasks.ListFilter{Ledger: &ledger, IncludeDropped: true})
		if err != nil {
			return ToolResult{}, fmt.Errorf("task_update: list: %w", err)
		}
		handles := make(map[string]string, len(rows))
		for _, row := range rows {
			handles[row.Handle] = row.Handle
			if row.Name != "" {
				handles[row.Name] = row.Handle
			}
		}
		for i := range params.Changes {
			ch := &params.Changes[i]
			handle, ok := handles[ch.Handle]
			if !ok {
				return ToolResult{}, fmt.Errorf("task_update: %w: %q", tasks.ErrNotFound, ch.Handle)
			}
			ch.Handle = handle
		}
	}
	changes := make([]tasks.Change, 0, len(params.Changes))
	for _, ch := range params.Changes {
		if ch.Name != nil {
			if _, err := t.store.SetName(ctx, ledger, ch.Handle, *ch.Name); err != nil {
				return ToolResult{}, fmt.Errorf("task_update: %w", err)
			}
		}
		// Persist the resolution before marking completion so a failed memory
		// write does not silently leave a completed task with no decision.
		if ch.Resolution != nil {
			path := ledger.Scope + ".tasks." + ch.Handle + ".resolution"
			if _, err := t.recall.MemoryPutOpts(ctx, path, *ch.Resolution, nil, nil, recall.PutOpts{}); err != nil {
				return ToolResult{}, fmt.Errorf("task_update: resolution: %w", err)
			}
		}
		if ch.Status != nil {
			changes = append(changes, tasks.Change{Handle: ch.Handle, Status: *ch.Status})
		}
	}
	if len(changes) > 0 {
		if _, err := t.store.Update(ctx, ledger, changes); err != nil {
			return ToolResult{}, fmt.Errorf("task_update: %w", err)
		}
	}
	all, err := t.store.List(ctx, tasks.ListFilter{Ledger: &ledger, IncludeDropped: false})
	if err != nil {
		return ToolResult{}, fmt.Errorf("task_update: list: %w", err)
	}
	return NewTextResult(tasks.Render(all, false)), nil
}

// --- task_drop ---

type TaskDropBlueprint struct{}

func (TaskDropBlueprint) Name() string        { return "task_drop" }
func (TaskDropBlueprint) Description() string { return taskDropDescription }
func (TaskDropBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			taskLedgerProperty,
			{Name: "handle", Type: "string", Description: "Handle of the task to abandon, e.g. \"2\" or \"2.1\""},
			{Name: "reason", Type: "string", Description: "Why this task is being dropped. Required."},
		},
		Required: []string{"handle", "reason"},
	}
}

func (TaskDropBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (TaskDropBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	return &taskDropTool{taskToolBinding: bindTaskTool(opts)}, nil
}

type taskDropTool struct {
	TaskDropBlueprint
	taskToolBinding
}

func (t *taskDropTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var params struct {
		Ledger string `json:"ledger,omitempty"`
		Handle string `json:"handle"`
		Reason string `json:"reason"`
	}
	if err := input.Unmarshal(&params); err != nil {
		return ToolResult{}, fmt.Errorf("task_drop: invalid input: %w", err)
	}
	ledger, err := t.ledger(t.Name(), params.Ledger, false)
	if err != nil {
		return ToolResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	if params.Reason == "" {
		return ToolResult{}, tasks.ErrDropReason
	}
	_, err = t.store.Drop(ctx, ledger, params.Handle, params.Reason)
	if err != nil {
		return ToolResult{}, fmt.Errorf("task_drop: %w", err)
	}
	all, err := t.store.List(ctx, tasks.ListFilter{Ledger: &ledger, IncludeDropped: true})
	if err != nil {
		return ToolResult{}, fmt.Errorf("task_drop: list: %w", err)
	}
	return NewTextResult(tasks.Render(all, true)), nil
}

// --- task_list ---

type TaskListBlueprint struct{}

func (TaskListBlueprint) Name() string        { return "task_list" }
func (TaskListBlueprint) Description() string { return taskListDescription }
func (TaskListBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			taskLedgerProperty,
			{Name: "status", Type: "string", Description: "Filter by status (pending, in_progress, blocked, completed, failed, orphaned)"},
			{Name: "assignee", Type: "string", Description: "Filter by assignee child id"},
			{Name: "metadata", Type: "object", Description: "Filter by metadata key=value pairs"},
			{Name: "include_dropped", Type: "boolean", Description: "Include dropped tasks (hidden by default)"},
		},
	}
}

func (TaskListBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (TaskListBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	return &taskListTool{taskToolBinding: bindTaskTool(opts)}, nil
}

type taskListTool struct {
	TaskListBlueprint
	taskToolBinding
}

func (t *taskListTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var params struct {
		Ledger         string            `json:"ledger,omitempty"`
		Status         string            `json:"status,omitempty"`
		Assignee       string            `json:"assignee,omitempty"`
		Metadata       map[string]string `json:"metadata,omitempty"`
		IncludeDropped bool              `json:"include_dropped,omitempty"`
	}
	if err := input.Unmarshal(&params); err != nil {
		return ToolResult{}, fmt.Errorf("task_list: invalid input: %w", err)
	}
	ledger, err := t.ledger(t.Name(), params.Ledger, false)
	if err != nil {
		return ToolResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	all, err := t.store.List(ctx, tasks.ListFilter{
		Ledger:         &ledger,
		Status:         tasks.Status(params.Status),
		Assignee:       params.Assignee,
		Metadata:       params.Metadata,
		IncludeDropped: params.IncludeDropped,
	})
	if err != nil {
		return ToolResult{}, fmt.Errorf("task_list: %w", err)
	}
	return NewTextResult(tasks.Render(all, params.IncludeDropped)), nil
}

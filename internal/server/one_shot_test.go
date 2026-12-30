// SPDX-License-Identifier: AGPL-3.0-only
package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jolks/mcp-cron/internal/model"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestOneShotRunAtSchema(t *testing.T) {
	for _, tool := range []ToolDefinition{
		{Name: "add_task", Parameters: TaskParams{}},
		{Name: "add_ai_task", Parameters: AITaskParams{}},
		{Name: "add_http_task", Parameters: TaskParams{}},
		{Name: "update_task", Parameters: AITaskParams{}},
	} {
		schema := buildSchema(tool.Parameters)
		properties := schema["properties"].(map[string]interface{})
		runAt, ok := properties["run_at"].(map[string]interface{})
		if !ok || runAt["type"] != "string" || !strings.Contains(runAt["description"].(string), "RFC 3339") {
			t.Errorf("%s run_at schema = %v, want RFC 3339 string", tool.Name, runAt)
		}
		for _, field := range schema["required"].([]string) {
			if field == "run_at" {
				t.Errorf("%s must allow omitting run_at", tool.Name)
			}
		}
	}
}

func TestAddOneShotTaskTypes(t *testing.T) {
	srv := createAITestServer(t)
	const runAt = "2030-01-02T03:04:05.123456789+02:00"
	want := time.Date(2030, 1, 2, 1, 4, 5, 123456789, time.UTC)
	for _, test := range []struct {
		name string
		add  func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error)
		args map[string]any
	}{
		{"shell", srv.handleAddTask, map[string]any{"command": "echo shell", "enabled": true}},
		{"AI", srv.handleAddAITask, map[string]any{"prompt": "summarize this"}},
		{"HTTP", srv.handleAddHTTPTask, map[string]any{"url": "https://example.com/hook", "enabled": false}},
	} {
		t.Run(test.name, func(t *testing.T) {
			test.args["name"] = test.name
			test.args["run_at"] = runAt
			result, err := test.add(t.Context(), makeRequest(t, test.args))
			if err != nil {
				t.Fatal(err)
			}
			var task model.Task
			parseResponse(t, result, &task)
			if task.RunAt == nil || *task.RunAt != want || task.Schedule != "" || !task.Enabled || task.FiredAt != nil || !task.NextRun.IsZero() {
				t.Fatalf("unexpected waiting task: %+v", task)
			}
			test.args["schedule"] = "@daily"
			if _, err := test.add(t.Context(), makeRequest(t, test.args)); err == nil || !strings.Contains(err.Error(), "mutually exclusive") {
				t.Fatalf("schedule conflict error = %v", err)
			}
		})
	}
}

func addShellWithRunAt(t *testing.T, srv *MCPServer, schedule, runAt string) model.Task {
	t.Helper()
	args := map[string]any{"name": "test", "command": "echo early", "enabled": true, "schedule": schedule, "run_at": runAt}
	result, err := srv.handleAddTask(t.Context(), makeRequest(t, args))
	if err != nil {
		t.Fatal(err)
	}
	var task model.Task
	parseResponse(t, result, &task)
	return task
}

func TestOneShotTimestampValidation(t *testing.T) {
	srv := createAITestServer(t)
	for _, value := range []string{"tomorrow", "10m"} {
		args := map[string]any{"name": "bad", "command": "echo bad", "run_at": value}
		if _, err := srv.handleAddTask(t.Context(), makeRequest(t, args)); err == nil || !strings.HasPrefix(err.Error(), "invalid input:") {
			t.Errorf("run_at %q: expected invalid input, got %v", value, err)
		}
	}
	task := addShellWithRunAt(t, srv, "@daily", "")
	if task.RunAt != nil || task.Schedule != "@daily" || task.NextRun.IsZero() {
		t.Fatalf("empty run_at changed recurring task: %+v", task)
	}
}

func TestOneShotPastRunsRegardlessOfEnabled(t *testing.T) {
	srv := createIntegrationTestServer(t, integrationOpts{withStore: true, pollInterval: 20 * time.Millisecond})
	for _, name := range []string{"omitted", "false"} {
		args := map[string]any{"name": name, "command": "echo once", "run_at": "2000-01-02T03:04:05Z"}
		if name == "false" {
			args["enabled"] = false
		}
		result, err := srv.handleAddTask(t.Context(), makeRequest(t, args))
		if err != nil {
			t.Fatal(err)
		}
		var task model.Task
		parseResponse(t, result, &task)
		if !task.Enabled || task.RunAt == nil || !task.NextRun.IsZero() {
			t.Fatalf("unexpected waiting task: %+v", task)
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			if r, found := srv.GetTaskResult(task.ID); found {
				if strings.TrimSpace(r.Output) != "once" {
					t.Fatalf("unexpected result: %+v", r)
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("task with enabled %s did not run", name)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func assertRemoveAndRecreate(t *testing.T, err error) {
	t.Helper()
	if err == nil || !strings.HasPrefix(err.Error(), "invalid input:") || !strings.Contains(err.Error(), "remove the task and create a new one") {
		t.Fatalf("expected invalid input with remove/recreate guidance, got %v", err)
	}
}

func TestUpdateTaskRunAt(t *testing.T) {
	srv := createAITestServer(t)
	for _, schedule := range []string{"", "@daily"} {
		task := mustAddShellTask(t, srv, TaskParams{Name: "ordinary", Command: "echo ordinary", Schedule: schedule})
		_, err := srv.handleUpdateTask(t.Context(), makeRequest(t, map[string]any{"id": task.ID, "run_at": "2030-01-02T03:04:05Z"}))
		assertRemoveAndRecreate(t, err)

		for _, value := range []any{nil, ""} {
			_, err := srv.handleUpdateTask(t.Context(), makeRequest(t, map[string]any{"id": task.ID, "run_at": value}))
			if err != nil {
				t.Errorf("expected run_at %v to count as omitted: %v", value, err)
			}
		}
	}
}

func TestOneShotImmutableBeforeAndAfterRunTask(t *testing.T) {
	srv := createIntegrationTestServer(t, integrationOpts{withStore: true, pollInterval: 20 * time.Millisecond})
	runAt := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	task := addShellWithRunAt(t, srv, "", runAt)
	req := makeRequest(t, TaskIDParams{ID: task.ID})
	checkEdits := func() {
		t.Helper()
		_, err := srv.handleUpdateTask(t.Context(), makeRequest(t, map[string]any{"id": task.ID, "name": "changed"}))
		assertRemoveAndRecreate(t, err)
		if got := mustGetTask(t, srv, task.ID); got.Name != task.Name {
			t.Fatalf("rejected edit changed name to %q", got.Name)
		}
		_, err = srv.handleEnableTask(t.Context(), req)
		assertRemoveAndRecreate(t, err)
		_, err = srv.handleDisableTask(t.Context(), req)
		assertRemoveAndRecreate(t, err)
	}
	checkEdits()
	mustRunTask(t, srv, task.ID)
	checkEdits()
	_, err := srv.handleRunTask(t.Context(), req)
	assertRemoveAndRecreate(t, err)

	got := mustGetTask(t, srv, task.ID)
	if got.Name != task.Name || got.Enabled || got.FiredAt == nil || !got.FiredAt.Before(*task.RunAt) || got.RunAt == nil || !got.RunAt.Equal(*task.RunAt) {
		t.Fatalf("unexpected fired task: %+v", got)
	}
	result, err := srv.handleListTasks(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var tasks []model.Task
	parseResponse(t, result, &tasks)
	if len(tasks) != 1 || tasks[0].FiredAt == nil || !tasks[0].NextRun.IsZero() {
		t.Fatalf("unexpected list_tasks response: %v", tasks)
	}
}

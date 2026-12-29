// SPDX-License-Identifier: AGPL-3.0-only
package server

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	"github.com/jolks/mcp-cron/internal/model"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// ToolDefinition represents a tool that can be registered with the MCP server
type ToolDefinition struct {
	// Name is the name of the tool
	Name string

	// Description is a brief description of what the tool does
	Description string

	// Handler is the function that will be called when the tool is invoked
	Handler func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error)

	// Parameters is the parameter schema for the tool (can be a struct)
	Parameters interface{}
}

// registerToolsDeclarative sets up all the MCP tools using a more declarative approach
func (s *MCPServer) registerToolsDeclarative() {
	const scheduling = " Provide 'schedule' for recurring execution, 'run_at' for a one-shot at an RFC 3339 timestamp, or neither for on-demand execution. 'schedule' and 'run_at' are mutually exclusive. One-shots ignore 'enabled' and cannot be edited after creation."
	tools := []ToolDefinition{
		{
			Name:        "list_tasks",
			Description: "Lists recurring, one-shot and on-demand tasks",
			Handler:     s.handleListTasks,
			Parameters:  struct{}{},
		},
		{
			Name:        "get_task",
			Description: "Gets a specific task by ID",
			Handler:     s.handleGetTask,
			Parameters:  TaskIDParams{},
		},
		{
			Name:        "add_task",
			Description: "Adds a new shell command task. Requires 'name' and 'command'." + scheduling,
			Handler:     s.handleAddTask,
			Parameters:  TaskParams{},
		},
		{
			Name:        "add_ai_task",
			Description: "Adds a new AI (LLM) task. Requires 'name' and 'prompt'." + scheduling,
			Handler:     s.handleAddAITask,
			Parameters:  AITaskParams{},
		},
		{
			Name:        "add_http_task",
			Description: "Adds a new HTTP (webhook) task. Requires 'name' and 'url'. 'method' defaults to POST. 'headers' is a JSON object of string→string. 'body' is the request body. The result captures HTTP status (as exit_code), response body preview (as output), and round-trip latency (as duration)." + scheduling,
			Handler:     s.handleAddHTTPTask,
			Parameters:  TaskParams{},
		},
		{
			Name:        "update_task",
			Description: "Updates only the supplied fields of a recurring or on-demand task by 'id'. To change a one-shot, remove it and create a new task.",
			Handler:     s.handleUpdateTask,
			Parameters:  AITaskParams{},
		},
		{
			Name:        "remove_task",
			Description: "Permanently removes a task by ID, cancelling a waiting one-shot",
			Handler:     s.handleRemoveTask,
			Parameters:  TaskIDParams{},
		},
		{
			Name:        "run_task",
			Description: "Executes a task by ID, waits for completion, and returns the result. Running a waiting one-shot early uses its only execution.",
			Handler:     s.handleRunTask,
			Parameters:  TaskIDParams{},
		},
		{
			Name:        "enable_task",
			Description: "Enables a recurring or on-demand task",
			Handler:     s.handleEnableTask,
			Parameters:  TaskIDParams{},
		},
		{
			Name:        "disable_task",
			Description: "Disables a recurring or on-demand task",
			Handler:     s.handleDisableTask,
			Parameters:  TaskIDParams{},
		},
		{
			Name:        "get_task_result",
			Description: "Gets execution results for a task. Returns the latest result by default, or recent history when limit > 1.",
			Handler:     s.handleGetTaskResult,
			Parameters:  TaskResultParams{},
		},
	}

	// Build query_task_result description with dynamic schema
	queryDesc := fmt.Sprintf("Run a read-only SQL query against the database. Only SELECT statements are allowed. Results are capped at %d rows. The output column can be large — use SUBSTR(output,1,500) or LIMIT to manage response size.", model.MaxQueryRows)
	if s.resultStore != nil {
		if schema, err := s.resultStore.GetSchema(); err == nil && schema != "" {
			queryDesc += " " + schema
		}
	}

	tools = append(tools, ToolDefinition{
		Name:        "query_task_result",
		Description: queryDesc,
		Handler:     s.handleQueryTaskResult,
		Parameters:  QueryTaskResultParams{},
	})

	// Register all the tools
	for _, tool := range tools {
		registerToolWithError(s.server, tool)
	}
}

// registerToolWithError registers a tool with the MCP server
func registerToolWithError(srv *mcp.Server, def ToolDefinition) {
	tool := &mcp.Tool{
		Name:        def.Name,
		Description: def.Description,
		InputSchema: def.inputSchema(),
	}
	srv.AddTool(tool, def.Handler)
}

func (def ToolDefinition) inputSchema() map[string]interface{} {
	schema := buildSchema(def.Parameters)
	if def.Name == "update_task" {
		delete(schema["properties"].(map[string]interface{}), "run_at")
		schema["required"] = []string{"id"}
	}
	return schema
}

// buildSchema converts a Go struct with json and description tags into a JSON Schema object
func buildSchema(params interface{}) map[string]interface{} {
	t := reflect.TypeOf(params)
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}

	properties := map[string]interface{}{}
	var required []string

	collectFields(t, properties, &required)

	schema := map[string]interface{}{
		"type":       "object",
		"properties": properties,
	}
	if len(required) > 0 {
		schema["required"] = required
	}
	return schema
}

// collectFields extracts JSON schema properties from struct fields,
// recursing into embedded (anonymous) structs.
func collectFields(t reflect.Type, properties map[string]interface{}, required *[]string) {
	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)

		// Recurse into embedded structs
		if field.Anonymous && field.Type.Kind() == reflect.Struct {
			collectFields(field.Type, properties, required)
			continue
		}

		jsonTag := field.Tag.Get("json")
		if jsonTag == "" || jsonTag == "-" {
			continue
		}

		// Parse json tag to get field name and options
		parts := strings.Split(jsonTag, ",")
		fieldName := parts[0]
		omitempty := false
		for _, p := range parts[1:] {
			if p == "omitempty" {
				omitempty = true
			}
		}

		prop := map[string]interface{}{
			"type": goTypeToJSONType(field.Type),
		}

		if desc := field.Tag.Get("description"); desc != "" {
			prop["description"] = desc
		}

		properties[fieldName] = prop

		if !omitempty {
			*required = append(*required, fieldName)
		}
	}
}

// goTypeToJSONType maps Go types to JSON Schema types
func goTypeToJSONType(t reflect.Type) string {
	if t.Kind() == reflect.Ptr {
		return goTypeToJSONType(t.Elem())
	}

	switch t.Kind() {
	case reflect.String:
		return "string"
	case reflect.Bool:
		return "boolean"
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return "integer"
	case reflect.Float32, reflect.Float64:
		return "number"
	case reflect.Map:
		return "object"
	case reflect.Slice, reflect.Array:
		return "array"
	default:
		return "string"
	}
}

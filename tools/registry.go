package tools

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
)

// Tool represents a callable tool in the Jasper MCP Server pattern.
// Each tool has a name, description, and an Execute function that processes
// typed input and returns typed output.
type Tool struct {
	Name        string
	Description string
	Execute     func(ctx context.Context, input map[string]string) (map[string]string, error)
}

// Registry holds all registered MCP tools and provides a unified calling interface.
type Registry struct {
	mu    sync.RWMutex
	tools map[string]*Tool
}

// NewRegistry creates a new empty tool registry.
func NewRegistry() *Registry {
	return &Registry{
		tools: make(map[string]*Tool),
	}
}

// Register adds a tool to the registry. Panics if a tool with the same name already exists.
func (r *Registry) Register(tool *Tool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.tools[tool.Name]; exists {
		panic(fmt.Sprintf("tool already registered: %s", tool.Name))
	}

	r.tools[tool.Name] = tool
	slog.Info("tool registered",
		"tool", tool.Name,
		"description", tool.Description,
	)
}

// Call invokes a registered tool by name with the given input.
// Returns an error if the tool is not found or if execution fails.
func (r *Registry) Call(ctx context.Context, name string, input map[string]string) (map[string]string, error) {
	r.mu.RLock()
	tool, exists := r.tools[name]
	r.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("tool not found: %s", name)
	}

	slog.Debug("calling tool",
		"tool", name,
		"input_keys", mapKeys(input),
	)

	output, err := tool.Execute(ctx, input)
	if err != nil {
		slog.Error("tool execution failed",
			"tool", name,
			"error", err,
		)
		return nil, fmt.Errorf("tool %s failed: %w", name, err)
	}

	slog.Debug("tool completed",
		"tool", name,
		"output_keys", mapKeys(output),
	)

	return output, nil
}

// List returns the names and descriptions of all registered tools.
func (r *Registry) List() []map[string]string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	result := make([]map[string]string, 0, len(r.tools))
	for _, t := range r.tools {
		result = append(result, map[string]string{
			"name":        t.Name,
			"description": t.Description,
		})
	}
	return result
}

func mapKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

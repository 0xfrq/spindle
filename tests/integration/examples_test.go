package integration

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/spindle-workflow/spindle/internal/execution"
	"github.com/spindle-workflow/spindle/tests/testutil"
)

// TestExamplesValidateAndRun registers every shipped example definition and
// executes the ones that need no domain input end to end through real workers.
func TestExamplesValidateAndRun(t *testing.T) {
	env := testutil.NewEnv(t, nil)
	startStack(t, env, 1, 4)
	orgID := env.CreateOrg(t, "Examples", 50)
	ctx := context.Background()

	examples := []string{"hello-world.yaml", "order-processing.yaml", "parallel-processing.yaml", "failure-recovery.yaml"}
	ids := map[string]uuid.UUID{}
	for _, name := range examples {
		raw, err := os.ReadFile(filepath.Join("..", "..", "examples", name))
		if err != nil {
			t.Fatalf("read example %s: %v", name, err)
		}
		wf, ver, err := env.Workflows.CreateWorkflow(ctx, orgID, uuid.Nil, raw)
		if err != nil {
			t.Fatalf("example %s failed validation: %v", name, err)
		}
		if ver.Version != 1 {
			t.Errorf("example %s version = %d, want 1", name, ver.Version)
		}
		ids[name] = wf.ID
	}

	runs := []struct {
		name  string
		input string
	}{
		{"hello-world.yaml", `{"name":"Spindle"}`},
		{"parallel-processing.yaml", `{"batch":"e2e"}`},
		{"failure-recovery.yaml", `{"fail_times":2,"target":"ops"}`},
	}
	for _, rc := range runs {
		rd, err := env.Engine.CreateRun(ctx, execution.CreateRunParams{
			OrganizationID: orgID, WorkflowID: ids[rc.name], Input: json.RawMessage(rc.input),
		})
		if err != nil {
			t.Fatalf("%s CreateRun: %v", rc.name, err)
		}
		final := waitRunStatus(t, env, orgID, rd.Run.ID, 30*time.Second, func(d *execution.RunDetail) bool {
			return execution.IsTerminalRun(d.Run.Status)
		})
		if final.Run.Status != execution.RunCompleted {
			t.Fatalf("%s run status = %s, want COMPLETED; error=%s tasks=%s", rc.name, final.Run.Status, string(final.Run.Error), taskStatusSummary(final))
		}
		switch rc.name {
		case "failure-recovery.yaml":
			td := taskByKey(t, final, "flaky")
			if td.AttemptCount != 3 || len(td.Attempts) != 3 {
				t.Errorf("failure-recovery flaky task attempts = %d, want 3", td.AttemptCount)
			}
			notify := taskByKey(t, final, "notify")
			var out map[string]any
			if err := json.Unmarshal(notify.Output, &out); err != nil {
				t.Fatalf("decode side-effect output: %v", err)
			}
			if out["effect_id"] == "" || out["idempotency_key"] != rd.Run.ID.String()+"/notify" {
				t.Errorf("unexpected idempotent side-effect output: %v", out)
			}
		case "hello-world.yaml":
			var out map[string]json.RawMessage
			if err := json.Unmarshal(final.Run.Output, &out); err != nil {
				t.Fatalf("decode hello-world output: %v", err)
			}
			var echo map[string]any
			_ = json.Unmarshal(out["echo"], &echo)
			if _, ok := echo["greeting"]; !ok {
				t.Errorf("hello-world echo output missing greeting: %s", string(final.Run.Output))
			}
		}
	}
}

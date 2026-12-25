package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"
)

// ---------- shared API view structs ----------

type runSummaryView struct {
	ID              string          `json:"id"`
	WorkflowID      string          `json:"workflow_id"`
	WorkflowName    string          `json:"workflow_name"`
	WorkflowVersion int             `json:"workflow_version"`
	Status          string          `json:"status"`
	Input           json.RawMessage `json:"input"`
	Output          json.RawMessage `json:"output"`
	Error           json.RawMessage `json:"error"`
	CancelReason    *string         `json:"cancel_reason"`
	CreatedAt       time.Time       `json:"created_at"`
	StartedAt       *time.Time      `json:"started_at"`
	CompletedAt     *time.Time      `json:"completed_at"`
}

type taskView struct {
	ID           string          `json:"id"`
	TaskKey      string          `json:"task_key"`
	TaskType     string          `json:"task_type"`
	Status       string          `json:"status"`
	DependsOn    []string        `json:"depends_on"`
	AttemptCount int             `json:"attempt_count"`
	MaxAttempts  int             `json:"max_attempts"`
	Output       json.RawMessage `json:"output"`
	Error        json.RawMessage `json:"error"`
	Attempts     []struct {
		AttemptNumber int             `json:"attempt_number"`
		Status        string          `json:"status"`
		WorkerID      *string         `json:"worker_id"`
		Error         json.RawMessage `json:"error"`
	} `json:"attempts"`
}

type runDetailView struct {
	Run     runSummaryView `json:"run"`
	Summary struct {
		TotalTasks     int `json:"total_tasks"`
		CompletedTasks int `json:"completed_tasks"`
		FailedTasks    int `json:"failed_tasks"`
		ActiveTasks    int `json:"active_tasks"`
		BlockedTasks   int `json:"blocked_tasks"`
	} `json:"summary"`
	Tasks []taskView `json:"tasks"`
}

func fmtTime(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.Local().Format("2006-01-02 15:04:05")
}

func fmtTimePtr(t *time.Time) string {
	if t == nil {
		return "-"
	}
	return fmtTime(*t)
}

func shortID(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

func runExitCode(status string) int {
	switch status {
	case "FAILED":
		return exitRunFailed
	case "CANCELLED":
		return exitRunCancelled
	case "TIMED_OUT":
		return exitRunTimedOut
	default:
		return exitOK
	}
}

func terminalRunStatus(status string) bool {
	switch status {
	case "COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT":
		return true
	}
	return false
}

func newTabWriter(w io.Writer) *tabwriter.Writer {
	return tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
}

func readFileOrStdin(path string, in io.Reader) ([]byte, error) {
	if path == "-" {
		return io.ReadAll(in)
	}
	return os.ReadFile(path)
}

// resolveWorkflowID accepts a workflow UUID or name and returns the workflow
// summary raw JSON and its id.
func resolveWorkflow(app *appContext, arg string) (id string, raw json.RawMessage, err error) {
	c := app.client()
	if u, perr := uuid.Parse(arg); perr == nil {
		body, _, err := c.call("GET", "/api/v1/workflows/"+u.String(), nil, nil)
		if err == nil {
			var wf struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal(body, &wf)
			return wf.ID, json.RawMessage(body), nil
		}
	}
	body, _, err := c.call("GET", "/api/v1/workflows?limit=100", nil, nil)
	if err != nil {
		return "", nil, err
	}
	var list struct {
		Items []struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"items"`
	}
	if err := json.Unmarshal(body, &list); err != nil {
		return "", nil, err
	}
	for _, it := range list.Items {
		if it.Name == arg {
			wfBody, _, werr := c.call("GET", "/api/v1/workflows/"+it.ID, nil, nil)
			if werr != nil {
				return "", nil, werr
			}
			return it.ID, json.RawMessage(wfBody), nil
		}
	}
	return "", nil, fmt.Errorf("workflow %q not found (use 'spindle workflows list' to see available workflows)", arg)
}

// ---------- workflows ----------

func newWorkflowsCmd(app *appContext) *cobra.Command {
	cmd := &cobra.Command{Use: "workflows", Aliases: []string{"workflow", "wf"}, Short: "Manage workflow definitions"}

	var limit int
	list := &cobra.Command{
		Use:   "list",
		Short: "List workflows in the current organization",
		RunE: func(cmd *cobra.Command, args []string) error {
			body, _, err := app.client().call("GET", fmt.Sprintf("/api/v1/workflows?limit=%d", limit), nil, nil)
			if err != nil {
				return err
			}
			if app.opts.jsonOut {
				return printJSON(cmd.OutOrStdout(), body)
			}
			var resp struct {
				Items []struct {
					ID            string    `json:"id"`
					Name          string    `json:"name"`
					LatestVersion int       `json:"latest_version"`
					VersionCount  int       `json:"version_count"`
					TotalRuns     int64     `json:"total_runs"`
					CompletedRuns int64     `json:"completed_runs"`
					FailedRuns    int64     `json:"failed_runs"`
					UpdatedAt     time.Time `json:"updated_at"`
				} `json:"items"`
				NextCursor string `json:"next_cursor"`
			}
			if err := json.Unmarshal(body, &resp); err != nil {
				return err
			}
			if len(resp.Items) == 0 {
				fmt.Fprintln(cmd.OutOrStdout(), "No workflows registered yet. Register one with: spindle workflows register <file.yaml>")
				return nil
			}
			tw := newTabWriter(cmd.OutOrStdout())
			fmt.Fprintln(tw, "ID\tNAME\tLATEST\tVERSIONS\tRUNS\tCOMPLETED\tFAILED\tUPDATED")
			for _, it := range resp.Items {
				fmt.Fprintf(tw, "%s\t%s\tv%d\t%d\t%d\t%d\t%d\t%s\n", it.ID, it.Name, it.LatestVersion, it.VersionCount, it.TotalRuns, it.CompletedRuns, it.FailedRuns, fmtTime(it.UpdatedAt))
			}
			return tw.Flush()
		},
	}
	list.Flags().IntVar(&limit, "limit", 50, "Maximum number of workflows to return")

	register := &cobra.Command{
		Use:   "register <file.yaml|->",
		Short: "Register a new workflow from a YAML or JSON definition",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			raw, err := readFileOrStdin(args[0], cmd.InOrStdin())
			if err != nil {
				return err
			}
			body, _, err := app.client().callRaw("POST", "/api/v1/workflows", "application/yaml", raw, nil)
			if err != nil {
				return err
			}
			if app.opts.jsonOut {
				return printJSON(cmd.OutOrStdout(), body)
			}
			var resp struct {
				Workflow struct {
					ID   string `json:"id"`
					Name string `json:"name"`
				} `json:"workflow"`
				Version struct {
					Version  int    `json:"version"`
					Checksum string `json:"checksum"`
				} `json:"version"`
			}
			if err := json.Unmarshal(body, &resp); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Registered workflow %s (%s) version %d\nChecksum: %s\n", resp.Workflow.Name, resp.Workflow.ID, resp.Version.Version, resp.Version.Checksum)
			return nil
		},
	}

	var version string
	describe := &cobra.Command{
		Use:   "describe <name|id>",
		Short: "Show a workflow definition and its latest version",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, wfRaw, err := resolveWorkflow(app, args[0])
			if err != nil {
				return err
			}
			ver := version
			if ver == "" {
				ver = "latest"
			}
			verBody, _, err := app.client().call("GET", "/api/v1/workflows/"+id+"/versions/"+ver, nil, nil)
			if err != nil {
				return err
			}
			if app.opts.jsonOut {
				fmt.Fprintf(cmd.OutOrStdout(), "{\"workflow\": %s, \"version\": %s}\n", strings.TrimSpace(string(wfRaw)), strings.TrimSpace(string(verBody)))
				return nil
			}
			var wf struct {
				ID            string `json:"id"`
				Name          string `json:"name"`
				Description   string `json:"description"`
				LatestVersion int    `json:"latest_version"`
				VersionCount  int    `json:"version_count"`
				TotalRuns     int64  `json:"total_runs"`
			}
			_ = json.Unmarshal(wfRaw, &wf)
			var v struct {
				Version    int    `json:"version"`
				Checksum   string `json:"checksum"`
				Definition struct {
					Description string `json:"description"`
					Timeout     string `json:"timeout"`
					Parameters  []struct {
						Name     string `json:"name"`
						Type     string `json:"type"`
						Required bool   `json:"required"`
					} `json:"parameters"`
					Tasks map[string]struct {
						Type      string   `json:"type"`
						DependsOn []string `json:"depends_on"`
						Timeout   string   `json:"timeout"`
						Retry     struct {
							MaxAttempts int `json:"max_attempts"`
						} `json:"retry"`
						Queue string `json:"queue"`
					} `json:"tasks"`
				} `json:"definition"`
			}
			if err := json.Unmarshal(verBody, &v); err != nil {
				return err
			}
			w := cmd.OutOrStdout()
			fmt.Fprintf(w, "Workflow: %s\nID: %s\nLatest version: %d (%d versions, %d runs)\n", wf.Name, wf.ID, wf.LatestVersion, wf.VersionCount, wf.TotalRuns)
			if v.Definition.Description != "" {
				fmt.Fprintf(w, "Description: %s\n", v.Definition.Description)
			}
			fmt.Fprintf(w, "\nVersion: %d\nChecksum: %s\nTimeout: %s\n", v.Version, v.Checksum, v.Definition.Timeout)
			if len(v.Definition.Parameters) > 0 {
				fmt.Fprintln(w, "\nParameters:")
				for _, p := range v.Definition.Parameters {
					req := ""
					if p.Required {
						req = " (required)"
					}
					fmt.Fprintf(w, "  - %s: %s%s\n", p.Name, p.Type, req)
				}
			}
			fmt.Fprintln(w, "\nTasks:")
			tw := newTabWriter(w)
			fmt.Fprintln(tw, "  KEY\tTYPE\tDEPENDS ON\tTIMEOUT\tATTEMPTS\tQUEUE")
			// Deterministic order: task keys sorted.
			keys := make([]string, 0, len(v.Definition.Tasks))
			for k := range v.Definition.Tasks {
				keys = append(keys, k)
			}
			sortStrings(keys)
			for _, k := range keys {
				t := v.Definition.Tasks[k]
				deps := "-"
				if len(t.DependsOn) > 0 {
					deps = strings.Join(t.DependsOn, ",")
				}
				fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\t%d\t%s\n", k, t.Type, deps, t.Timeout, t.Retry.MaxAttempts, t.Queue)
			}
			return tw.Flush()
		},
	}
	describe.Flags().StringVar(&version, "version", "", "Version number to inspect (default latest)")

	versions := &cobra.Command{
		Use:   "versions <name|id>",
		Short: "List versions of a workflow",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, _, err := resolveWorkflow(app, args[0])
			if err != nil {
				return err
			}
			body, _, err := app.client().call("GET", "/api/v1/workflows/"+id+"/versions", nil, nil)
			if err != nil {
				return err
			}
			if app.opts.jsonOut {
				return printJSON(cmd.OutOrStdout(), body)
			}
			var resp struct {
				Items []struct {
					Version   int       `json:"version"`
					Checksum  string    `json:"checksum"`
					CreatedAt time.Time `json:"created_at"`
				} `json:"items"`
			}
			if err := json.Unmarshal(body, &resp); err != nil {
				return err
			}
			tw := newTabWriter(cmd.OutOrStdout())
			fmt.Fprintln(tw, "VERSION\tCHECKSUM\tCREATED")
			for _, it := range resp.Items {
				fmt.Fprintf(tw, "v%d\t%s\t%s\n", it.Version, it.Checksum, fmtTime(it.CreatedAt))
			}
			return tw.Flush()
		},
	}

	cmd.AddCommand(list, register, describe, versions)
	return cmd
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// ---------- run & runs ----------

func newRunCmd(app *appContext) *cobra.Command {
	var input, inputFile, versionStr, key string
	var version int
	var watch bool
	cmd := &cobra.Command{
		Use:   "run <workflow>",
		Short: "Start a workflow run",
		Example: `  spindle run order-processing --input '{"order_id":"ord-1","amount":42.5,"email":"a@b.c"}'
  spindle run order-processing --input-file input.json --watch`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, _, err := resolveWorkflow(app, args[0])
			if err != nil {
				return err
			}
			rawInput := json.RawMessage(`{}`)
			switch {
			case input != "" && inputFile != "":
				return fmt.Errorf("use either --input or --input-file, not both")
			case input != "":
				rawInput = json.RawMessage(input)
			case inputFile != "":
				data, rerr := readFileOrStdin(inputFile, cmd.InOrStdin())
				if rerr != nil {
					return rerr
				}
				rawInput = json.RawMessage(data)
			}
			if !json.Valid(rawInput) {
				return fmt.Errorf("input is not valid JSON")
			}
			if versionStr != "" {
				if _, perr := fmt.Sscanf(versionStr, "%d", &version); perr != nil {
					return fmt.Errorf("--version must be an integer")
				}
			}
			payload := map[string]any{"workflow_id": id, "input": rawInput}
			if version > 0 {
				payload["version"] = version
			}
			headers := map[string]string{}
			if key != "" {
				headers["Idempotency-Key"] = key
			}
			body, _, err := app.client().call("POST", "/api/v1/runs", payload, headers)
			if err != nil {
				return err
			}
			var rd runDetailView
			if err := json.Unmarshal(body, &rd); err != nil {
				return err
			}
			if !watch {
				if app.opts.jsonOut {
					return printJSON(cmd.OutOrStdout(), body)
				}
				fmt.Fprintf(cmd.OutOrStdout(), "Started run %s (%s v%d) status=%s\nInspect it with: spindle runs inspect %s\n", rd.Run.ID, rd.Run.WorkflowName, rd.Run.WorkflowVersion, rd.Run.Status, rd.Run.ID)
				return nil
			}
			if !app.opts.jsonOut {
				fmt.Fprintf(cmd.OutOrStdout(), "Started run %s (%s v%d)\n", rd.Run.ID, rd.Run.WorkflowName, rd.Run.WorkflowVersion)
			}
			return watchRun(app, cmd, rd.Run.ID)
		},
	}
	cmd.Flags().StringVar(&input, "input", "", "Run input as a JSON string (default {})")
	cmd.Flags().StringVar(&inputFile, "input-file", "", "Read run input JSON from a file ('-' for stdin)")
	cmd.Flags().StringVar(&versionStr, "version", "", "Workflow version to run (default latest)")
	cmd.Flags().StringVar(&key, "idempotency-key", "", "Idempotency-Key header for safe retries")
	cmd.Flags().BoolVar(&watch, "watch", false, "Wait for the run to finish and print progress")
	return cmd
}

// watchRun polls the run until it reaches a terminal state, printing task and
// run status transitions, then returns an exitError carrying the run's exit
// code (0 completed, 3 failed, 4 cancelled, 5 timed out).
func watchRun(app *appContext, cmd *cobra.Command, runID string) error {
	out := cmd.OutOrStdout()
	c := app.client()
	lastRun := ""
	lastTasks := map[string]string{}
	var finalBody []byte
	var finalStatus string
	deadline := time.Now().Add(24 * time.Hour)
	for {
		body, _, err := c.call("GET", "/api/v1/runs/"+runID, nil, nil)
		if err != nil {
			return err
		}
		var rd runDetailView
		if err := json.Unmarshal(body, &rd); err != nil {
			return err
		}
		if !app.opts.jsonOut {
			if rd.Run.Status != lastRun {
				fmt.Fprintf(out, "[%s] run %s: %s\n", time.Now().Format("15:04:05"), shortID(rd.Run.ID), rd.Run.Status)
				lastRun = rd.Run.Status
			}
			for _, t := range rd.Tasks {
				if lastTasks[t.TaskKey] != t.Status {
					fmt.Fprintf(out, "[%s]   task %s: %s (attempts %d/%d)\n", time.Now().Format("15:04:05"), t.TaskKey, t.Status, t.AttemptCount, t.MaxAttempts)
					lastTasks[t.TaskKey] = t.Status
				}
			}
		} else {
			lastTasks = nil
		}
		if terminalRunStatus(rd.Run.Status) {
			finalBody = body
			finalStatus = rd.Run.Status
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for run %s", runID)
		}
		time.Sleep(250 * time.Millisecond)
	}
	if app.opts.jsonOut {
		_ = printJSON(out, finalBody)
	} else {
		var rd runDetailView
		_ = json.Unmarshal(finalBody, &rd)
		fmt.Fprintf(out, "\nRun finished: %s (%d/%d tasks completed", rd.Run.Status, rd.Summary.CompletedTasks, rd.Summary.TotalTasks)
		if rd.Run.CancelReason != nil {
			fmt.Fprintf(out, ", cancel reason: %s", *rd.Run.CancelReason)
		}
		fmt.Fprintln(out, ")")
		if len(rd.Run.Error) > 0 && string(rd.Run.Error) != "null" {
			fmt.Fprint(out, "Error: ")
			_ = printJSON(out, rd.Run.Error)
		}
		if len(rd.Run.Output) > 0 && string(rd.Run.Output) != "null" {
			fmt.Fprintln(out, "Output:")
			_ = printJSON(out, rd.Run.Output)
		}
	}
	if code := runExitCode(finalStatus); code != exitOK {
		return &exitError{code: code}
	}
	return nil
}

func newRunsCmd(app *appContext) *cobra.Command {
	cmd := &cobra.Command{Use: "runs", Aliases: []string{"run-list"}, Short: "Inspect and control workflow runs"}

	var workflowFilter, statusFilter, cursor string
	var limit int
	list := &cobra.Command{
		Use:   "list",
		Short: "List workflow runs (newest first)",
		RunE: func(cmd *cobra.Command, args []string) error {
			params := []string{fmt.Sprintf("limit=%d", limit)}
			if workflowFilter != "" {
				id := workflowFilter
				if u, err := uuid.Parse(workflowFilter); err != nil {
					// Allow a workflow name for convenience.
					resolved, _, rerr := resolveWorkflow(app, workflowFilter)
					if rerr != nil {
						return rerr
					}
					id = resolved
				} else {
					id = u.String()
				}
				params = append(params, "workflow_id="+id)
			}
			if statusFilter != "" {
				params = append(params, "status="+strings.ToUpper(statusFilter))
			}
			if cursor != "" {
				params = append(params, "cursor="+cursor)
			}
			body, _, err := app.client().call("GET", "/api/v1/runs?"+strings.Join(params, "&"), nil, nil)
			if err != nil {
				return err
			}
			if app.opts.jsonOut {
				return printJSON(cmd.OutOrStdout(), body)
			}
			var resp struct {
				Items      []runSummaryView `json:"items"`
				NextCursor string           `json:"next_cursor"`
			}
			if err := json.Unmarshal(body, &resp); err != nil {
				return err
			}
			if len(resp.Items) == 0 {
				fmt.Fprintln(cmd.OutOrStdout(), "No runs found.")
				return nil
			}
			tw := newTabWriter(cmd.OutOrStdout())
			fmt.Fprintln(tw, "ID\tWORKFLOW\tSTATUS\tCREATED\tSTARTED\tCOMPLETED")
			for _, r := range resp.Items {
				fmt.Fprintf(tw, "%s\t%s v%d\t%s\t%s\t%s\t%s\n", r.ID, r.WorkflowName, r.WorkflowVersion, r.Status, fmtTime(r.CreatedAt), fmtTimePtr(r.StartedAt), fmtTimePtr(r.CompletedAt))
			}
			if err := tw.Flush(); err != nil {
				return err
			}
			if resp.NextCursor != "" {
				fmt.Fprintf(cmd.OutOrStdout(), "\nNext page: spindle runs list --cursor %s\n", resp.NextCursor)
			}
			return nil
		},
	}
	list.Flags().StringVar(&workflowFilter, "workflow", "", "Filter by workflow name or ID")
	list.Flags().StringVar(&statusFilter, "status", "", "Filter by run status (PENDING, RUNNING, COMPLETED, FAILED, CANCELLING, CANCELLED, TIMED_OUT)")
	list.Flags().IntVar(&limit, "limit", 20, "Maximum runs to return (1-100)")
	list.Flags().StringVar(&cursor, "cursor", "", "Pagination cursor from a previous list call")

	inspect := &cobra.Command{
		Use:   "inspect <run-id>",
		Short: "Show a run with its tasks and attempts",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			body, _, err := app.client().call("GET", "/api/v1/runs/"+args[0], nil, nil)
			if err != nil {
				return err
			}
			if app.opts.jsonOut {
				return printJSON(cmd.OutOrStdout(), body)
			}
			var rd runDetailView
			if err := json.Unmarshal(body, &rd); err != nil {
				return err
			}
			w := cmd.OutOrStdout()
			fmt.Fprintf(w, "Run: %s\nWorkflow: %s (v%d, %s)\nStatus: %s\nCreated: %s\nStarted: %s\nCompleted: %s\n",
				rd.Run.ID, rd.Run.WorkflowName, rd.Run.WorkflowVersion, rd.Run.WorkflowID, rd.Run.Status, fmtTime(rd.Run.CreatedAt), fmtTimePtr(rd.Run.StartedAt), fmtTimePtr(rd.Run.CompletedAt))
			if rd.Run.CancelReason != nil {
				fmt.Fprintf(w, "Cancel reason: %s\n", *rd.Run.CancelReason)
			}
			fmt.Fprintf(w, "Tasks: %d/%d completed, %d failed, %d active, %d blocked\n", rd.Summary.CompletedTasks, rd.Summary.TotalTasks, rd.Summary.FailedTasks, rd.Summary.ActiveTasks, rd.Summary.BlockedTasks)
			fmt.Fprintln(w, "\nTasks:")
			tw := newTabWriter(w)
			fmt.Fprintln(tw, "  KEY\tTYPE\tSTATUS\tATTEMPTS\tDEPENDS ON")
			for _, t := range rd.Tasks {
				deps := "-"
				if len(t.DependsOn) > 0 {
					deps = strings.Join(t.DependsOn, ",")
				}
				fmt.Fprintf(tw, "  %s\t%s\t%s\t%d/%d\t%s\n", t.TaskKey, t.TaskType, t.Status, t.AttemptCount, t.MaxAttempts, deps)
			}
			_ = tw.Flush()
			for _, t := range rd.Tasks {
				if len(t.Attempts) == 0 {
					continue
				}
				fmt.Fprintf(w, "\nAttempts for %s:\n", t.TaskKey)
				atw := newTabWriter(w)
				fmt.Fprintln(atw, "  #\tSTATUS\tWORKER\tERROR")
				for _, a := range t.Attempts {
					worker := "-"
					if a.WorkerID != nil {
						worker = shortID(*a.WorkerID)
					}
					errText := ""
					if len(a.Error) > 0 && string(a.Error) != "null" {
						var e struct {
							Code    string `json:"code"`
							Message string `json:"message"`
						}
						if json.Unmarshal(a.Error, &e) == nil && e.Code != "" {
							errText = e.Code + ": " + e.Message
						} else {
							errText = string(a.Error)
						}
					}
					fmt.Fprintf(atw, "  %d\t%s\t%s\t%s\n", a.AttemptNumber, a.Status, worker, errText)
				}
				_ = atw.Flush()
			}
			if len(rd.Run.Error) > 0 && string(rd.Run.Error) != "null" {
				fmt.Fprint(w, "\nRun error: ")
				_ = printJSON(w, rd.Run.Error)
			}
			if len(rd.Run.Output) > 0 && string(rd.Run.Output) != "null" {
				fmt.Fprintln(w, "\nRun output:")
				_ = printJSON(w, rd.Run.Output)
			}
			return nil
		},
	}

	logs := &cobra.Command{
		Use:   "logs <run-id>",
		Short: "Show captured task logs for a run",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			body, _, err := app.client().call("GET", "/api/v1/runs/"+args[0]+"/logs", nil, nil)
			if err != nil {
				return err
			}
			if app.opts.jsonOut {
				return printJSON(cmd.OutOrStdout(), body)
			}
			var resp struct {
				Items []struct {
					TaskKey       string `json:"task_key"`
					AttemptNumber int    `json:"attempt_number"`
					Lines         []struct {
						Timestamp time.Time `json:"ts"`
						Level     string    `json:"level"`
						Message   string    `json:"message"`
					} `json:"lines"`
				} `json:"items"`
			}
			if err := json.Unmarshal(body, &resp); err != nil {
				return err
			}
			w := cmd.OutOrStdout()
			if len(resp.Items) == 0 {
				fmt.Fprintln(w, "No logs captured for this run.")
				return nil
			}
			for _, item := range resp.Items {
				fmt.Fprintf(w, "== %s (attempt %d) ==\n", item.TaskKey, item.AttemptNumber)
				for _, l := range item.Lines {
					fmt.Fprintf(w, "%s %-5s %s\n", l.Timestamp.Local().Format("15:04:05.000"), l.Level, l.Message)
				}
			}
			return nil
		},
	}

	events := &cobra.Command{
		Use:   "events <run-id>",
		Short: "Show the durable execution event history of a run",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			body, _, err := app.client().call("GET", "/api/v1/runs/"+args[0]+"/events?limit=500", nil, nil)
			if err != nil {
				return err
			}
			if app.opts.jsonOut {
				return printJSON(cmd.OutOrStdout(), body)
			}
			var resp struct {
				Items []struct {
					ID         int64           `json:"id"`
					Type       string          `json:"type"`
					TaskRunID  *string         `json:"task_run_id"`
					OccurredAt time.Time       `json:"occurred_at"`
					Payload    json.RawMessage `json:"payload"`
				} `json:"items"`
			}
			if err := json.Unmarshal(body, &resp); err != nil {
				return err
			}
			tw := newTabWriter(cmd.OutOrStdout())
			fmt.Fprintln(tw, "ID\tTIME\tTYPE\tPAYLOAD")
			for _, ev := range resp.Items {
				payload := strings.TrimSpace(string(ev.Payload))
				if len(payload) > 120 {
					payload = payload[:117] + "..."
				}
				fmt.Fprintf(tw, "%d\t%s\t%s\t%s\n", ev.ID, fmtTime(ev.OccurredAt), ev.Type, payload)
			}
			return tw.Flush()
		},
	}

	watch := &cobra.Command{
		Use:   "watch <run-id>",
		Short: "Follow a run until it finishes (exit code reflects run outcome)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return watchRun(app, cmd, args[0])
		},
	}

	cancel := &cobra.Command{
		Use:   "cancel <run-id>",
		Short: "Request cooperative cancellation of a run",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			body, _, err := app.client().call("POST", "/api/v1/runs/"+args[0]+"/cancel", nil, nil)
			if err != nil {
				return err
			}
			if app.opts.jsonOut {
				return printJSON(cmd.OutOrStdout(), body)
			}
			var rd runDetailView
			_ = json.Unmarshal(body, &rd)
			fmt.Fprintf(cmd.OutOrStdout(), "Run %s status=%s\n", rd.Run.ID, rd.Run.Status)
			return nil
		},
	}

	retry := &cobra.Command{
		Use:   "retry <run-id>",
		Short: "Retry a FAILED or TIMED_OUT run (completed tasks are preserved)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			body, _, err := app.client().call("POST", "/api/v1/runs/"+args[0]+"/retry", nil, nil)
			if err != nil {
				return err
			}
			if app.opts.jsonOut {
				return printJSON(cmd.OutOrStdout(), body)
			}
			var rd runDetailView
			_ = json.Unmarshal(body, &rd)
			fmt.Fprintf(cmd.OutOrStdout(), "Retried run %s status=%s\n", rd.Run.ID, rd.Run.Status)
			return nil
		},
	}

	cmd.AddCommand(list, inspect, logs, events, watch, cancel, retry)
	return cmd
}

// ---------- workers ----------

func newWorkersCmd(app *appContext) *cobra.Command {
	cmd := &cobra.Command{Use: "workers", Aliases: []string{"worker"}, Short: "Inspect registered workers"}
	list := &cobra.Command{
		Use:   "list",
		Short: "List registered workers with liveness",
		RunE: func(cmd *cobra.Command, args []string) error {
			body, _, err := app.client().call("GET", "/api/v1/workers", nil, nil)
			if err != nil {
				return err
			}
			if app.opts.jsonOut {
				return printJSON(cmd.OutOrStdout(), body)
			}
			var resp struct {
				Items []struct {
					ID                 string    `json:"id"`
					Name               string    `json:"name"`
					Status             string    `json:"status"`
					SupportedTaskTypes []string  `json:"supported_task_types"`
					ActiveTasks        int       `json:"active_tasks"`
					MaxConcurrency     int       `json:"max_concurrency"`
					LastHeartbeatAt    time.Time `json:"last_heartbeat_at"`
					Version            string    `json:"version"`
				} `json:"items"`
			}
			if err := json.Unmarshal(body, &resp); err != nil {
				return err
			}
			if len(resp.Items) == 0 {
				fmt.Fprintln(cmd.OutOrStdout(), "No workers registered.")
				return nil
			}
			tw := newTabWriter(cmd.OutOrStdout())
			fmt.Fprintln(tw, "ID\tNAME\tSTATUS\tACTIVE\tTASK TYPES\tLAST HEARTBEAT\tVERSION")
			for _, w := range resp.Items {
				fmt.Fprintf(tw, "%s\t%s\t%s\t%d/%d\t%s\t%s\t%s\n", w.ID, w.Name, w.Status, w.ActiveTasks, w.MaxConcurrency, strings.Join(w.SupportedTaskTypes, ","), fmtTime(w.LastHeartbeatAt), w.Version)
			}
			return tw.Flush()
		},
	}
	inspect := &cobra.Command{
		Use:   "inspect <worker-id>",
		Short: "Show a worker and its recent attempts",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			c := app.client()
			body, _, err := c.call("GET", "/api/v1/workers/"+args[0], nil, nil)
			if err != nil {
				return err
			}
			attempts, _, err := c.call("GET", "/api/v1/workers/"+args[0]+"/attempts?limit=50", nil, nil)
			if err != nil {
				return err
			}
			if app.opts.jsonOut {
				fmt.Fprintf(cmd.OutOrStdout(), "{\"worker\": %s, \"attempts\": %s}\n", strings.TrimSpace(string(body)), strings.TrimSpace(string(attempts)))
				return nil
			}
			var w struct {
				ID                 string    `json:"id"`
				Name               string    `json:"name"`
				Hostname           string    `json:"hostname"`
				Version            string    `json:"version"`
				Status             string    `json:"status"`
				Stale              bool      `json:"stale"`
				SupportedTaskTypes []string  `json:"supported_task_types"`
				ActiveTasks        int       `json:"active_tasks"`
				MaxConcurrency     int       `json:"max_concurrency"`
				LastHeartbeatAt    time.Time `json:"last_heartbeat_at"`
			}
			if err := json.Unmarshal(body, &w); err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			fmt.Fprintf(out, "Worker: %s (%s)\nID: %s\nHostname: %s\nVersion: %s\nStatus: %s (stale=%v)\nActive tasks: %d/%d\nLast heartbeat: %s\nTask types: %s\n",
				w.Name, w.ID, w.ID, w.Hostname, w.Version, w.Status, w.Stale, w.ActiveTasks, w.MaxConcurrency, fmtTime(w.LastHeartbeatAt), strings.Join(w.SupportedTaskTypes, ", "))
			var att struct {
				Items []struct {
					ID            string     `json:"attempt_id"`
					WorkflowRunID string     `json:"workflow_run_id"`
					TaskType      string     `json:"task_type"`
					Status        string     `json:"status"`
					AttemptNumber int        `json:"attempt_number"`
					StartedAt     *time.Time `json:"started_at"`
					CompletedAt   *time.Time `json:"completed_at"`
				} `json:"items"`
			}
			_ = json.Unmarshal(attempts, &att)
			if len(att.Items) > 0 {
				fmt.Fprintln(out, "\nRecent attempts:")
				tw := newTabWriter(out)
				fmt.Fprintln(tw, "  ATTEMPT\tTASK TYPE\tSTATUS\t#\tRUN\tSTARTED\tCOMPLETED")
				for _, a := range att.Items {
					fmt.Fprintf(tw, "  %s\t%s\t%s\t%d\t%s\t%s\t%s\n", shortID(a.ID), a.TaskType, a.Status, a.AttemptNumber, shortID(a.WorkflowRunID), fmtTimePtr(a.StartedAt), fmtTimePtr(a.CompletedAt))
				}
				_ = tw.Flush()
			}
			return nil
		},
	}
	cmd.AddCommand(list, inspect)
	return cmd
}

// ---------- schedules ----------

func newSchedulesCmd(app *appContext) *cobra.Command {
	cmd := &cobra.Command{Use: "schedules", Aliases: []string{"schedule"}, Short: "Manage cron schedules"}

	list := &cobra.Command{
		Use:   "list",
		Short: "List schedules",
		RunE: func(cmd *cobra.Command, args []string) error {
			body, _, err := app.client().call("GET", "/api/v1/schedules", nil, nil)
			if err != nil {
				return err
			}
			if app.opts.jsonOut {
				return printJSON(cmd.OutOrStdout(), body)
			}
			var resp struct {
				Items []struct {
					ID           string     `json:"id"`
					Name         string     `json:"name"`
					WorkflowName string     `json:"workflow_name"`
					Cron         string     `json:"cron"`
					Timezone     string     `json:"timezone"`
					Enabled      bool       `json:"enabled"`
					NextRunAt    time.Time  `json:"next_run_at"`
					LastRunAt    *time.Time `json:"last_run_at"`
				} `json:"items"`
			}
			if err := json.Unmarshal(body, &resp); err != nil {
				return err
			}
			if len(resp.Items) == 0 {
				fmt.Fprintln(cmd.OutOrStdout(), "No schedules configured.")
				return nil
			}
			tw := newTabWriter(cmd.OutOrStdout())
			fmt.Fprintln(tw, "ID\tNAME\tWORKFLOW\tCRON\tTIMEZONE\tENABLED\tNEXT RUN\tLAST RUN")
			for _, s := range resp.Items {
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%v\t%s\t%s\n", s.ID, s.Name, s.WorkflowName, s.Cron, s.Timezone, s.Enabled, fmtTime(s.NextRunAt), fmtTimePtr(s.LastRunAt))
			}
			return tw.Flush()
		},
	}

	get := &cobra.Command{
		Use:   "get <schedule-id>",
		Short: "Show a schedule",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			body, _, err := app.client().call("GET", "/api/v1/schedules/"+args[0], nil, nil)
			if err != nil {
				return err
			}
			if app.opts.jsonOut {
				return printJSON(cmd.OutOrStdout(), body)
			}
			return printJSON(cmd.OutOrStdout(), body)
		},
	}

	var workflow, cronExpr, timezone, name, input, inputFile, versionStr string
	var disabled bool
	create := &cobra.Command{
		Use:     "create",
		Short:   "Create a cron schedule pinned to a workflow version",
		Example: `  spindle schedules create --workflow order-processing --cron "*/5 * * * *" --timezone Asia/Jakarta --name "every-five-minutes"`,
		RunE: func(cmd *cobra.Command, args []string) error {
			if workflow == "" || cronExpr == "" {
				return fmt.Errorf("--workflow and --cron are required")
			}
			id, _, err := resolveWorkflow(app, workflow)
			if err != nil {
				return err
			}
			rawInput := json.RawMessage(`{}`)
			switch {
			case input != "" && inputFile != "":
				return fmt.Errorf("use either --input or --input-file, not both")
			case input != "":
				rawInput = json.RawMessage(input)
			case inputFile != "":
				data, rerr := readFileOrStdin(inputFile, cmd.InOrStdin())
				if rerr != nil {
					return rerr
				}
				rawInput = json.RawMessage(data)
			}
			if !json.Valid(rawInput) {
				return fmt.Errorf("input is not valid JSON")
			}
			payload := map[string]any{"workflow_id": id, "cron": cronExpr, "input": rawInput, "enabled": !disabled}
			if timezone != "" {
				payload["timezone"] = timezone
			}
			if name != "" {
				payload["name"] = name
			}
			if versionStr != "" {
				var v int
				if _, perr := fmt.Sscanf(versionStr, "%d", &v); perr != nil {
					return fmt.Errorf("--version must be an integer")
				}
				payload["version"] = v
			}
			body, _, err := app.client().call("POST", "/api/v1/schedules", payload, nil)
			if err != nil {
				return err
			}
			if app.opts.jsonOut {
				return printJSON(cmd.OutOrStdout(), body)
			}
			var s struct {
				ID        string    `json:"id"`
				Name      string    `json:"name"`
				Cron      string    `json:"cron"`
				Timezone  string    `json:"timezone"`
				Enabled   bool      `json:"enabled"`
				NextRunAt time.Time `json:"next_run_at"`
			}
			if err := json.Unmarshal(body, &s); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Created schedule %s (%s) cron=%q timezone=%s enabled=%v next run=%s\n", s.ID, s.Name, s.Cron, s.Timezone, s.Enabled, fmtTime(s.NextRunAt))
			return nil
		},
	}
	create.Flags().StringVar(&workflow, "workflow", "", "Workflow name or ID (required)")
	create.Flags().StringVar(&cronExpr, "cron", "", "5-field cron expression, e.g. \"*/5 * * * *\" (required)")
	create.Flags().StringVar(&timezone, "timezone", "UTC", "IANA timezone name")
	create.Flags().StringVar(&name, "name", "", "Human-friendly schedule name")
	create.Flags().StringVar(&input, "input", "", "Run input JSON (default {})")
	create.Flags().StringVar(&inputFile, "input-file", "", "Read run input JSON from a file ('-' for stdin)")
	create.Flags().StringVar(&versionStr, "version", "", "Workflow version to pin (default latest)")
	create.Flags().BoolVar(&disabled, "disabled", false, "Create the schedule disabled")

	setEnabled := func(enabled bool, verb string) *cobra.Command {
		return &cobra.Command{
			Use:   verb + " <schedule-id>",
			Short: "Enable or disable a schedule (" + verb + ")",
			Args:  cobra.ExactArgs(1),
			RunE: func(cmd *cobra.Command, args []string) error {
				body, _, err := app.client().call("PATCH", "/api/v1/schedules/"+args[0], map[string]any{"enabled": enabled}, nil)
				if err != nil {
					return err
				}
				if app.opts.jsonOut {
					return printJSON(cmd.OutOrStdout(), body)
				}
				fmt.Fprintf(cmd.OutOrStdout(), "Schedule %s enabled=%v\n", args[0], enabled)
				return nil
			},
		}
	}

	del := &cobra.Command{
		Use:   "delete <schedule-id>",
		Short: "Delete a schedule",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if _, _, err := app.client().call("DELETE", "/api/v1/schedules/"+args[0], nil, nil); err != nil {
				return err
			}
			if !app.opts.jsonOut {
				fmt.Fprintf(cmd.OutOrStdout(), "Deleted schedule %s\n", args[0])
			}
			return nil
		},
	}

	cmd.AddCommand(list, get, create, setEnabled(false, "pause"), setEnabled(true, "resume"), del)
	return cmd
}

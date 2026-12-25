// Command spindle is the Spindle command-line client. It talks to the
// control-plane HTTP API, stores credentials in ~/.spindle/config.json and
// supports JSON output for scripting.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/spindle-workflow/spindle/internal/platform/observability"
)

// Exit codes used by the CLI. Run watch / run --watch return the exit code of
// the observed workflow run.
const (
	exitOK           = 0
	exitGeneric      = 1
	exitUsage        = 2
	exitRunFailed    = 3
	exitRunCancelled = 4
	exitRunTimedOut  = 5
)

// exitError carries a process exit code alongside an optional message.
type exitError struct {
	code int
	err  error
}

func (e *exitError) Error() string {
	if e.err == nil {
		return ""
	}
	return e.err.Error()
}

func (e *exitError) Unwrap() error { return e.err }

func main() {
	root := newRootCmd()
	if err := root.Execute(); err != nil {
		var ee *exitError
		if errors.As(err, &ee) {
			if ee.err != nil {
				fmt.Fprintln(os.Stderr, "error:", ee.err)
			}
			os.Exit(ee.code)
		}
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(exitGeneric)
	}
}

// cliConfig is the persisted CLI state.
type cliConfig struct {
	APIURL       string `json:"api_url"`
	AccessToken  string `json:"access_token,omitempty"`
	RefreshToken string `json:"refresh_token,omitempty"`
	Email        string `json:"email,omitempty"`
	OrgID        string `json:"organization_id,omitempty"`
	OrgName      string `json:"organization_name,omitempty"`
}

// globalOptions are bound to persistent root flags.
type globalOptions struct {
	apiURL       string
	token        string
	refreshToken string
	configPath   string
	jsonOut      bool
}

type appContext struct {
	opts   *globalOptions
	cfg    cliConfig
	cfgSet bool
	in     *bufio.Reader
}

func defaultConfigPath() string {
	if p := strings.TrimSpace(os.Getenv("SPINDLE_CONFIG")); p != "" {
		return p
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ".spindle-config.json"
	}
	return filepath.Join(home, ".spindle", "config.json")
}

func loadCLIConfig(path string) cliConfig {
	var cfg cliConfig
	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg
	}
	_ = json.Unmarshal(raw, &cfg)
	return cfg
}

func saveCLIConfig(path string, cfg cliConfig) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create config directory: %w", err)
	}
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		return fmt.Errorf("write config: %w", err)
	}
	return nil
}

func (a *appContext) resolveBaseURL() string {
	if a.opts.apiURL != "" {
		return strings.TrimRight(a.opts.apiURL, "/")
	}
	if v := strings.TrimSpace(os.Getenv("SPINDLE_API_URL")); v != "" {
		return strings.TrimRight(v, "/")
	}
	if a.cfg.APIURL != "" {
		return strings.TrimRight(a.cfg.APIURL, "/")
	}
	return "http://localhost:8080"
}

func (a *appContext) resolveToken() string {
	if a.opts.token != "" {
		return a.opts.token
	}
	if v := strings.TrimSpace(os.Getenv("SPINDLE_TOKEN")); v != "" {
		return v
	}
	return a.cfg.AccessToken
}

func (a *appContext) resolveRefreshToken() string {
	if a.opts.refreshToken != "" {
		return a.opts.refreshToken
	}
	return a.cfg.RefreshToken
}

// apiClient is a thin HTTP client with automatic access-token refresh.
type apiClient struct {
	app  *appContext
	http *http.Client
}

func (a *appContext) client() *apiClient {
	return &apiClient{app: a, http: &http.Client{Timeout: 60 * time.Second}}
}

type apiError struct {
	Status  int
	Code    string `json:"code"`
	Message string `json:"message"`
	Issues  []struct {
		Field   string `json:"field"`
		Message string `json:"message"`
	} `json:"issues"`
}

func (e *apiError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("%s (%d): %s", e.Code, e.Status, e.Message)
	}
	return fmt.Sprintf("HTTP %d: %s", e.Status, e.Message)
}

func parseErrorResponse(status int, body []byte) error {
	var env struct {
		Error apiError `json:"error"`
	}
	if err := json.Unmarshal(body, &env); err == nil && (env.Error.Code != "" || env.Error.Message != "") {
		env.Error.Status = status
		if len(env.Error.Issues) > 0 {
			parts := make([]string, 0, len(env.Error.Issues))
			for _, is := range env.Error.Issues {
				parts = append(parts, is.Field+": "+is.Message)
			}
			env.Error.Message = env.Error.Message + " [" + strings.Join(parts, "; ") + "]"
		}
		return &env.Error
	}
	msg := strings.TrimSpace(string(body))
	if msg == "" {
		msg = http.StatusText(status)
	}
	return &apiError{Status: status, Code: "http_error", Message: msg}
}

// raw performs a request without retrying refresh. It returns status, headers
// and body; non-2xx responses are NOT treated as Go errors so callers can
// inspect them.
func (c *apiClient) raw(method, path, contentType string, payload []byte, auth bool, headers map[string]string) (int, http.Header, []byte, error) {
	var body io.Reader
	if payload != nil {
		body = bytes.NewReader(payload)
	}
	req, err := http.NewRequest(method, c.app.resolveBaseURL()+path, body)
	if err != nil {
		return 0, nil, nil, err
	}
	if payload != nil {
		if contentType == "" {
			contentType = "application/json"
		}
		req.Header.Set("Content-Type", contentType)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "spindle-cli/"+observability.Version())
	if tok := c.app.resolveToken(); auth && tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	for k, v := range headers {
		if v != "" {
			req.Header.Set(k, v)
		}
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, nil, fmt.Errorf("request to %s failed: %w (is the API reachable at %s?)", path, err, c.app.resolveBaseURL())
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, resp.Header, nil, err
	}
	return resp.StatusCode, resp.Header, data, nil
}

// refreshAccessToken exchanges the stored refresh token for new tokens and
// persists them. It is called once when an authenticated request returns 401.
func (c *apiClient) refreshAccessToken() error {
	rt := c.app.resolveRefreshToken()
	if rt == "" {
		return errors.New("no refresh token stored; run 'spindle login'")
	}
	payload, _ := json.Marshal(map[string]string{"refresh_token": rt})
	status, _, body, err := c.raw(http.MethodPost, "/api/v1/auth/refresh", "application/json", payload, false, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return parseErrorResponse(status, body)
	}
	var sess sessionPayload
	if err := json.Unmarshal(body, &sess); err != nil {
		return fmt.Errorf("decode refresh response: %w", err)
	}
	c.app.cfg.AccessToken = sess.AccessToken
	c.app.cfg.RefreshToken = sess.RefreshToken
	c.app.opts.token = ""
	if err := saveCLIConfig(c.app.opts.configPath, c.app.cfg); err != nil {
		return fmt.Errorf("save refreshed credentials: %w", err)
	}
	return nil
}

// call performs a JSON API request with authentication and one automatic
// token refresh on 401. It returns the response body for 2xx statuses and an
// *apiError otherwise.
func (c *apiClient) call(method, path string, in any, headers map[string]string) ([]byte, http.Header, error) {
	var payload []byte
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return nil, nil, err
		}
		payload = raw
	}
	return c.callRaw(method, path, "application/json", payload, headers)
}

func (c *apiClient) callRaw(method, path, contentType string, payload []byte, headers map[string]string) ([]byte, http.Header, error) {
	status, hdr, body, err := c.raw(method, path, contentType, payload, true, headers)
	if err != nil {
		return nil, nil, err
	}
	if status == http.StatusUnauthorized && !strings.HasPrefix(path, "/api/v1/auth/") {
		if rerr := c.refreshAccessToken(); rerr == nil {
			status, hdr, body, err = c.raw(method, path, contentType, payload, true, headers)
			if err != nil {
				return nil, nil, err
			}
		}
	}
	if status < 200 || status >= 300 {
		return nil, hdr, parseErrorResponse(status, body)
	}
	return body, hdr, nil
}

type sessionPayload struct {
	User struct {
		ID    string `json:"id"`
		Email string `json:"email"`
	} `json:"user"`
	Organization struct {
		ID   string `json:"id"`
		Name string `json:"name"`
		Slug string `json:"slug"`
		Role string `json:"role"`
	} `json:"organization"`
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
}

func (a *appContext) persistSession(sess sessionPayload) error {
	a.cfg.APIURL = a.resolveBaseURL()
	a.cfg.AccessToken = sess.AccessToken
	a.cfg.RefreshToken = sess.RefreshToken
	a.cfg.Email = sess.User.Email
	a.cfg.OrgID = sess.Organization.ID
	a.cfg.OrgName = sess.Organization.Name
	return saveCLIConfig(a.opts.configPath, a.cfg)
}

// printJSON pretty-prints raw JSON when it is valid, otherwise prints it as is.
func printJSON(w io.Writer, raw []byte) error {
	var buf bytes.Buffer
	if err := json.Indent(&buf, bytes.TrimSpace(raw), "", "  "); err != nil {
		_, werr := w.Write(raw)
		return werr
	}
	buf.WriteByte('\n')
	_, err := w.Write(buf.Bytes())
	return err
}

func newRootCmd() *cobra.Command {
	opts := &globalOptions{}
	app := &appContext{opts: opts, in: bufio.NewReader(os.Stdin)}
	root := &cobra.Command{
		Use:           "spindle",
		Short:         "Spindle — self-hosted distributed workflow orchestration",
		SilenceUsage:  true,
		SilenceErrors: true,
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			if opts.configPath == "" {
				opts.configPath = defaultConfigPath()
			}
			app.cfg = loadCLIConfig(opts.configPath)
			return nil
		},
	}
	root.PersistentFlags().StringVar(&opts.apiURL, "api-url", "", "Spindle API base URL (default from SPINDLE_API_URL or config)")
	root.PersistentFlags().StringVar(&opts.token, "token", "", "Bearer access token (default from SPINDLE_TOKEN or config)")
	root.PersistentFlags().StringVar(&opts.refreshToken, "refresh-token", "", "Refresh token used to renew an expired access token")
	root.PersistentFlags().StringVar(&opts.configPath, "config", "", "Path to CLI config file (default ~/.spindle/config.json)")
	root.PersistentFlags().BoolVar(&opts.jsonOut, "json", false, "Print machine-readable JSON output where supported")
	root.AddCommand(
		newVersionCmd(),
		newLoginCmd(app),
		newLogoutCmd(app),
		newWhoamiCmd(app),
		newWorkflowsCmd(app),
		newRunCmd(app),
		newRunsCmd(app),
		newWorkersCmd(app),
		newSchedulesCmd(app),
		newCompletionCmd(root),
	)
	return root
}

func newVersionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the CLI and API version",
		Run: func(cmd *cobra.Command, args []string) {
			fmt.Fprintln(cmd.OutOrStdout(), "spindle", observability.Version())
		},
	}
}

func (a *appContext) readPassword() (string, error) {
	// Non-interactive stdin (pipes) is read directly; for terminals we do not
	// disable echo to stay portable, so prefer --password or SPINDLE_PASSWORD.
	line, err := a.in.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	return strings.TrimSpace(line), nil
}

func newLoginCmd(app *appContext) *cobra.Command {
	var email, password, orgID string
	cmd := &cobra.Command{
		Use:   "login",
		Short: "Log in and store credentials",
		Example: `  spindle login --email alice@example.com --password 'secret'
  SPINDLE_PASSWORD=secret spindle login --email alice@example.com --api-url http://localhost:8080`,
		RunE: func(cmd *cobra.Command, args []string) error {
			if email == "" {
				return fmt.Errorf("--email is required")
			}
			if password == "" {
				password = os.Getenv("SPINDLE_PASSWORD")
			}
			if password == "" {
				fmt.Fprint(cmd.ErrOrStderr(), "Password: ")
				pw, err := app.readPassword()
				if err != nil {
					return err
				}
				password = pw
			}
			if password == "" {
				return fmt.Errorf("password is required (use --password or SPINDLE_PASSWORD)")
			}
			req := map[string]any{"email": email, "password": password}
			if orgID != "" {
				req["organization_id"] = orgID
			}
			payload, _ := json.Marshal(req)
			c := app.client()
			status, _, body, err := c.raw(http.MethodPost, "/api/v1/auth/login", "application/json", payload, false, nil)
			if err != nil {
				return err
			}
			if status != http.StatusOK {
				return parseErrorResponse(status, body)
			}
			var sess sessionPayload
			if err := json.Unmarshal(body, &sess); err != nil {
				return fmt.Errorf("decode login response: %w", err)
			}
			if err := app.persistSession(sess); err != nil {
				return err
			}
			if app.opts.jsonOut {
				return printJSON(cmd.OutOrStdout(), body)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Logged in as %s\nOrganization: %s (%s)\nRole: %s\nCredentials saved to %s\n",
				sess.User.Email, sess.Organization.Name, sess.Organization.ID, sess.Organization.Role, app.opts.configPath)
			return nil
		},
	}
	cmd.Flags().StringVar(&email, "email", "", "Account email")
	cmd.Flags().StringVar(&password, "password", "", "Account password (or set SPINDLE_PASSWORD)")
	cmd.Flags().StringVar(&orgID, "org", "", "Organization ID to log in to (default: first membership)")
	return cmd
}

func newLogoutCmd(app *appContext) *cobra.Command {
	return &cobra.Command{
		Use:   "logout",
		Short: "Revoke the current session and remove stored credentials",
		RunE: func(cmd *cobra.Command, args []string) error {
			if rt := app.resolveRefreshToken(); rt != "" {
				payload, _ := json.Marshal(map[string]string{"refresh_token": rt})
				_, _, _, _ = app.client().raw(http.MethodPost, "/api/v1/auth/logout", "application/json", payload, false, nil)
			}
			app.cfg.AccessToken = ""
			app.cfg.RefreshToken = ""
			app.cfg.Email = ""
			app.cfg.OrgID = ""
			app.cfg.OrgName = ""
			if err := saveCLIConfig(app.opts.configPath, app.cfg); err != nil {
				return err
			}
			if !app.opts.jsonOut {
				fmt.Fprintln(cmd.OutOrStdout(), "Logged out.")
			}
			return nil
		},
	}
}

func newWhoamiCmd(app *appContext) *cobra.Command {
	return &cobra.Command{
		Use:   "whoami",
		Short: "Show the authenticated user and organization",
		RunE: func(cmd *cobra.Command, args []string) error {
			body, _, err := app.client().call(http.MethodGet, "/api/v1/auth/me", nil, nil)
			if err != nil {
				return err
			}
			if app.opts.jsonOut {
				return printJSON(cmd.OutOrStdout(), body)
			}
			var me struct {
				Email        string `json:"email"`
				Role         string `json:"role"`
				UserID       string `json:"user_id"`
				Organization struct {
					ID   string `json:"id"`
					Name string `json:"name"`
					Slug string `json:"slug"`
				} `json:"organization"`
			}
			if err := json.Unmarshal(body, &me); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "%s <%s>\nOrganization: %s (%s)\nRole: %s\n", me.Email, me.UserID, me.Organization.Name, me.Organization.ID, me.Role)
			return nil
		},
	}
}

func newCompletionCmd(root *cobra.Command) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "completion [bash|zsh|fish|powershell]",
		Short: "Generate shell completion scripts",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			out := cmd.OutOrStdout()
			switch args[0] {
			case "bash":
				return root.GenBashCompletionV2(out, true)
			case "zsh":
				return root.GenZshCompletion(out)
			case "fish":
				return root.GenFishCompletion(out, true)
			case "powershell":
				return root.GenPowerShellCompletionWithDesc(out)
			default:
				return fmt.Errorf("unsupported shell %q (use bash, zsh, fish or powershell)", args[0])
			}
		},
	}
	return cmd
}

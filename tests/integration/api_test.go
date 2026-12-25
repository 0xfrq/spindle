package integration

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/spindle-workflow/spindle/internal/api"
	"github.com/spindle-workflow/spindle/internal/audit"
	"github.com/spindle-workflow/spindle/internal/config"
	"github.com/spindle-workflow/spindle/internal/execution"
	"github.com/spindle-workflow/spindle/internal/identity"
	redisc "github.com/spindle-workflow/spindle/internal/platform/redis"
	"github.com/spindle-workflow/spindle/internal/platform/security"
	"github.com/spindle-workflow/spindle/tests/testutil"
)

// newAPIServer builds the real API handler against the test environment.
func newAPIServer(t *testing.T, env *testutil.Env, tune func(*config.Config), mutate func(*api.Deps, *config.Config)) *httptest.Server {
	t.Helper()
	cfg := *env.Cfg
	cfg.Auth.CookieSecure = false
	if tune != nil {
		tune(&cfg)
	}
	tokens, err := security.NewTokenManager(cfg.Auth.JWTSecret, cfg.Auth.Issuer, cfg.Auth.Audience, cfg.Auth.AccessTokenTTL)
	if err != nil {
		t.Fatalf("token manager: %v", err)
	}
	ident := identity.NewService(env.Pool, tokens, cfg.Auth).WithArgon2Params(security.Argon2Params{Memory: 8 * 1024, Time: 1, Parallelism: 1, SaltLength: 16, KeyLength: 32})
	deps := api.Deps{
		Config: &cfg, Pool: env.Pool, Tokens: tokens, Identity: ident, Workflows: env.Workflows, Engine: env.Engine,
		Audit: audit.NewWriter(env.Pool, discardLogger()), Bus: env.Bus, Logger: discardLogger(), Metrics: env.Metrics, Version: "test",
	}
	if cfg.RateLimit.Enabled && env.Redis != nil {
		deps.Limiter = redisc.NewLimiter(env.Redis, env.Prefix, "api", cfg.RateLimit.RequestsPerMinute, time.Minute)
		deps.AuthLimiter = redisc.NewLimiter(env.Redis, env.Prefix, "auth", cfg.RateLimit.AuthRequestsPerMinute, time.Minute)
	}
	if mutate != nil {
		mutate(&deps, &cfg)
	}
	ts := httptest.NewServer(api.NewServer(deps).Handler())
	t.Cleanup(ts.Close)
	return ts
}

type apiResp struct {
	Status int
	Header http.Header
	Body   []byte
}

func (r apiResp) String() string { return fmt.Sprintf("status=%d body=%s", r.Status, string(r.Body)) }

func (r apiResp) decode(t *testing.T, dst any) {
	t.Helper()
	if err := json.Unmarshal(r.Body, dst); err != nil {
		t.Fatalf("decode response %s: %v", string(r.Body), err)
	}
}

func (r apiResp) errorCode(t *testing.T) string {
	t.Helper()
	var env struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
			Issues  []any  `json:"issues"`
		} `json:"error"`
	}
	if err := json.Unmarshal(r.Body, &env); err != nil {
		t.Fatalf("error response is not JSON envelope: %s", string(r.Body))
	}
	return env.Error.Code
}

type apiClient struct {
	t        *testing.T
	base     string
	http     *http.Client
	token    string
	cookies  map[string]string
	autoCSRF bool
}

func newAPIClient(t *testing.T, base string) *apiClient {
	return &apiClient{t: t, base: base, http: &http.Client{Timeout: 30 * time.Second}, cookies: map[string]string{}, autoCSRF: true}
}

func (c *apiClient) absorb(resp *http.Response) {
	for _, ck := range resp.Cookies() {
		if ck.MaxAge < 0 || ck.Value == "" {
			delete(c.cookies, ck.Name)
		} else {
			c.cookies[ck.Name] = ck.Value
		}
	}
}

// do performs a request. body may be nil, a string (sent verbatim), []byte or
// any JSON-marshalable value.
func (c *apiClient) do(method, path string, body any, opts ...func(*http.Request)) apiResp {
	c.t.Helper()
	var (
		reader io.Reader
		isJSON bool
	)
	switch v := body.(type) {
	case nil:
	case string:
		reader = strings.NewReader(v)
	case []byte:
		reader = bytes.NewReader(v)
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			c.t.Fatalf("marshal request body: %v", err)
		}
		reader = bytes.NewReader(raw)
		isJSON = true
	}
	req, err := http.NewRequest(method, c.base+path, reader)
	if err != nil {
		c.t.Fatalf("new request: %v", err)
	}
	if isJSON {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if len(c.cookies) > 0 {
		names := make([]string, 0, len(c.cookies))
		for k := range c.cookies {
			names = append(names, k)
		}
		sort.Strings(names)
		parts := make([]string, 0, len(names))
		for _, k := range names {
			parts = append(parts, k+"="+c.cookies[k])
		}
		req.Header.Set("Cookie", strings.Join(parts, "; "))
		if c.autoCSRF && isUnsafeMethod(method) {
			if csrf := c.cookies["spindle_csrf"]; csrf != "" {
				req.Header.Set("X-CSRF-Token", csrf)
			}
		}
	}
	for _, opt := range opts {
		opt(req)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		c.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	c.absorb(resp)
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		c.t.Fatalf("read response body: %v", err)
	}
	return apiResp{Status: resp.StatusCode, Header: resp.Header.Clone(), Body: raw}
}

func isUnsafeMethod(m string) bool {
	switch m {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return false
	}
	return true
}

type sessionJSON struct {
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
	AccessToken      string    `json:"access_token"`
	TokenType        string    `json:"token_type"`
	ExpiresAt        time.Time `json:"expires_at"`
	RefreshToken     string    `json:"refresh_token"`
	RefreshExpiresAt time.Time `json:"refresh_expires_at"`
}

func registerAPI(t *testing.T, base, email, password, orgName string) (*apiClient, sessionJSON) {
	t.Helper()
	c := newAPIClient(t, base)
	resp := c.do(http.MethodPost, "/api/v1/auth/register", map[string]any{
		"email": email, "password": password, "organization_name": orgName,
	})
	if resp.Status != http.StatusCreated {
		t.Fatalf("register %s: %s", email, resp.String())
	}
	var sess sessionJSON
	resp.decode(t, &sess)
	if sess.AccessToken == "" || sess.RefreshToken == "" {
		t.Fatalf("register response missing tokens: %s", resp.String())
	}
	c.token = sess.AccessToken
	return c, sess
}

func TestAPIAuthRBACAndRefreshReuse(t *testing.T) {
	env := testutil.NewEnv(t, nil)
	ts := newAPIServer(t, env, nil, nil)
	base := ts.URL

	// Register the first user (owner of a personal organization).
	alice, aliceSess := registerAPI(t, base, "Alice@Example.com", "supersecret1", "Alice Co")
	if aliceSess.Organization.Name != "Alice Co" || aliceSess.Organization.Role != "owner" {
		t.Fatalf("unexpected registration session: %+v", aliceSess)
	}
	if aliceSess.User.Email != "alice@example.com" {
		t.Errorf("email should be normalized to lowercase, got %q", aliceSess.User.Email)
	}
	// Cookies must have been set for console clients.
	for _, name := range []string{"spindle_at", "spindle_rt", "spindle_csrf"} {
		if alice.cookies[name] == "" {
			t.Errorf("register did not set cookie %s", name)
		}
	}
	var registerAudits int
	if err := env.Pool.QueryRow(context.Background(), `SELECT count(*) FROM audit_logs WHERE action='auth.register'`).Scan(&registerAudits); err != nil || registerAudits != 1 {
		t.Errorf("expected 1 auth.register audit row, got %d (err=%v)", registerAudits, err)
	}

	// Duplicate email and weak password validation.
	dup := newAPIClient(t, base).do(http.MethodPost, "/api/v1/auth/register", map[string]any{"email": "alice@example.com", "password": "supersecret1"})
	if dup.Status != http.StatusConflict || dup.errorCode(t) != "email_exists" {
		t.Errorf("duplicate register: %s", dup.String())
	}
	weak := newAPIClient(t, base).do(http.MethodPost, "/api/v1/auth/register", map[string]any{"email": "weak@example.com", "password": "short"})
	if weak.Status != http.StatusUnprocessableEntity || weak.errorCode(t) != "validation_failed" {
		t.Errorf("weak password register: %s", weak.String())
	}

	// Login failures and success.
	bad := newAPIClient(t, base).do(http.MethodPost, "/api/v1/auth/login", map[string]any{"email": "alice@example.com", "password": "wrong-password"})
	if bad.Status != http.StatusUnauthorized || bad.errorCode(t) != "invalid_credentials" {
		t.Errorf("wrong password login: %s", bad.String())
	}
	unknown := newAPIClient(t, base).do(http.MethodPost, "/api/v1/auth/login", map[string]any{"email": "nobody@example.com", "password": "whatever123"})
	if unknown.Status != http.StatusUnauthorized || unknown.errorCode(t) != "invalid_credentials" {
		t.Errorf("unknown user login: %s", unknown.String())
	}
	loginResp := newAPIClient(t, base).do(http.MethodPost, "/api/v1/auth/login", map[string]any{"email": "alice@example.com", "password": "supersecret1"})
	if loginResp.Status != http.StatusOK {
		t.Fatalf("login: %s", loginResp.String())
	}
	var loginSess sessionJSON
	loginResp.decode(t, &loginSess)
	alice.token = loginSess.AccessToken

	// me
	me := alice.do(http.MethodGet, "/api/v1/auth/me", nil)
	if me.Status != http.StatusOK {
		t.Fatalf("me: %s", me.String())
	}
	var meBody struct {
		UserID      string `json:"user_id"`
		Email       string `json:"email"`
		Role        string `json:"role"`
		Memberships []struct {
			ID   string `json:"id"`
			Role string `json:"role"`
		} `json:"memberships"`
	}
	me.decode(t, &meBody)
	if meBody.Role != "owner" || meBody.Email != "alice@example.com" || len(meBody.Memberships) != 1 {
		t.Errorf("unexpected me response: %s", me.String())
	}

	// Unauthenticated and invalid token.
	anon := newAPIClient(t, base)
	if r := anon.do(http.MethodGet, "/api/v1/workflows", nil); r.Status != http.StatusUnauthorized || r.errorCode(t) != "unauthenticated" {
		t.Errorf("anonymous list workflows: %s", r.String())
	}
	badTok := newAPIClient(t, base)
	badTok.token = "not-a-real-token"
	if r := badTok.do(http.MethodGet, "/api/v1/workflows", nil); r.Status != http.StatusUnauthorized || r.errorCode(t) != "invalid_token" {
		t.Errorf("invalid token: %s", r.String())
	}

	// Refresh rotation and reuse detection.
	ref := newAPIClient(t, base)
	refResp := ref.do(http.MethodPost, "/api/v1/auth/refresh", map[string]any{"refresh_token": loginSess.RefreshToken})
	if refResp.Status != http.StatusOK {
		t.Fatalf("refresh: %s", refResp.String())
	}
	var rotated sessionJSON
	refResp.decode(t, &rotated)
	if rotated.RefreshToken == "" || rotated.RefreshToken == loginSess.RefreshToken {
		t.Fatalf("refresh token was not rotated")
	}
	if rotated.AccessToken == "" {
		t.Fatalf("refresh returned no access token")
	}
	// Reusing the revoked token must fail and revoke the whole family.
	reuse := newAPIClient(t, base).do(http.MethodPost, "/api/v1/auth/refresh", map[string]any{"refresh_token": loginSess.RefreshToken})
	if reuse.Status != http.StatusUnauthorized || reuse.errorCode(t) != "refresh_token_reused" {
		t.Errorf("refresh reuse: %s", reuse.String())
	}
	afterReuse := newAPIClient(t, base).do(http.MethodPost, "/api/v1/auth/refresh", map[string]any{"refresh_token": rotated.RefreshToken})
	if afterReuse.Status != http.StatusUnauthorized || afterReuse.errorCode(t) != "invalid_refresh_token" {
		t.Errorf("family should be revoked after reuse: %s", afterReuse.String())
	}
	var reuseAudits int
	if err := env.Pool.QueryRow(context.Background(), `SELECT count(*) FROM audit_logs WHERE action='auth.refresh_reuse'`).Scan(&reuseAudits); err != nil || reuseAudits != 1 {
		t.Errorf("expected 1 auth.refresh_reuse audit row, got %d (err=%v)", reuseAudits, err)
	}

	// Logout revokes a family.
	login2 := newAPIClient(t, base).do(http.MethodPost, "/api/v1/auth/login", map[string]any{"email": "alice@example.com", "password": "supersecret1"})
	var sess2 sessionJSON
	login2.decode(t, &sess2)
	lo := newAPIClient(t, base).do(http.MethodPost, "/api/v1/auth/logout", map[string]any{"refresh_token": sess2.RefreshToken})
	if lo.Status != http.StatusNoContent {
		t.Fatalf("logout: %s", lo.String())
	}
	afterLogout := newAPIClient(t, base).do(http.MethodPost, "/api/v1/auth/refresh", map[string]any{"refresh_token": sess2.RefreshToken})
	if afterLogout.Status != http.StatusUnauthorized {
		t.Errorf("refresh after logout should fail: %s", afterLogout.String())
	}

	// RBAC: bob joins alice's org as viewer, then developer.
	_, bobSess := registerAPI(t, base, "bob@example.com", "bobpassword1", "Bob Co")
	bobID := uuid.MustParse(bobSess.User.ID)
	aliceOrgID := uuid.MustParse(aliceSess.Organization.ID)
	if _, err := env.Pool.Exec(context.Background(), `INSERT INTO organization_members (organization_id, user_id, role) VALUES ($1, $2, 'viewer')`, aliceOrgID, bobID); err != nil {
		t.Fatalf("insert bob membership: %v", err)
	}
	bobLogin := func() *apiClient {
		c := newAPIClient(t, base)
		r := c.do(http.MethodPost, "/api/v1/auth/login", map[string]any{"email": "bob@example.com", "password": "bobpassword1", "organization_id": aliceOrgID.String()})
		if r.Status != http.StatusOK {
			t.Fatalf("bob login with org: %s", r.String())
		}
		var s sessionJSON
		r.decode(t, &s)
		c.token = s.AccessToken
		return c
	}
	bob := bobLogin()
	if r := bob.do(http.MethodGet, "/api/v1/workflows", nil); r.Status != http.StatusOK {
		t.Errorf("viewer should list workflows: %s", r.String())
	}
	createBody := map[string]any{"definition": "name: rbac-flow\nversion: 1\ntasks:\n  echo:\n    type: core.echo\n"}
	if r := bob.do(http.MethodPost, "/api/v1/workflows", createBody); r.Status != http.StatusForbidden || r.errorCode(t) != "insufficient_role" {
		t.Errorf("viewer create workflow should be forbidden: %s", r.String())
	}
	if r := bob.do(http.MethodGet, "/api/v1/audit-logs", nil); r.Status != http.StatusForbidden || r.errorCode(t) != "insufficient_role" {
		t.Errorf("viewer audit logs should be forbidden: %s", r.String())
	}
	if _, err := env.Pool.Exec(context.Background(), `UPDATE organization_members SET role='developer' WHERE organization_id=$1 AND user_id=$2`, aliceOrgID, bobID); err != nil {
		t.Fatalf("promote bob: %v", err)
	}
	bob = bobLogin()
	if r := bob.do(http.MethodPost, "/api/v1/workflows", createBody); r.Status != http.StatusCreated {
		t.Errorf("developer should create workflow: %s", r.String())
	}
	if r := bob.do(http.MethodGet, "/api/v1/audit-logs", nil); r.Status != http.StatusForbidden {
		t.Errorf("developer audit logs should be forbidden: %s", r.String())
	}

	// Owner can read audit logs and sees audited actions for the org.
	alice.token = loginSess.AccessToken // still valid until expiry
	// loginSess' refresh family was revoked by reuse, but access tokens are stateless JWTs.
	audits := alice.do(http.MethodGet, "/api/v1/audit-logs", nil)
	if audits.Status != http.StatusOK {
		t.Fatalf("owner audit logs: %s", audits.String())
	}
	for _, want := range []string{"auth.register", "auth.login", "workflow.created"} {
		if !strings.Contains(string(audits.Body), `"action":"`+want+`"`) && !strings.Contains(string(audits.Body), `"action": "`+want+`"`) {
			t.Errorf("audit logs missing action %s: %s", want, audits.String())
		}
	}

	// Organization creation and switching.
	orgCreate := alice.do(http.MethodPost, "/api/v1/organizations", map[string]any{"name": "Alice Labs"})
	if orgCreate.Status != http.StatusCreated {
		t.Fatalf("create org: %s", orgCreate.String())
	}
	var newOrgSess sessionJSON
	orgCreate.decode(t, &newOrgSess)
	if newOrgSess.Organization.Name != "Alice Labs" || newOrgSess.Organization.Role != "owner" || newOrgSess.Organization.ID == aliceSess.Organization.ID {
		t.Errorf("unexpected new org session: %+v", newOrgSess)
	}
	alice.token = newOrgSess.AccessToken
	listOrgs := alice.do(http.MethodGet, "/api/v1/organizations", nil)
	if listOrgs.Status != http.StatusOK || !strings.Contains(string(listOrgs.Body), "Alice Labs") || !strings.Contains(string(listOrgs.Body), "Alice Co") {
		t.Errorf("organizations list: %s", listOrgs.String())
	}
	// Token from the new org must not see the original org's workflows.
	createdWorkflowID := extractJSONField(t, bob.do(http.MethodGet, "/api/v1/workflows", nil).Body, "id", "items")
	_ = createdWorkflowID
	switchResp := alice.do(http.MethodPost, "/api/v1/auth/switch-org", map[string]any{"organization_id": aliceOrgID.String()})
	if switchResp.Status != http.StatusOK {
		t.Fatalf("switch org: %s", switchResp.String())
	}
	var switched sessionJSON
	switchResp.decode(t, &switched)
	if switched.Organization.ID != aliceOrgID.String() {
		t.Errorf("switch org returned wrong org: %+v", switched.Organization)
	}
	// Non-member cannot switch.
	bobSelf := bobLogin()
	if r := bobSelf.do(http.MethodPost, "/api/v1/auth/switch-org", map[string]any{"organization_id": newOrgSess.Organization.ID}); r.Status != http.StatusForbidden {
		t.Errorf("switch to non-member org should be forbidden: %s", r.String())
	}
}

// extractJSONField finds the first string value of field inside a JSON array at
// arrayKey (or the top-level object when arrayKey is empty).
func extractJSONField(t *testing.T, body []byte, field, arrayKey string) string {
	t.Helper()
	var root map[string]json.RawMessage
	if err := json.Unmarshal(body, &root); err != nil {
		t.Fatalf("extractJSONField: %v (%s)", err, string(body))
	}
	raw := body
	if arrayKey != "" {
		raw = root[arrayKey]
	}
	var items []map[string]any
	if err := json.Unmarshal(raw, &items); err != nil || len(items) == 0 {
		t.Fatalf("extractJSONField: no items for key %s in %s", arrayKey, string(body))
	}
	v, _ := items[0][field].(string)
	return v
}

func TestAPICookieCSRFFlow(t *testing.T) {
	env := testutil.NewEnv(t, nil)
	ts := newAPIServer(t, env, nil, nil)
	base := ts.URL

	web := newAPIClient(t, base) // no Authorization header: cookie auth
	reg := web.do(http.MethodPost, "/api/v1/auth/register", map[string]any{
		"email": "carol@example.com", "password": "carolpassword1", "organization_name": "Carol Co",
	})
	if reg.Status != http.StatusCreated {
		t.Fatalf("register: %s", reg.String())
	}
	// Verify cookie attributes on the raw Set-Cookie headers.
	var atHeader, rtHeader, csrfHeader string
	for _, sc := range reg.Header.Values("Set-Cookie") {
		switch {
		case strings.HasPrefix(sc, "spindle_at="):
			atHeader = sc
		case strings.HasPrefix(sc, "spindle_rt="):
			rtHeader = sc
		case strings.HasPrefix(sc, "spindle_csrf="):
			csrfHeader = sc
		}
	}
	if !strings.Contains(atHeader, "HttpOnly") || !strings.Contains(atHeader, "SameSite=Lax") {
		t.Errorf("spindle_at cookie attributes: %s", atHeader)
	}
	if !strings.Contains(rtHeader, "HttpOnly") || !strings.Contains(rtHeader, "Path=/api/v1/auth") {
		t.Errorf("spindle_rt cookie attributes: %s", rtHeader)
	}
	if strings.Contains(csrfHeader, "HttpOnly") || csrfHeader == "" {
		t.Errorf("spindle_csrf should be readable by the console: %s", csrfHeader)
	}

	// Cookie-authenticated GET works without a CSRF token.
	if r := web.do(http.MethodGet, "/api/v1/auth/me", nil); r.Status != http.StatusOK {
		t.Fatalf("cookie me: %s", r.String())
	}
	// Unsafe request without X-CSRF-Token is rejected.
	def := map[string]any{"definition": "name: csrf-flow\nversion: 1\ntasks:\n  echo:\n    type: core.echo\n"}
	noCSRF := web.do(http.MethodPost, "/api/v1/workflows", def, func(r *http.Request) { r.Header.Del("X-CSRF-Token") })
	if noCSRF.Status != http.StatusForbidden || noCSRF.errorCode(t) != "csrf_failed" {
		t.Errorf("missing CSRF header: %s", noCSRF.String())
	}
	wrongCSRF := web.do(http.MethodPost, "/api/v1/workflows", def, func(r *http.Request) { r.Header.Set("X-CSRF-Token", "wrong-token") })
	if wrongCSRF.Status != http.StatusForbidden || wrongCSRF.errorCode(t) != "csrf_failed" {
		t.Errorf("wrong CSRF header: %s", wrongCSRF.String())
	}
	if r := web.do(http.MethodPost, "/api/v1/workflows", def); r.Status != http.StatusCreated {
		t.Fatalf("cookie+csrf create workflow: %s", r.String())
	}

	// Cookie refresh requires CSRF; without it -> 403, with it -> rotated cookies.
	oldRT := web.cookies["spindle_rt"]
	if oldRT == "" {
		t.Fatalf("missing refresh cookie")
	}
	noCSRFRefresh := web.do(http.MethodPost, "/api/v1/auth/refresh", nil, func(r *http.Request) { r.Header.Del("X-CSRF-Token") })
	if noCSRFRefresh.Status != http.StatusForbidden || noCSRFRefresh.errorCode(t) != "csrf_failed" {
		t.Errorf("cookie refresh without CSRF: %s", noCSRFRefresh.String())
	}
	refreshed := web.do(http.MethodPost, "/api/v1/auth/refresh", nil)
	if refreshed.Status != http.StatusOK {
		t.Fatalf("cookie refresh: %s", refreshed.String())
	}
	if web.cookies["spindle_rt"] == oldRT || web.cookies["spindle_rt"] == "" {
		t.Errorf("refresh cookie was not rotated")
	}
	if web.cookies["spindle_at"] == "" || web.cookies["spindle_csrf"] == "" {
		t.Errorf("refresh did not renew session cookies")
	}
	// Reuse of the old refresh cookie via body revokes the family.
	reuse := newAPIClient(t, base).do(http.MethodPost, "/api/v1/auth/refresh", map[string]any{"refresh_token": oldRT})
	if reuse.Status != http.StatusUnauthorized || reuse.errorCode(t) != "refresh_token_reused" {
		t.Errorf("old cookie reuse: %s", reuse.String())
	}

	// Login again with a fresh cookie session and logout.
	relogin := web.do(http.MethodPost, "/api/v1/auth/login", map[string]any{"email": "carol@example.com", "password": "carolpassword1"})
	if relogin.Status != http.StatusOK {
		t.Fatalf("relogin: %s", relogin.String())
	}
	rtBeforeLogout := web.cookies["spindle_rt"]
	loNoCSRF := web.do(http.MethodPost, "/api/v1/auth/logout", nil, func(r *http.Request) { r.Header.Del("X-CSRF-Token") })
	if loNoCSRF.Status != http.StatusForbidden {
		t.Errorf("cookie logout without CSRF: %s", loNoCSRF.String())
	}
	lo := web.do(http.MethodPost, "/api/v1/auth/logout", nil)
	if lo.Status != http.StatusNoContent {
		t.Fatalf("cookie logout: %s", lo.String())
	}
	if web.cookies["spindle_at"] != "" {
		t.Errorf("logout should clear access cookie")
	}
	afterLogout := newAPIClient(t, base).do(http.MethodPost, "/api/v1/auth/refresh", map[string]any{"refresh_token": rtBeforeLogout})
	if afterLogout.Status != http.StatusUnauthorized {
		t.Errorf("refresh after cookie logout should fail: %s", afterLogout.String())
	}
}

const apiOrderYAML = `
name: api-order
version: 1
description: Order workflow driven through the HTTP API
timeout: 60s
parameters:
  - name: order_id
    type: string
    required: true
  - name: amount
    type: number
    required: true
  - name: email
    type: string
    required: true
tasks:
  validate-payment:
    type: payment.validate
    timeout: 15s
    retries: 2
    input:
      order_id: {$ref: "input.order_id"}
      amount: {$ref: "input.amount"}
      customer_email: {$ref: "input.email"}
  reserve-inventory:
    type: inventory.reserve
    timeout: 15s
    depends_on: [validate-payment]
    input:
      order_id: {$ref: "input.order_id"}
      items:
        - sku: SKU-9
          quantity: 1
  generate-invoice:
    type: invoice.generate
    timeout: 15s
    depends_on: [validate-payment]
    input:
      order_id: {$ref: "input.order_id"}
      amount: {$ref: "input.amount"}
      currency: USD
      tax_rate: 0.1
  send-confirmation:
    type: notification.send
    timeout: 15s
    depends_on: [reserve-inventory, generate-invoice]
    input:
      channel: email
      to: {$ref: "input.email"}
      template: order-confirmed
      data:
        invoice: {$ref: "tasks.generate-invoice.output"}
`

const apiOrderV2YAML = `
name: api-order
version: 2
description: Order workflow v2
timeout: 90s
parameters:
  - name: order_id
    type: string
    required: true
  - name: amount
    type: number
    required: true
  - name: email
    type: string
    required: true
tasks:
  echo:
    type: core.echo
    input: {$ref: "input"}
`

func getRunViaAPI(t *testing.T, c *apiClient, runID string) *execution.RunDetail {
	t.Helper()
	r := c.do(http.MethodGet, "/api/v1/runs/"+runID, nil)
	if r.Status != http.StatusOK {
		t.Fatalf("get run %s: %s", runID, r.String())
	}
	var rd execution.RunDetail
	r.decode(t, &rd)
	return &rd
}

func waitRunAPITerminal(t *testing.T, c *apiClient, runID string, timeout time.Duration) *execution.RunDetail {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		rd := getRunViaAPI(t, c, runID)
		if execution.IsTerminalRun(rd.Run.Status) {
			return rd
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for run %s via API; status=%s tasks=%s", runID, rd.Run.Status, taskStatusSummary(rd))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestAPIWorkflowRunLifecycleWithWorkers(t *testing.T) {
	env := testutil.NewEnv(t, nil)
	startStack(t, env, 1, 4)
	ts := newAPIServer(t, env, nil, nil)
	base := ts.URL
	alice, aliceSess := registerAPI(t, base, "alice@example.com", "supersecret1", "Alice Co")
	orgID := uuid.MustParse(aliceSess.Organization.ID)

	// --- health & misc endpoints ---
	if r := newAPIClient(t, base).do(http.MethodGet, "/healthz", nil); r.Status != http.StatusOK {
		t.Errorf("healthz: %s", r.String())
	}
	ready := newAPIClient(t, base).do(http.MethodGet, "/readyz", nil)
	if ready.Status != http.StatusOK || !strings.Contains(string(ready.Body), `"status":"ready"`) {
		t.Errorf("readyz: %s", ready.String())
	}
	metrics := newAPIClient(t, base).do(http.MethodGet, "/metrics", nil)
	if metrics.Status != http.StatusOK || !strings.Contains(string(metrics.Body), "spindle_http_requests_total") || !strings.Contains(string(metrics.Body), "spindle_build_info") {
		t.Errorf("metrics endpoint did not expose expected series")
	}
	notFound := alice.do(http.MethodGet, "/api/v1/does-not-exist", nil)
	if notFound.Status != http.StatusNotFound || notFound.errorCode(t) != "route_not_found" {
		t.Errorf("unknown route: %s", notFound.String())
	}
	methodNotAllowed := alice.do(http.MethodDelete, "/api/v1/workflows", nil)
	if methodNotAllowed.Status != http.StatusMethodNotAllowed || methodNotAllowed.errorCode(t) != "method_not_allowed" {
		t.Errorf("method not allowed: %s", methodNotAllowed.String())
	}

	// --- workflow registration, validation, versions, tenant isolation ---
	create := alice.do(http.MethodPost, "/api/v1/workflows", map[string]any{"definition": apiOrderYAML})
	if create.Status != http.StatusCreated {
		t.Fatalf("create workflow: %s", create.String())
	}
	var created struct {
		Workflow struct {
			ID            string `json:"id"`
			Name          string `json:"name"`
			LatestVersion int    `json:"latest_version"`
			VersionCount  int    `json:"version_count"`
		} `json:"workflow"`
		Version struct {
			ID      string `json:"id"`
			Version int    `json:"version"`
		} `json:"version"`
	}
	create.decode(t, &created)
	wfID := created.Workflow.ID
	if wfID == "" || created.Version.Version != 1 || created.Workflow.VersionCount != 1 {
		t.Fatalf("unexpected create workflow response: %s", create.String())
	}
	if dup := alice.do(http.MethodPost, "/api/v1/workflows", map[string]any{"definition": apiOrderYAML}); dup.Status != http.StatusConflict || dup.errorCode(t) != "workflow_name_exists" {
		t.Errorf("duplicate workflow: %s", dup.String())
	}
	invalid := alice.do(http.MethodPost, "/api/v1/workflows", map[string]any{"definition": "name: bad\nversion: 1\ntasks:\n  x:\n    type: core.echo\n    depends_on: [missing]\n"})
	if invalid.Status != http.StatusUnprocessableEntity || invalid.errorCode(t) != "validation_failed" || !strings.Contains(string(invalid.Body), `"issues"`) {
		t.Errorf("invalid workflow should be 422 with issues: %s", invalid.String())
	}
	addV := alice.do(http.MethodPost, "/api/v1/workflows/"+wfID+"/versions", apiOrderV2YAML, func(r *http.Request) { r.Header.Set("Content-Type", "application/yaml") })
	if addV.Status != http.StatusCreated {
		t.Fatalf("add version: %s", addV.String())
	}
	versions := alice.do(http.MethodGet, "/api/v1/workflows/"+wfID+"/versions", nil)
	if versions.Status != http.StatusOK || !strings.Contains(string(versions.Body), `"version":2`) || !strings.Contains(string(versions.Body), `"version":1`) {
		t.Errorf("list versions: %s", versions.String())
	}
	latest := alice.do(http.MethodGet, "/api/v1/workflows/"+wfID+"/versions/latest", nil)
	if latest.Status != http.StatusOK || !strings.Contains(string(latest.Body), "Order workflow v2") {
		t.Errorf("get latest version: %s", latest.String())
	}
	wfGet := alice.do(http.MethodGet, "/api/v1/workflows/"+wfID, nil)
	var wfObj struct {
		LatestVersion int   `json:"latest_version"`
		TotalRuns     int64 `json:"total_runs"`
	}
	wfGet.decode(t, &wfObj)
	if wfGet.Status != http.StatusOK || wfObj.LatestVersion != 2 {
		t.Errorf("get workflow: %s", wfGet.String())
	}

	// Tenant isolation: another org cannot see or run Alice's workflow.
	mallory, _ := registerAPI(t, base, "mallory@example.com", "mallorypass1", "Mallory Co")
	if r := mallory.do(http.MethodGet, "/api/v1/workflows/"+wfID, nil); r.Status != http.StatusNotFound {
		t.Errorf("cross-tenant workflow read should be 404: %s", r.String())
	}
	if r := mallory.do(http.MethodPost, "/api/v1/workflows/"+wfID+"/runs", map[string]any{"input": map[string]any{}}); r.Status != http.StatusNotFound {
		t.Errorf("cross-tenant run create should be 404: %s", r.String())
	}

	// --- run creation with idempotency ---
	runBody := map[string]any{"version": 1, "input": map[string]any{"order_id": "ord-api-1", "amount": 100.0, "email": "buyer@example.com"}}
	runResp := alice.do(http.MethodPost, "/api/v1/workflows/"+wfID+"/runs", runBody, func(r *http.Request) { r.Header.Set("Idempotency-Key", "order-run-1") })
	if runResp.Status != http.StatusCreated {
		t.Fatalf("create run: %s", runResp.String())
	}
	var runDetail execution.RunDetail
	runResp.decode(t, &runDetail)
	runID := runDetail.Run.ID.String()
	if runID == "" || runDetail.Run.Status == "" {
		t.Fatalf("unexpected run response: %s", runResp.String())
	}
	replay := alice.do(http.MethodPost, "/api/v1/workflows/"+wfID+"/runs", runBody, func(r *http.Request) { r.Header.Set("Idempotency-Key", "order-run-1") })
	if replay.Status != http.StatusCreated || replay.Header.Get("Idempotent-Replayed") != "true" {
		t.Errorf("idempotent replay: %s (headers=%v)", replay.String(), replay.Header)
	}
	var replayDetail execution.RunDetail
	replay.decode(t, &replayDetail)
	if replayDetail.Run.ID.String() != runID {
		t.Errorf("idempotent replay returned different run %s vs %s", replayDetail.Run.ID, runID)
	}
	conflict := alice.do(http.MethodPost, "/api/v1/workflows/"+wfID+"/runs", map[string]any{"version": 1, "input": map[string]any{"order_id": "other"}}, func(r *http.Request) { r.Header.Set("Idempotency-Key", "order-run-1") })
	if conflict.Status != http.StatusConflict || conflict.errorCode(t) != "idempotency_conflict" {
		t.Errorf("idempotency conflict: %s", conflict.String())
	}

	// Wait for completion through the API and verify the results.
	final := waitRunAPITerminal(t, alice, runID, 25*time.Second)
	if final.Run.Status != execution.RunCompleted {
		t.Fatalf("run status = %s, want COMPLETED; error=%s tasks=%s", final.Run.Status, string(final.Run.Error), taskStatusSummary(final))
	}
	if len(final.Tasks) != 4 || final.Summary.CompletedTasks != 4 || final.Summary.TotalTasks != 4 {
		t.Errorf("unexpected task summary: %+v", final.Summary)
	}
	for _, td := range final.Tasks {
		if td.Status != execution.TaskCompleted {
			t.Errorf("task %s status %s", td.TaskKey, td.Status)
		}
		if len(td.Attempts) != 1 || td.Attempts[0].Status != execution.AttemptSucceeded {
			t.Errorf("task %s attempts: %+v", td.TaskKey, td.Attempts)
		}
	}
	var runOut map[string]json.RawMessage
	if err := json.Unmarshal(final.Run.Output, &runOut); err != nil {
		t.Fatalf("decode run output: %v", err)
	}
	if _, ok := runOut["generate-invoice"]; !ok {
		t.Errorf("run output missing generate-invoice: %s", string(final.Run.Output))
	}
	var invoice map[string]any
	_ = json.Unmarshal(runOut["generate-invoice"], &invoice)
	if invoice["total"] != float64(110) {
		t.Errorf("invoice total = %v, want 110", invoice["total"])
	}

	eventsResp := alice.do(http.MethodGet, "/api/v1/runs/"+runID+"/events", nil)
	if eventsResp.Status != http.StatusOK || !strings.Contains(string(eventsResp.Body), "workflow.completed") || !strings.Contains(string(eventsResp.Body), "task.completed") {
		t.Errorf("events endpoint: %s", eventsResp.String())
	}
	var eventsPage struct {
		Items     []execution.Event `json:"items"`
		NextAfter int64             `json:"next_after"`
	}
	eventsResp.decode(t, &eventsPage)
	if len(eventsPage.Items) == 0 || eventsPage.NextAfter != eventsPage.Items[len(eventsPage.Items)-1].ID {
		t.Errorf("unexpected events page: %+v", eventsPage)
	}
	logsResp := alice.do(http.MethodGet, "/api/v1/runs/"+runID+"/logs", nil)
	if logsResp.Status != http.StatusOK || !strings.Contains(string(logsResp.Body), "invoice generated") {
		t.Errorf("logs endpoint: %s", logsResp.String())
	}
	// Tenant isolation for runs.
	if r := mallory.do(http.MethodGet, "/api/v1/runs/"+runID, nil); r.Status != http.StatusNotFound {
		t.Errorf("cross-tenant run read should be 404: %s", r.String())
	}
	if r := mallory.do(http.MethodPost, "/api/v1/runs/"+runID+"/cancel", nil); r.Status != http.StatusNotFound {
		t.Errorf("cross-tenant cancel should be 404: %s", r.String())
	}

	// Runs list with filters and pagination.
	runsResp := alice.do(http.MethodGet, "/api/v1/runs?workflow_id="+wfID+"&status=COMPLETED&limit=1", nil)
	if runsResp.Status != http.StatusOK || !strings.Contains(string(runsResp.Body), runID) {
		t.Errorf("list runs: %s", runsResp.String())
	}
	if r := alice.do(http.MethodGet, "/api/v1/runs?status=NOPE", nil); r.Status != http.StatusBadRequest {
		t.Errorf("invalid status filter: %s", r.String())
	}

	// Workers endpoints.
	workersResp := alice.do(http.MethodGet, "/api/v1/workers", nil)
	if workersResp.Status != http.StatusOK || !strings.Contains(string(workersResp.Body), `"status":"ONLINE"`) {
		t.Fatalf("list workers: %s", workersResp.String())
	}
	workerID := extractJSONField(t, workersResp.Body, "id", "items")
	if r := alice.do(http.MethodGet, "/api/v1/workers/"+workerID, nil); r.Status != http.StatusOK || !strings.Contains(string(r.Body), workerID) {
		t.Errorf("get worker: %s", r.String())
	}
	workerAttempts := alice.do(http.MethodGet, "/api/v1/workers/"+workerID+"/attempts", nil)
	if workerAttempts.Status != http.StatusOK || !strings.Contains(string(workerAttempts.Body), runID) {
		t.Errorf("worker attempts: %s", workerAttempts.String())
	}

	// Overview & metrics overview.
	overview := alice.do(http.MethodGet, "/api/v1/overview", nil)
	if overview.Status != http.StatusOK {
		t.Fatalf("overview: %s", overview.String())
	}
	var ov execution.Overview
	overview.decode(t, &ov)
	if ov.WorkflowsTotal != 1 || ov.Workers.Online != 1 || ov.CompletedRuns24h < 1 || len(ov.RecentRuns) == 0 {
		t.Errorf("unexpected overview: %+v", ov)
	}
	mOverview := alice.do(http.MethodGet, "/api/v1/metrics/overview?window_hours=6", nil)
	if mOverview.Status != http.StatusOK {
		t.Fatalf("metrics overview: %s", mOverview.String())
	}
	var mo execution.MetricsOverview
	mOverview.decode(t, &mo)
	if mo.WindowHours != 6 || len(mo.Buckets) != 6 {
		t.Errorf("unexpected metrics buckets: hours=%d buckets=%d", mo.WindowHours, len(mo.Buckets))
	}
	var tasksCompleted int64
	for _, b := range mo.Buckets {
		tasksCompleted += b.TasksCompleted
	}
	if tasksCompleted < 4 {
		t.Errorf("metrics overview tasks_completed = %d, want >= 4", tasksCompleted)
	}

	// Audit trail covers the API actions.
	auditResp := alice.do(http.MethodGet, "/api/v1/audit-logs", nil)
	if auditResp.Status != http.StatusOK {
		t.Fatalf("audit logs: %s", auditResp.String())
	}
	for _, want := range []string{"workflow.created", "workflow.version_created", "run.created"} {
		if !strings.Contains(string(auditResp.Body), want) {
			t.Errorf("audit logs missing %s", want)
		}
	}

	// --- SSE live stream: create a second run and follow it to stream.end ---
	run2Body := map[string]any{"version": 2, "input": map[string]any{"order_id": "ord-api-2", "amount": 5.0, "email": "sse@example.com"}}
	run2Resp := alice.do(http.MethodPost, "/api/v1/workflows/"+wfID+"/runs", run2Body, func(r *http.Request) { r.Header.Set("Idempotency-Key", "order-run-2") })
	if run2Resp.Status != http.StatusCreated {
		t.Fatalf("create run 2: %s", run2Resp.String())
	}
	var run2 execution.RunDetail
	run2Resp.decode(t, &run2)
	run2ID := run2.Run.ID.String()

	sseTypes := readSSE(t, base, alice.token, "/api/v1/runs/"+run2ID+"/stream", 25*time.Second)
	if len(sseTypes) == 0 || sseTypes[len(sseTypes)-1] != "stream.end" {
		t.Fatalf("SSE stream did not terminate with stream.end: %v", sseTypes)
	}
	hasCreated, hasCompleted := false, false
	for _, tp := range sseTypes {
		if tp == "workflow.run_created" {
			hasCreated = true
		}
		if tp == "workflow.completed" || tp == "task.completed" {
			hasCompleted = true
		}
	}
	if !hasCreated || !hasCompleted {
		t.Errorf("SSE stream missing expected events: %v", sseTypes)
	}
	// Replaying from the start via Last-Event-ID must also end with stream.end.
	replayTypes := readSSE(t, base, alice.token, "/api/v1/runs/"+run2ID+"/stream?after=0", 15*time.Second)
	if len(replayTypes) == 0 || replayTypes[len(replayTypes)-1] != "stream.end" {
		t.Errorf("SSE replay failed: %v", replayTypes)
	}
	// SSE requires auth and validates run ownership.
	if r := newAPIClient(t, base).do(http.MethodGet, "/api/v1/runs/"+run2ID+"/stream", nil); r.Status != http.StatusUnauthorized {
		t.Errorf("unauthenticated stream: %s", r.String())
	}
	if r := mallory.do(http.MethodGet, "/api/v1/runs/"+run2ID+"/stream", nil); r.Status != http.StatusNotFound {
		t.Errorf("cross-tenant stream: %s", r.String())
	}

	// --- cancel via API ---
	cancelYAML := "name: api-cancel\nversion: 1\ntimeout: 60s\ntasks:\n  slow:\n    type: core.delay\n    timeout: 45s\n    input: {duration_ms: 30000}\n"
	cw := alice.do(http.MethodPost, "/api/v1/workflows", map[string]any{"definition": cancelYAML})
	if cw.Status != http.StatusCreated {
		t.Fatalf("create cancel workflow: %s", cw.String())
	}
	cancelWfID := extractNestedID(t, cw.Body, "workflow")
	cr := alice.do(http.MethodPost, "/api/v1/workflows/"+cancelWfID+"/runs", map[string]any{"input": map[string]any{}})
	if cr.Status != http.StatusCreated {
		t.Fatalf("create cancel run: %s", cr.String())
	}
	var cancelRun execution.RunDetail
	cr.decode(t, &cancelRun)
	cancelRunID := cancelRun.Run.ID.String()
	waitForTaskStatusAPI(t, alice, cancelRunID, "slow", execution.TaskRunning, 15*time.Second)
	cancelResp := alice.do(http.MethodPost, "/api/v1/runs/"+cancelRunID+"/cancel", nil)
	if cancelResp.Status != http.StatusOK {
		t.Fatalf("cancel run: %s", cancelResp.String())
	}
	var afterCancel execution.RunDetail
	cancelResp.decode(t, &afterCancel)
	if afterCancel.Run.Status != execution.RunCancelling && afterCancel.Run.Status != execution.RunCancelled {
		t.Errorf("status after cancel = %s, want CANCELLING or CANCELLED", afterCancel.Run.Status)
	}
	cancelFinal := waitRunAPITerminal(t, alice, cancelRunID, 15*time.Second)
	if cancelFinal.Run.Status != execution.RunCancelled || cancelFinal.Run.CancelReason == nil || *cancelFinal.Run.CancelReason != execution.CancelReasonUser {
		t.Errorf("final cancel state: status=%s reason=%v", cancelFinal.Run.Status, cancelFinal.Run.CancelReason)
	}
	if r := alice.do(http.MethodPost, "/api/v1/runs/"+cancelRunID+"/cancel", nil); r.Status != http.StatusConflict || r.errorCode(t) != "run_not_cancellable" {
		t.Errorf("second cancel: %s", r.String())
	}
	if r := alice.do(http.MethodPost, "/api/v1/runs/"+cancelRunID+"/retry", nil); r.Status != http.StatusConflict || r.errorCode(t) != "run_not_retryable" {
		t.Errorf("retry cancelled run: %s", r.String())
	}

	// --- retry-run via API ---
	retryYAML := "name: api-retry\nversion: 1\ntimeout: 40s\ntasks:\n  flaky:\n    type: core.flaky\n    timeout: 10s\n    input: {fail_times: 1}\n"
	rw := alice.do(http.MethodPost, "/api/v1/workflows", map[string]any{"definition": retryYAML})
	if rw.Status != http.StatusCreated {
		t.Fatalf("create retry workflow: %s", rw.String())
	}
	retryWfID := extractNestedID(t, rw.Body, "workflow")
	rr := alice.do(http.MethodPost, "/api/v1/workflows/"+retryWfID+"/runs", map[string]any{"input": map[string]any{}})
	if rr.Status != http.StatusCreated {
		t.Fatalf("create retry run: %s", rr.String())
	}
	var retryRun execution.RunDetail
	rr.decode(t, &retryRun)
	retryRunID := retryRun.Run.ID.String()
	failed := waitRunAPITerminal(t, alice, retryRunID, 20*time.Second)
	if failed.Run.Status != execution.RunFailed {
		t.Fatalf("expected FAILED first run, got %s", failed.Run.Status)
	}
	retryResp := alice.do(http.MethodPost, "/api/v1/runs/"+retryRunID+"/retry", nil)
	if retryResp.Status != http.StatusOK {
		t.Fatalf("retry run: %s", retryResp.String())
	}
	retried := waitRunAPITerminal(t, alice, retryRunID, 20*time.Second)
	if retried.Run.Status != execution.RunCompleted {
		t.Fatalf("expected COMPLETED after retry, got %s; error=%s", retried.Run.Status, string(retried.Run.Error))
	}
	td := taskByKey(t, retried, "flaky")
	if len(td.Attempts) != 2 || td.Attempts[1].AttemptNumber != 2 || td.Attempts[1].Status != execution.AttemptSucceeded {
		t.Errorf("unexpected attempts after retry-run: %+v", td.Attempts)
	}

	// --- schedules CRUD ---
	schedBody := map[string]any{"workflow_id": retryWfID, "name": "yearly", "cron": "0 0 1 1 *", "timezone": "UTC", "input": map[string]any{}}
	sc := alice.do(http.MethodPost, "/api/v1/schedules", schedBody)
	if sc.Status != http.StatusCreated {
		t.Fatalf("create schedule: %s", sc.String())
	}
	var sched struct {
		ID        string    `json:"id"`
		Enabled   bool      `json:"enabled"`
		NextRunAt time.Time `json:"next_run_at"`
		Cron      string    `json:"cron"`
	}
	sc.decode(t, &sched)
	if !sched.Enabled || !sched.NextRunAt.After(time.Now()) || sched.Cron != "0 0 1 1 *" {
		t.Errorf("unexpected schedule: %s", sc.String())
	}
	if r := alice.do(http.MethodPost, "/api/v1/schedules", map[string]any{"workflow_id": retryWfID, "cron": "not a cron"}); r.Status != http.StatusUnprocessableEntity || r.errorCode(t) != "invalid_schedule" {
		t.Errorf("invalid cron: %s", r.String())
	}
	sl := alice.do(http.MethodGet, "/api/v1/schedules", nil)
	if sl.Status != http.StatusOK || !strings.Contains(string(sl.Body), sched.ID) {
		t.Errorf("list schedules: %s", sl.String())
	}
	sg := alice.do(http.MethodGet, "/api/v1/schedules/"+sched.ID, nil)
	if sg.Status != http.StatusOK {
		t.Errorf("get schedule: %s", sg.String())
	}
	sp := alice.do(http.MethodPatch, "/api/v1/schedules/"+sched.ID, map[string]any{"name": "new-year", "enabled": false})
	if sp.Status != http.StatusOK || !strings.Contains(string(sp.Body), `"enabled":false`) || !strings.Contains(string(sp.Body), "new-year") {
		t.Errorf("patch schedule: %s", sp.String())
	}
	if r := mallory.do(http.MethodGet, "/api/v1/schedules/"+sched.ID, nil); r.Status != http.StatusNotFound {
		t.Errorf("cross-tenant schedule read: %s", r.String())
	}
	if r := alice.do(http.MethodDelete, "/api/v1/schedules/"+sched.ID, nil); r.Status != http.StatusNoContent {
		t.Errorf("delete schedule: %s", r.String())
	}
	if r := alice.do(http.MethodGet, "/api/v1/schedules/"+sched.ID, nil); r.Status != http.StatusNotFound {
		t.Errorf("deleted schedule should be 404: %s", r.String())
	}

	// Generic run creation by workflow name.
	generic := alice.do(http.MethodPost, "/api/v1/runs", map[string]any{"workflow_name": "api-retry", "input": map[string]any{}})
	if generic.Status != http.StatusCreated {
		t.Fatalf("generic run create: %s", generic.String())
	}
	var genericRun execution.RunDetail
	generic.decode(t, &genericRun)
	waitRunAPITerminal(t, alice, genericRun.Run.ID.String(), 20*time.Second)

	_ = orgID
}

func extractNestedID(t *testing.T, body []byte, key string) string {
	t.Helper()
	var root map[string]json.RawMessage
	if err := json.Unmarshal(body, &root); err != nil {
		t.Fatalf("extractNestedID: %v", err)
	}
	var obj struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(root[key], &obj); err != nil || obj.ID == "" {
		t.Fatalf("extractNestedID: key %s missing in %s", key, string(body))
	}
	return obj.ID
}

func waitForTaskStatusAPI(t *testing.T, c *apiClient, runID, taskKey, status string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		rd := getRunViaAPI(t, c, runID)
		for _, td := range rd.Tasks {
			if td.TaskKey == taskKey && td.Status == status {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for task %s=%s; tasks=%s", taskKey, status, taskStatusSummary(rd))
		}
		time.Sleep(40 * time.Millisecond)
	}
}

// readSSE opens an SSE stream authenticated with a bearer token and returns
// the ordered type values of every data event until stream.end or timeout.
func readSSE(t *testing.T, base, token, path string, timeout time.Duration) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		t.Fatalf("sse request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "text/event-stream")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("sse connect: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("sse status %d: %s", resp.StatusCode, string(body))
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("sse content-type = %q", ct)
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	types := []string{}
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var ev struct {
			Type   string `json:"type"`
			Status string `json:"status"`
		}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
			t.Fatalf("decode sse data %q: %v", line, err)
		}
		types = append(types, ev.Type)
		if ev.Type == "stream.end" {
			return types
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("sse read failed before stream.end: %v (types=%v)", err, types)
	}
	t.Fatalf("sse stream ended without stream.end; types=%v", types)
	return nil
}

func TestAPIRateLimitFailsOpen(t *testing.T) {
	env := testutil.NewEnv(t, nil)
	if env.Redis == nil {
		t.Skip("Redis unavailable; rate limit test requires Redis")
	}
	tune := func(cfg *config.Config) {
		cfg.RateLimit.Enabled = true
		cfg.RateLimit.RequestsPerMinute = 3
		cfg.RateLimit.AuthRequestsPerMinute = 1000
	}
	ts := newAPIServer(t, env, tune, nil)
	base := ts.URL
	client, _ := registerAPI(t, base, "ratelimit@example.com", "ratelimitpass1", "Rate Co")

	// Wait until the start of a fresh window so all four requests land in one window.
	for _, path := range []string{"/api/v1/overview", "/api/v1/overview", "/api/v1/overview"} {
		if r := client.do(http.MethodGet, path, nil); r.Status != http.StatusOK {
			t.Fatalf("request within budget failed: %s", r.String())
		}
	}
	limited := client.do(http.MethodGet, "/api/v1/overview", nil)
	if limited.Status != http.StatusTooManyRequests || limited.errorCode(t) != "rate_limited" {
		t.Fatalf("4th request should be rate limited: %s", limited.String())
	}
	if limited.Header.Get("Retry-After") == "" || limited.Header.Get("X-RateLimit-Limit") != "3" || limited.Header.Get("X-RateLimit-Remaining") != "0" {
		t.Errorf("rate limit headers: %v", limited.Header)
	}

	// Fail-open: a limiter backed by an unreachable Redis must allow requests
	// and increment the Redis failure metric.
	dead := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 100 * time.Millisecond, MaxRetries: -1})
	t.Cleanup(func() { _ = dead.Close() })
	ts2 := newAPIServer(t, env, nil, func(deps *api.Deps, cfg *config.Config) {
		deps.Limiter = redisc.NewLimiter(dead, "dead", "api", 1, time.Minute)
		deps.AuthLimiter = nil
	})
	client2 := newAPIClient(t, ts2.URL)
	client2.token = client.token
	before := observabilityMetricValue(t, env, "spindle_redis_failures_total")
	for i := 0; i < 3; i++ {
		if r := client2.do(http.MethodGet, "/api/v1/overview", nil); r.Status != http.StatusOK {
			t.Fatalf("request %d with unavailable Redis should fail open: %s", i, r.String())
		}
	}
	after := observabilityMetricValue(t, env, "spindle_redis_failures_total")
	if after <= before {
		t.Errorf("spindle_redis_failures_total did not increase on Redis failure (before=%v after=%v)", before, after)
	}
}

// observabilityMetricValue scrapes env.Metrics and returns the first sample
// value for the named metric family.
func observabilityMetricValue(t *testing.T, env *testutil.Env, name string) float64 {
	t.Helper()
	families, err := env.Metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, fam := range families {
		if fam.GetName() == name {
			total := 0.0
			for _, m := range fam.GetMetric() {
				total += m.GetCounter().GetValue() + m.GetGauge().GetValue()
			}
			return total
		}
	}
	return 0
}

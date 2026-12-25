package api

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/spindle-workflow/spindle/internal/audit"
	"github.com/spindle-workflow/spindle/internal/config"
	"github.com/spindle-workflow/spindle/internal/execution"
	"github.com/spindle-workflow/spindle/internal/identity"
	"github.com/spindle-workflow/spindle/internal/platform/natsbus"
	"github.com/spindle-workflow/spindle/internal/platform/observability"
	redisc "github.com/spindle-workflow/spindle/internal/platform/redis"
	"github.com/spindle-workflow/spindle/internal/platform/security"
	"github.com/spindle-workflow/spindle/internal/workflows"
)

// Deps are the collaborators an API server needs. Only Config, Pool, Tokens,
// Identity and Engine are mandatory.
type Deps struct {
	Config      *config.Config
	Pool        *pgxpool.Pool
	Tokens      *security.TokenManager
	Identity    *identity.Service
	Workflows   *workflows.Service
	Engine      *execution.Engine
	Audit       *audit.Writer
	Limiter     *redisc.Limiter
	AuthLimiter *redisc.Limiter
	Bus         *natsbus.Bus
	Logger      *slog.Logger
	Metrics     *observability.Metrics
	Version     string
}

// Server is the HTTP control plane.
type Server struct {
	cfg       *config.Config
	pool      *pgxpool.Pool
	tokens    *security.TokenManager
	identity  *identity.Service
	workflows *workflows.Service
	engine    *execution.Engine
	audit     *audit.Writer
	limiter   *redisc.Limiter
	authRL    *redisc.Limiter
	bus       *natsbus.Bus
	logger    *slog.Logger
	metrics   *observability.Metrics
	version   string
	handler   http.Handler
}

// NewServer builds the API server and its route table.
func NewServer(d Deps) *Server {
	logger := d.Logger
	if logger == nil {
		logger = slog.Default()
	}
	s := &Server{
		cfg: d.Config, pool: d.Pool, tokens: d.Tokens, identity: d.Identity,
		workflows: d.Workflows, engine: d.Engine, audit: d.Audit,
		limiter: d.Limiter, authRL: d.AuthLimiter, bus: d.Bus, logger: logger,
		metrics: d.Metrics, version: d.Version,
	}
	s.handler = s.routes()
	return s
}

// Handler returns the root HTTP handler.
func (s *Server) Handler() http.Handler { return s.handler }

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.handler.ServeHTTP(w, r) }

func (s *Server) routes() http.Handler {
	r := chi.NewRouter()
	r.Use(s.recoverer)
	r.Use(s.requestIDMiddleware)
	r.Use(s.observe)
	r.Use(s.cors)

	r.Get("/healthz", s.handleHealthz)
	r.Get("/readyz", s.handleReadyz)
	r.Get("/metrics", s.handleMetrics)

	r.Route("/api/v1", func(r chi.Router) {
		r.Use(s.bodyLimit)

		r.Group(func(r chi.Router) {
			r.Use(s.rateLimit(s.authRL, "auth"))
			r.Post("/auth/register", s.handleRegister)
			r.Post("/auth/login", s.handleLogin)
			r.Post("/auth/refresh", s.handleRefresh)
			r.Post("/auth/logout", s.handleLogout)
		})

		r.Group(func(r chi.Router) {
			r.Use(s.rateLimit(s.limiter, "api"))
			r.Use(s.requireAuth)

			r.Get("/auth/me", s.handleMe)
			r.Get("/organizations", s.handleListOrganizations)
			r.Post("/organizations", s.handleCreateOrganization)
			r.Post("/auth/switch-org", s.handleSwitchOrg)

			r.Get("/overview", s.handleOverview)
			r.Get("/metrics/overview", s.handleMetricsOverview)

			r.Get("/workflows", s.handleListWorkflows)
			r.Get("/workflows/{workflowID}", s.handleGetWorkflow)
			r.Get("/workflows/{workflowID}/versions", s.handleListVersions)
			r.Get("/workflows/{workflowID}/versions/{version}", s.handleGetVersion)

			r.Get("/runs", s.handleListRuns)
			r.Get("/runs/{runID}", s.handleGetRun)
			r.Get("/runs/{runID}/events", s.handleListEvents)
			r.Get("/runs/{runID}/logs", s.handleListLogs)
			r.Get("/runs/{runID}/stream", s.handleStreamRun)

			r.Get("/workers", s.handleListWorkers)
			r.Get("/workers/{workerID}", s.handleGetWorker)
			r.Get("/workers/{workerID}/attempts", s.handleListWorkerAttempts)

			r.Get("/schedules", s.handleListSchedules)
			r.Get("/schedules/{scheduleID}", s.handleGetSchedule)

			r.With(requireRole("admin")).Get("/audit-logs", s.handleListAuditLogs)

			// Creating or changing state requires the developer role. POST
			// routes also pass through the idempotency middleware.
			r.Group(func(r chi.Router) {
				r.Use(requireRole("developer"))
				r.Use(s.idempotency)
				r.Post("/workflows", s.handleCreateWorkflow)
				r.Post("/workflows/{workflowID}/versions", s.handleCreateVersion)
				r.Post("/workflows/{workflowID}/runs", s.handleCreateRun)
				r.Post("/runs", s.handleCreateRunGeneric)
				r.Post("/runs/{runID}/cancel", s.handleCancelRun)
				r.Post("/runs/{runID}/retry", s.handleRetryRun)
				r.Post("/schedules", s.handleCreateSchedule)
			})
			r.With(requireRole("developer")).Patch("/schedules/{scheduleID}", s.handleUpdateSchedule)
			r.With(requireRole("developer")).Delete("/schedules/{scheduleID}", s.handleDeleteSchedule)
		})
	})

	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "route_not_found", "the requested endpoint does not exist")
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed for this endpoint")
	})
	return r
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": "spindle-api", "version": s.version})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	checks := map[string]string{"database": "ok", "nats": "ok"}
	ready := true
	if err := s.pool.Ping(ctx); err != nil {
		checks["database"] = "unavailable"
		ready = false
	}
	if s.bus != nil && !s.bus.Connected() {
		checks["nats"] = "unavailable"
		ready = false
	}
	status := http.StatusOK
	if !ready {
		status = http.StatusServiceUnavailable
	}
	state := "ready"
	if !ready {
		state = "not_ready"
	}
	writeJSON(w, status, map[string]any{"status": state, "checks": checks, "version": s.version})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if s.metrics == nil || s.metrics.Registry == nil {
		writeError(w, http.StatusNotFound, "metrics_disabled", "metrics are not enabled on this server")
		return
	}
	promhttp.HandlerFor(s.metrics.Registry, promhttp.HandlerOpts{}).ServeHTTP(w, r)
}

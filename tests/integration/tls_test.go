package integration

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	spindlev1 "github.com/spindle-workflow/spindle/gen/proto/spindle/v1"
	"github.com/spindle-workflow/spindle/internal/config"
	"github.com/spindle-workflow/spindle/internal/execution"
	"github.com/spindle-workflow/spindle/internal/platform/security"
	"github.com/spindle-workflow/spindle/tests/testutil"
)

const tlsWorkerYAML = `
name: tls-worker
version: 1
timeout: 30s
tasks:
  echo:
    type: core.echo
`

// TestWorkerStackTLS runs the real WorkerControl gRPC server, scheduler loops
// and worker runtime over TLS: once with a server certificate only (one-way
// TLS, as in the shipped Kubernetes/Helm manifests) and once with mutual TLS
// requiring a client certificate. Each mode also checks that a client which
// does not satisfy the server's transport requirements cannot register.
func TestWorkerStackTLS(t *testing.T) {
	cases := []struct {
		name   string
		mutual bool
	}{
		{name: "server_tls", mutual: false},
		{name: "mutual_tls", mutual: true},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			certs := testutil.GenerateTestTLSCerts(t)

			serverSec := config.SecurityConfig{
				GRPCInsecure:    false,
				GRPCTLSCertFile: certs.ServerCertFile,
				GRPCTLSKeyFile:  certs.ServerKeyFile,
			}
			if tc.mutual {
				serverSec.GRPCTLSCAFile = certs.CAFile
			}
			serverTLS, err := security.ServerTLSFromConfig(serverSec)
			if err != nil || serverTLS == nil {
				t.Fatalf("build server TLS config: cfg=%v err=%v", serverTLS, err)
			}

			env := testutil.NewEnv(t, nil)
			stack := startStackWith(t, env, 1, 2, serverTLS, func(c *config.Config) {
				c.Security.GRPCInsecure = false
				c.Security.GRPCTLSCAFile = certs.CAFile
				if tc.mutual {
					c.Security.GRPCTLSCertFile = certs.ClientCertFile
					c.Security.GRPCTLSKeyFile = certs.ClientKeyFile
				}
			})

			ctx := context.Background()
			orgID := env.CreateOrg(t, "Acme", 50)
			wf, _, err := env.RegisterWorkflow(t, orgID, tlsWorkerYAML)
			if err != nil {
				t.Fatalf("register workflow: %v", err)
			}
			rd, err := env.Engine.CreateRun(ctx, execution.CreateRunParams{
				OrganizationID: orgID, WorkflowID: wf.ID, Input: json.RawMessage(`{"message":"over tls"}`),
			})
			if err != nil {
				t.Fatalf("CreateRun: %v", err)
			}
			final := waitRunStatus(t, env, orgID, rd.Run.ID, 25*time.Second, func(d *execution.RunDetail) bool {
				return execution.IsTerminalRun(d.Run.Status)
			})
			if final.Run.Status != execution.RunCompleted {
				t.Fatalf("expected COMPLETED, got %s; tasks=%s; error=%s", final.Run.Status, taskStatusSummary(final), string(final.Run.Error))
			}
			td := taskByKey(t, final, "echo")
			if td.Status != execution.TaskCompleted {
				t.Fatalf("echo task status = %s, want COMPLETED", td.Status)
			}
			if !strings.Contains(string(td.Output), "over tls") {
				t.Errorf("echo task output = %s, want the run input echoed back", string(td.Output))
			}
			workersList, err := env.Engine.ListWorkers(ctx)
			if err != nil {
				t.Fatalf("ListWorkers: %v", err)
			}
			if len(workersList) != 1 || workersList[0].Status != "ONLINE" {
				t.Fatalf("expected the TLS-registered worker to be ONLINE, got %+v", workersList)
			}

			// Negative check: a client that cannot complete the required
			// transport handshake must not be able to register.
			if tc.mutual {
				// Trusts the server CA but presents no client certificate.
				noClientCert, err := security.ClientTLSConfig(certs.CAFile, "", "", "127.0.0.1")
				if err != nil {
					t.Fatalf("build client TLS config without certificate: %v", err)
				}
				if err := tlsRegisterAttempt(t, stack.grpcAddr, credentials.NewTLS(noClientCert)); err == nil {
					t.Fatal("registration without a client certificate succeeded against an mTLS server")
				}
			} else {
				if err := tlsRegisterAttempt(t, stack.grpcAddr, insecure.NewCredentials()); err == nil {
					t.Fatal("plaintext registration succeeded against a TLS server")
				}
			}
		})
	}
}

func tlsRegisterAttempt(t *testing.T, addr string, creds credentials.TransportCredentials) error {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return err
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+config.DevWorkerToken)
	_, err = spindlev1.NewWorkerControlClient(conn).RegisterWorker(ctx, &spindlev1.RegisterWorkerRequest{
		Name: "tls-probe", SupportedTaskTypes: []string{"core.echo"}, MaxConcurrency: 1,
	})
	return err
}

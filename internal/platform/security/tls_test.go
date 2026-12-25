package security

import (
	"crypto/tls"
	"os"
	"path/filepath"
	"testing"

	"github.com/spindle-workflow/spindle/internal/config"
)

func TestServerTLSConfigValidation(t *testing.T) {
	dir := t.TempDir()
	badCert := filepath.Join(dir, "bad.crt")
	badKey := filepath.Join(dir, "bad.key")
	if err := os.WriteFile(badCert, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(badKey, []byte("not a private key"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := ServerTLSConfig("", "", ""); err == nil {
		t.Error("missing certificate and key should fail")
	}
	if _, err := ServerTLSConfig(filepath.Join(dir, "missing.crt"), badKey, ""); err == nil {
		t.Error("missing certificate file should fail")
	}
	if _, err := ServerTLSConfig(badCert, badKey, ""); err == nil {
		t.Error("malformed key pair should fail")
	}
}

func TestTLSConfigFromConfigInsecure(t *testing.T) {
	serverCfg, err := ServerTLSFromConfig(config.SecurityConfig{GRPCInsecure: true})
	if err != nil || serverCfg != nil {
		t.Fatalf("ServerTLSFromConfig(insecure) = (%v, %v), want (nil, nil)", serverCfg, err)
	}
	clientCfg, err := ClientTLSFromConfig(config.SecurityConfig{GRPCInsecure: true})
	if err != nil || clientCfg != nil {
		t.Fatalf("ClientTLSFromConfig(insecure) = (%v, %v), want (nil, nil)", clientCfg, err)
	}
	if _, err := ServerTLSFromConfig(config.SecurityConfig{}); err == nil {
		t.Error("secure server config without certificate/key should fail")
	}
	missing := filepath.Join(t.TempDir(), "missing-ca.pem")
	if _, err := ClientTLSFromConfig(config.SecurityConfig{GRPCTLSCAFile: missing}); err == nil {
		t.Error("client config with a missing CA file should fail")
	}
}

func TestClientTLSConfigDefaultsAndInvalidCA(t *testing.T) {
	cfg, err := ClientTLSConfig("", "", "", "spindle-api")
	if err != nil {
		t.Fatalf("ClientTLSConfig with system roots: %v", err)
	}
	if cfg == nil || cfg.ServerName != "spindle-api" {
		t.Fatalf("unexpected client config: %+v", cfg)
	}
	if cfg.MinVersion < tls.VersionTLS12 {
		t.Errorf("MinVersion = %x, want at least TLS 1.2", cfg.MinVersion)
	}
	if cfg.RootCAs != nil {
		t.Error("empty CA file should leave RootCAs nil so the system pool is used")
	}

	dir := t.TempDir()
	garbage := filepath.Join(dir, "garbage-ca.pem")
	if err := os.WriteFile(garbage, []byte("not a pem certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ClientTLSConfig(garbage, "", "", ""); err == nil {
		t.Error("CA file without certificates should fail")
	}
	if _, err := ClientTLSConfig("", filepath.Join(dir, "missing.crt"), filepath.Join(dir, "missing.key"), ""); err == nil {
		t.Error("missing client key pair should fail")
	}
}

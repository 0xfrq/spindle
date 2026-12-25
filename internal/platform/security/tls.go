package security

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"

	"github.com/spindle-workflow/spindle/internal/config"
)

// ServerTLSConfig loads the gRPC server certificate. When clientCAFile is set,
// client certificates signed by that CA are required (mutual TLS).
func ServerTLSConfig(certFile, keyFile, clientCAFile string) (*tls.Config, error) {
	if certFile == "" || keyFile == "" {
		return nil, errors.New("server TLS requires a certificate and key file")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load server key pair: %w", err)
	}
	cfg := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	if clientCAFile != "" {
		pem, err := os.ReadFile(clientCAFile)
		if err != nil {
			return nil, fmt.Errorf("read client CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("client CA file contains no valid certificates")
		}
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return cfg, nil
}

// ClientTLSConfig builds the client TLS configuration used by workers to dial
// the control plane. caFile may be empty to use system roots.
func ClientTLSConfig(caFile, certFile, keyFile, serverName string) (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: serverName}
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("read CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("CA file contains no valid certificates")
		}
		cfg.RootCAs = pool
	}
	if certFile != "" || keyFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("load client key pair: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

// ServerTLSFromConfig builds the server TLS config from SecurityConfig. It
// returns (nil, nil) when insecure gRPC is explicitly enabled.
func ServerTLSFromConfig(c config.SecurityConfig) (*tls.Config, error) {
	if c.GRPCInsecure {
		return nil, nil
	}
	return ServerTLSConfig(c.GRPCTLSCertFile, c.GRPCTLSKeyFile, c.GRPCTLSCAFile)
}

// ClientTLSFromConfig builds the worker client TLS config from SecurityConfig.
// It returns (nil, nil) when insecure gRPC is explicitly enabled.
func ClientTLSFromConfig(c config.SecurityConfig) (*tls.Config, error) {
	if c.GRPCInsecure {
		return nil, nil
	}
	return ClientTLSConfig(c.GRPCTLSCAFile, c.GRPCTLSCertFile, c.GRPCTLSKeyFile, "")
}

//go:build integration

package participant_test

import (
	"net"
	"net/url"
	"strings"
	"testing"

	"github.com/fireflycore/go-transaction/internal/testutil/testconfig"
)

type postgresTestConfig struct {
	Address  string `json:"address"`
	Database string `json:"database"`
	Username string `json:"username"`
	Password string `json:"password"`
	TLS      *struct {
		CACert        string `json:"ca_cert"`
		ClientCert    string `json:"client_cert"`
		ClientCertKey string `json:"client_cert_key"`
	} `json:"tls"`
}

func loadPostgresTestDSN(t *testing.T) string {
	t.Helper()
	var settings struct {
		Postgres *postgresTestConfig `json:"postgres"`
	}
	directory := testconfig.Load(t, &settings)
	cfg := settings.Postgres
	if cfg == nil || cfg.Address == "" || cfg.Database == "" || cfg.Username == "" || cfg.Password == "" {
		t.Skip("PostgreSQL test requires postgres connection settings in test configuration; see test.md")
	}
	host, port, err := net.SplitHostPort(cfg.Address)
	if err != nil {
		if strings.Contains(cfg.Address, ":") && net.ParseIP(cfg.Address) == nil {
			t.Fatal("invalid postgres.address")
		}
		host, port = cfg.Address, "5432"
	}
	target := &url.URL{
		Scheme: "postgres",
		Host:   net.JoinHostPort(host, port),
		Path:   cfg.Database,
		User:   url.UserPassword(cfg.Username, cfg.Password),
	}
	query := target.Query()
	query.Set("sslmode", "disable")
	query.Set("connect_timeout", "10")
	if cfg.TLS != nil {
		query.Set("sslmode", "verify-full")
		query.Set("sslrootcert", testconfig.File(t, directory, "postgres.tls.ca_cert", cfg.TLS.CACert))
		query.Set("sslcert", testconfig.File(t, directory, "postgres.tls.client_cert", cfg.TLS.ClientCert))
		query.Set("sslkey", testconfig.File(t, directory, "postgres.tls.client_cert_key", cfg.TLS.ClientCertKey))
	}
	target.RawQuery = query.Encode()
	return target.String()
}

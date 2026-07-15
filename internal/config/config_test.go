package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

const validYAML = `
postgres:
  dsn: postgres://bridge:secret@localhost:5432/app
  publication: app_events
nats:
  urls: ["nats://localhost:4222"]
  stream: PGCDC
`

func TestLoadValidWithDefaults(t *testing.T) {
	cfg, err := Load(writeConfig(t, validYAML))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Postgres.Slot != "pg_nats_bridge" {
		t.Fatalf("slot default = %q", cfg.Postgres.Slot)
	}
	if !cfg.CreateSlot() || !cfg.VerifyStream() || !cfg.MsgIDDedupe() || !cfg.EmitTrunc() {
		t.Fatal("boolean defaults wrong")
	}
	if cfg.NATS.SubjectPrefix != "pgcdc" || cfg.NATS.PublishWindow != 512 {
		t.Fatalf("nats defaults: %+v", cfg.NATS)
	}
	if cfg.StatusInterval.Std() != 5*time.Second {
		t.Fatalf("status_interval default = %s", cfg.StatusInterval.Std())
	}
}

func TestValidationNamesTheBadKey(t *testing.T) {
	cases := []struct {
		mutate  func(*Config)
		wantKey string
	}{
		{func(c *Config) { c.Postgres.DSN = "" }, "postgres.dsn"},
		{func(c *Config) { c.Postgres.Publication = "" }, "postgres.publication"},
		{func(c *Config) { c.Postgres.Publication = "no;drop" }, "postgres.publication"},
		{func(c *Config) { c.Postgres.Slot = "Bad-Name" }, "postgres.slot"},
		{func(c *Config) { c.NATS.URLs = nil }, "nats.urls"},
		{func(c *Config) { c.NATS.SubjectPrefix = "a.b" }, "nats.subject_prefix"},
		{func(c *Config) { c.NATS.SubjectPrefix = "star*" }, "nats.subject_prefix"},
		{func(c *Config) { c.NATS.PublishWindow = 0 }, "nats.publish_window"},
		{func(c *Config) { c.NATS.Stream = "" }, "nats.stream"},
		{func(c *Config) { c.NATS.TLS.CertFile = "cert.pem" }, "nats.tls"},
		{func(c *Config) { c.StatusInterval = Duration(time.Millisecond) }, "status_interval"},
		{func(c *Config) { c.HTTPAddr = "" }, "http_addr"},
		{func(c *Config) { c.Log.Level = "loud" }, "log.level"},
		{func(c *Config) { c.Log.Format = "xml" }, "log.format"},
	}
	for _, tc := range cases {
		cfg := Defaults()
		cfg.Postgres.DSN = "postgres://x"
		cfg.Postgres.Publication = "pub"
		tc.mutate(&cfg)
		err := cfg.Validate()
		if err == nil {
			t.Errorf("%s: expected validation error", tc.wantKey)
			continue
		}
		if !strings.Contains(err.Error(), tc.wantKey) {
			t.Errorf("error %q does not name key %s", err, tc.wantKey)
		}
	}
}

func TestUnknownKeysRejected(t *testing.T) {
	// The bridge must refuse config options it does not support — in
	// particular anything that would create a publication.
	_, err := Load(writeConfig(t, validYAML+`
create_publication: true
`))
	if err == nil {
		t.Fatal("unknown key create_publication was accepted")
	}
}

func TestEnvOverridesWinOverFile(t *testing.T) {
	cfg := Defaults()
	if err := applyEnvMap(&cfg, map[string]string{
		"PGNB_POSTGRES_DSN":         "postgres://env",
		"PGNB_POSTGRES_PUBLICATION": "env_pub",
		"PGNB_POSTGRES_CREATE_SLOT": "false",
		"PGNB_NATS_URLS":            "nats://a:4222, nats://b:4222",
		"PGNB_NATS_PUBLISH_WINDOW":  "64",
		"PGNB_NATS_MSG_ID_DEDUPE":   "false",
		"PGNB_EMIT_TRUNCATE":        "false",
		"PGNB_STATUS_INTERVAL":      "2s",
		"PGNB_LOG_LEVEL":            "debug",
	}); err != nil {
		t.Fatal(err)
	}
	if cfg.Postgres.DSN != "postgres://env" || cfg.Postgres.Publication != "env_pub" {
		t.Fatalf("postgres overrides: %+v", cfg.Postgres)
	}
	if cfg.CreateSlot() {
		t.Fatal("create_slot override ignored")
	}
	if len(cfg.NATS.URLs) != 2 || cfg.NATS.URLs[1] != "nats://b:4222" {
		t.Fatalf("urls = %v", cfg.NATS.URLs)
	}
	if cfg.NATS.PublishWindow != 64 || cfg.MsgIDDedupe() || cfg.EmitTrunc() {
		t.Fatalf("nats overrides: %+v dedupe=%v trunc=%v", cfg.NATS, cfg.MsgIDDedupe(), cfg.EmitTrunc())
	}
	if cfg.StatusInterval.Std() != 2*time.Second || cfg.Log.Level != "debug" {
		t.Fatalf("interval/level: %s %s", cfg.StatusInterval.Std(), cfg.Log.Level)
	}
}

func TestEnvInvalidValues(t *testing.T) {
	cfg := Defaults()
	err := applyEnvMap(&cfg, map[string]string{"PGNB_NATS_PUBLISH_WINDOW": "lots"})
	if err == nil || !strings.Contains(err.Error(), "PGNB_NATS_PUBLISH_WINDOW") {
		t.Fatalf("err = %v, want error naming PGNB_NATS_PUBLISH_WINDOW", err)
	}
	err = applyEnvMap(&cfg, map[string]string{"PGNB_EMIT_TRUNCATE": "yep"})
	if err == nil || !strings.Contains(err.Error(), "PGNB_EMIT_TRUNCATE") {
		t.Fatalf("err = %v, want error naming PGNB_EMIT_TRUNCATE", err)
	}
}

func applyEnvMap(cfg *Config, env map[string]string) error {
	return applyEnv(cfg, func(k string) string { return env[k] })
}

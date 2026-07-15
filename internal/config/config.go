// Package config loads and validates the bridge configuration from a YAML
// file with environment-variable overrides (env wins).
package config

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Duration is a time.Duration that unmarshals from YAML strings like "5s".
type Duration time.Duration

func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	var s string
	if err := value.Decode(&s); err != nil {
		return err
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", s, err)
	}
	*d = Duration(parsed)
	return nil
}

func (d Duration) Std() time.Duration { return time.Duration(d) }

// Postgres holds the PostgreSQL side of the configuration.
type Postgres struct {
	DSN         string `yaml:"dsn"`
	Slot        string `yaml:"slot"`
	Publication string `yaml:"publication"`
	CreateSlot  *bool  `yaml:"create_slot"`
}

// TLS holds optional TLS material for the NATS connection.
type TLS struct {
	CAFile   string `yaml:"ca_file"`
	CertFile string `yaml:"cert_file"`
	KeyFile  string `yaml:"key_file"`
}

// NATS holds the NATS/JetStream side of the configuration.
type NATS struct {
	URLs          []string `yaml:"urls"`
	Username      string   `yaml:"username"`
	Password      string   `yaml:"password"`
	CredsFile     string   `yaml:"creds_file"`
	NKeySeedFile  string   `yaml:"nkey_seed_file"`
	TLS           TLS      `yaml:"tls"`
	SubjectPrefix string   `yaml:"subject_prefix"`
	Stream        string   `yaml:"stream"`
	CreateStream  bool     `yaml:"create_stream"`
	VerifyStream  *bool    `yaml:"verify_stream"`
	PublishWindow int      `yaml:"publish_window"`
	MsgIDDedupe   *bool    `yaml:"msg_id_dedupe"`
}

// Log holds logging configuration.
type Log struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

// Config is the root configuration.
type Config struct {
	Postgres        Postgres `yaml:"postgres"`
	NATS            NATS     `yaml:"nats"`
	EmitTruncate    *bool    `yaml:"emit_truncate"`
	StatusInterval  Duration `yaml:"status_interval"`
	HTTPAddr        string   `yaml:"http_addr"`
	ShutdownTimeout Duration `yaml:"shutdown_timeout"`
	Log             Log      `yaml:"log"`
}

// Derived accessors resolving optional booleans to their defaults.

func (c *Config) CreateSlot() bool   { return c.Postgres.CreateSlot == nil || *c.Postgres.CreateSlot }
func (c *Config) VerifyStream() bool { return c.NATS.VerifyStream == nil || *c.NATS.VerifyStream }
func (c *Config) MsgIDDedupe() bool  { return c.NATS.MsgIDDedupe == nil || *c.NATS.MsgIDDedupe }
func (c *Config) EmitTrunc() bool    { return c.EmitTruncate == nil || *c.EmitTruncate }

// identRe matches safe PostgreSQL identifiers we splice into replication
// commands (slot and publication names). Keeping this strict avoids any
// quoting questions on the replication protocol.
var identRe = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// subjectTokenRe matches a single safe NATS subject token.
var subjectTokenRe = regexp.MustCompile(`^[^.*>\s]+$`)

// Defaults returns a Config populated with all default values.
func Defaults() Config {
	return Config{
		Postgres: Postgres{
			Slot: "pg_nats_bridge",
		},
		NATS: NATS{
			URLs:          []string{"nats://127.0.0.1:4222"},
			SubjectPrefix: "pgcdc",
			Stream:        "PGCDC",
			PublishWindow: 512,
		},
		StatusInterval:  Duration(5 * time.Second),
		HTTPAddr:        ":8080",
		ShutdownTimeout: Duration(10 * time.Second),
		Log: Log{
			Level:  "info",
			Format: "json",
		},
	}
}

// Load reads the YAML file at path (if path is non-empty), applies
// environment overrides, and validates the result. Unknown YAML keys are
// rejected: this is deliberate, so that options this bridge refuses to
// support (e.g. create_publication) fail loudly instead of being ignored.
func Load(path string) (Config, error) {
	cfg := Defaults()

	if path != "" {
		f, err := os.Open(path)
		if err != nil {
			return cfg, fmt.Errorf("open config file: %w", err)
		}
		defer f.Close()
		dec := yaml.NewDecoder(f)
		dec.KnownFields(true)
		if err := dec.Decode(&cfg); err != nil {
			return cfg, fmt.Errorf("parse config file %s: %w", path, err)
		}
	}

	if err := applyEnv(&cfg, os.Getenv); err != nil {
		return cfg, err
	}
	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// applyEnv overlays PGNB_* environment variables onto cfg. Env wins over file.
func applyEnv(cfg *Config, getenv func(string) string) error {
	str := func(key string, dst *string) {
		if v := getenv(key); v != "" {
			*dst = v
		}
	}
	var err error
	boolp := func(key string, dst **bool) {
		if v := getenv(key); v != "" {
			b, perr := strconv.ParseBool(v)
			if perr != nil {
				err = errors.Join(err, fmt.Errorf("%s: invalid boolean %q", key, v))
				return
			}
			*dst = &b
		}
	}
	boolv := func(key string, dst *bool) {
		if v := getenv(key); v != "" {
			b, perr := strconv.ParseBool(v)
			if perr != nil {
				err = errors.Join(err, fmt.Errorf("%s: invalid boolean %q", key, v))
				return
			}
			*dst = b
		}
	}
	intv := func(key string, dst *int) {
		if v := getenv(key); v != "" {
			n, perr := strconv.Atoi(v)
			if perr != nil {
				err = errors.Join(err, fmt.Errorf("%s: invalid integer %q", key, v))
				return
			}
			*dst = n
		}
	}
	durv := func(key string, dst *Duration) {
		if v := getenv(key); v != "" {
			d, perr := time.ParseDuration(v)
			if perr != nil {
				err = errors.Join(err, fmt.Errorf("%s: invalid duration %q", key, v))
				return
			}
			*dst = Duration(d)
		}
	}

	str("PGNB_POSTGRES_DSN", &cfg.Postgres.DSN)
	str("PGNB_POSTGRES_SLOT", &cfg.Postgres.Slot)
	str("PGNB_POSTGRES_PUBLICATION", &cfg.Postgres.Publication)
	boolp("PGNB_POSTGRES_CREATE_SLOT", &cfg.Postgres.CreateSlot)

	if v := getenv("PGNB_NATS_URLS"); v != "" {
		parts := strings.Split(v, ",")
		urls := make([]string, 0, len(parts))
		for _, p := range parts {
			if p = strings.TrimSpace(p); p != "" {
				urls = append(urls, p)
			}
		}
		cfg.NATS.URLs = urls
	}
	str("PGNB_NATS_USERNAME", &cfg.NATS.Username)
	str("PGNB_NATS_PASSWORD", &cfg.NATS.Password)
	str("PGNB_NATS_CREDS_FILE", &cfg.NATS.CredsFile)
	str("PGNB_NATS_NKEY_SEED_FILE", &cfg.NATS.NKeySeedFile)
	str("PGNB_NATS_TLS_CA_FILE", &cfg.NATS.TLS.CAFile)
	str("PGNB_NATS_TLS_CERT_FILE", &cfg.NATS.TLS.CertFile)
	str("PGNB_NATS_TLS_KEY_FILE", &cfg.NATS.TLS.KeyFile)
	str("PGNB_NATS_SUBJECT_PREFIX", &cfg.NATS.SubjectPrefix)
	str("PGNB_NATS_STREAM", &cfg.NATS.Stream)
	boolv("PGNB_NATS_CREATE_STREAM", &cfg.NATS.CreateStream)
	boolp("PGNB_NATS_VERIFY_STREAM", &cfg.NATS.VerifyStream)
	intv("PGNB_NATS_PUBLISH_WINDOW", &cfg.NATS.PublishWindow)
	boolp("PGNB_NATS_MSG_ID_DEDUPE", &cfg.NATS.MsgIDDedupe)

	boolp("PGNB_EMIT_TRUNCATE", &cfg.EmitTruncate)
	durv("PGNB_STATUS_INTERVAL", &cfg.StatusInterval)
	str("PGNB_HTTP_ADDR", &cfg.HTTPAddr)
	durv("PGNB_SHUTDOWN_TIMEOUT", &cfg.ShutdownTimeout)
	str("PGNB_LOG_LEVEL", &cfg.Log.Level)
	str("PGNB_LOG_FORMAT", &cfg.Log.Format)

	return err
}

// Validate checks every field and returns an error naming each invalid key.
func (c *Config) Validate() error {
	var errs []error
	add := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf(format, args...))
	}

	if c.Postgres.DSN == "" {
		add("postgres.dsn: required (or set PGNB_POSTGRES_DSN)")
	}
	if !identRe.MatchString(c.Postgres.Slot) {
		add("postgres.slot: %q is not a valid slot name (want %s)", c.Postgres.Slot, identRe)
	}
	if c.Postgres.Publication == "" {
		add("postgres.publication: required — the publication must already exist; this bridge never creates one")
	} else if !identRe.MatchString(c.Postgres.Publication) {
		add("postgres.publication: %q is not a valid publication name (want %s)", c.Postgres.Publication, identRe)
	}

	if len(c.NATS.URLs) == 0 {
		add("nats.urls: at least one URL required")
	}
	if !subjectTokenRe.MatchString(c.NATS.SubjectPrefix) {
		add("nats.subject_prefix: %q is not a valid subject token (no '.', '*', '>' or whitespace)", c.NATS.SubjectPrefix)
	}
	if c.NATS.Stream == "" && (c.VerifyStream() || c.NATS.CreateStream) {
		add("nats.stream: required when verify_stream or create_stream is enabled")
	}
	if c.NATS.PublishWindow < 1 || c.NATS.PublishWindow > 65536 {
		add("nats.publish_window: %d out of range [1, 65536]", c.NATS.PublishWindow)
	}
	if c.NATS.CredsFile != "" && c.NATS.NKeySeedFile != "" {
		add("nats.creds_file and nats.nkey_seed_file: set at most one")
	}
	if (c.NATS.TLS.CertFile == "") != (c.NATS.TLS.KeyFile == "") {
		add("nats.tls: cert_file and key_file must be set together")
	}

	if c.StatusInterval.Std() < 100*time.Millisecond {
		add("status_interval: %s too small (minimum 100ms)", c.StatusInterval.Std())
	}
	if c.ShutdownTimeout.Std() < time.Second {
		add("shutdown_timeout: %s too small (minimum 1s)", c.ShutdownTimeout.Std())
	}
	if c.HTTPAddr == "" {
		add("http_addr: required")
	}

	switch strings.ToLower(c.Log.Level) {
	case "debug", "info", "warn", "error":
	default:
		add("log.level: %q not one of debug|info|warn|error", c.Log.Level)
	}
	switch strings.ToLower(c.Log.Format) {
	case "json", "text":
	default:
		add("log.format: %q not one of json|text", c.Log.Format)
	}

	return errors.Join(errs...)
}

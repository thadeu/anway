package config

import (
	"testing"
	"time"
)

func TestValidate(t *testing.T) {
	cases := []struct {
		name  string
		cfg   Config
		valid bool
	}{
		{"loopback without password", Config{BindAddr: "127.0.0.1:7419"}, true},
		{"localhost without password", Config{BindAddr: "localhost:7419"}, true},
		{"public without password", Config{BindAddr: "0.0.0.0:7419"}, false},
		{"blank host without password", Config{BindAddr: ":7419"}, false},
		{"public with password", Config{BindAddr: "0.0.0.0:7419", Password: "x"}, true},
		{"certificate without key", Config{BindAddr: "127.0.0.1:7419", TLSCertFile: "a"}, false},
		{"local web without token", Config{BindAddr: "127.0.0.1:7419", WebAddr: "127.0.0.1:7420"}, true},
		{"public web without token", Config{BindAddr: "127.0.0.1:7419", WebAddr: "0.0.0.0:7420"}, false},
		{"public web with token", Config{BindAddr: "127.0.0.1:7419", WebAddr: "0.0.0.0:7420", WebToken: "t"}, true},
	}

	for _, current := range cases {
		if err := current.cfg.validate(); (err == nil) != current.valid {
			t.Fatalf("%s: unexpected result: %v", current.name, err)
		}
	}
}

func TestFlagsOverrideEnv(t *testing.T) {
	t.Setenv("ANWAY_ADDR", "127.0.0.1:1")
	t.Setenv("ANWAY_DATA_DIR", "/env")

	cfg, err := Load([]string{"--bind", "127.0.0.1:2"})
	if err != nil {
		t.Fatal(err)
	}

	if cfg.BindAddr != "127.0.0.1:2" || cfg.DataDir != "/env" || cfg.BackupDir != "/env/backups" {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}

func TestFlagsAreValidated(t *testing.T) {
	if _, err := Load([]string{"--bind", "0.0.0.0:1"}); err == nil {
		t.Fatal("a public address needs a password")
	}

	if _, err := Load([]string{"extra"}); err == nil {
		t.Fatal("an extra argument must fail")
	}
}

func TestParseRetention(t *testing.T) {
	cases := map[string]bool{"24h": true, "60d": true, "1h": true, "61d": false, "30m": false, "abc": false, "xd": false}

	for raw, valid := range cases {
		if _, err := parseRetention(raw); (err == nil) != valid {
			t.Fatalf("%s: unexpected result: %v", raw, err)
		}
	}
}

func TestNewNames(t *testing.T) {
	t.Setenv("ANWAY_ADDR", "0.0.0.0:1")
	t.Setenv("ANWAY_PASSWORD", "secret")
	t.Setenv("ANWAY_API_ADDR", "0.0.0.0:2")
	t.Setenv("ANWAY_API_TOKEN", "token")
	t.Setenv("ANWAY_SHUTDOWN_TIMEOUT", "5s")
	t.Setenv("ANWAY_ALLOW_FLUSH", "true")

	cfg, err := Load(nil)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.BindAddr != "0.0.0.0:1" || cfg.Password != "secret" || cfg.WebAddr != "0.0.0.0:2" || cfg.WebToken != "token" {
		t.Fatalf("unexpected config: %+v", cfg)
	}

	if cfg.ShutdownTimeout != 5*time.Second || !cfg.AllowFlush || len(cfg.Deprecations) != 0 {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}

func TestOldNamesWithWarning(t *testing.T) {
	t.Setenv("BIND_ADDR", "0.0.0.0:1")
	t.Setenv("SERVER_PASSWORD", "secret")
	t.Setenv("WEB_TOKEN", "token")

	cfg, err := Load(nil)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.BindAddr != "0.0.0.0:1" || cfg.Password != "secret" || cfg.WebToken != "token" {
		t.Fatalf("unexpected config: %+v", cfg)
	}

	if len(cfg.Deprecations) != 3 || cfg.Deprecations[0] != "BIND_ADDR is deprecated, use ANWAY_ADDR" {
		t.Fatalf("unexpected warnings: %v", cfg.Deprecations)
	}
}

func TestNewNameWins(t *testing.T) {
	t.Setenv("ANWAY_DATA_DIR", "/new")
	t.Setenv("DATA_DIR", "/old")

	cfg, err := Load(nil)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.DataDir != "/new" || len(cfg.Deprecations) != 0 {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}

func TestOldNameWinsOverImageDefault(t *testing.T) {
	t.Setenv("ANWAY_ADDR", "0.0.0.0:7419")
	t.Setenv("ANWAY_DATA_DIR", "/data")
	t.Setenv("BIND_ADDR", "127.0.0.1:9000")
	t.Setenv("DATA_DIR", "/custom")

	cfg, err := Load(nil)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.BindAddr != "127.0.0.1:9000" || cfg.DataDir != "/custom" || len(cfg.Deprecations) != 2 {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}

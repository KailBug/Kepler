package config

import "testing"

func TestLoadFromEnvNotifierDefaultAndNormalization(t *testing.T) {
	t.Setenv("KEPLER_NOTIFIER", "")
	cfg := LoadFromEnv()
	if cfg.NotifierBackend != NotifierLocal {
		t.Fatalf("default NotifierBackend = %q, want %q", cfg.NotifierBackend, NotifierLocal)
	}

	for _, tc := range []struct {
		raw  string
		want string
	}{
		{raw: "local", want: NotifierLocal},
		{raw: "pg", want: NotifierPG},
		{raw: "  PG  ", want: NotifierPG},
		{raw: "REDIS", want: NotifierRedis},
	} {
		t.Setenv("KEPLER_NOTIFIER", tc.raw)
		got := LoadFromEnv().NotifierBackend
		if got != tc.want {
			t.Fatalf("KEPLER_NOTIFIER=%q -> %q, want %q", tc.raw, got, tc.want)
		}
	}
}

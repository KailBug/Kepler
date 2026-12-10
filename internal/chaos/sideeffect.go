package chaos

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const chaosProxySecret = "kp_chaos_side_effect_secret_2026"

// SideEffectCounter is an embedded upstream HTTP service called via keplerd's http_proxy tool.
// It counts exact external executions per logical (session tag, step) key to prove zero duplicate side effects.
type SideEffectCounter struct {
	secret string
	delay  time.Duration

	mu       sync.Mutex
	counts   map[string]int
	idemKeys map[string][]string

	ln  net.Listener
	srv *http.Server
}

// NewSideEffectCounter creates a new counting upstream server.
func NewSideEffectCounter(delay time.Duration) *SideEffectCounter {
	return &SideEffectCounter{
		secret:   chaosProxySecret,
		delay:    delay,
		counts:   make(map[string]int),
		idemKeys: make(map[string][]string),
	}
}

// Secret returns the bearer credential required by the upstream server (injected by http_proxy).
func (c *SideEffectCounter) Secret() string { return c.secret }

// Start binds an ephemeral localhost port and begins serving side-effect requests.
func (c *SideEffectCounter) Start() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", fmt.Errorf("listen side-effect counter: %w", err)
	}
	c.ln = ln

	mux := http.NewServeMux()
	mux.HandleFunc("POST /effect/{step}", c.handleEffect)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	c.srv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		_ = c.srv.Serve(ln)
	}()
	return "http://" + ln.Addr().String(), nil
}

// URL returns the base URL of the running counter server.
func (c *SideEffectCounter) URL() string {
	if c.ln == nil {
		return ""
	}
	return "http://" + c.ln.Addr().String()
}

// Close shuts down the counter HTTP server.
func (c *SideEffectCounter) Close(ctx context.Context) error {
	if c.srv == nil {
		return nil
	}
	return c.srv.Shutdown(ctx)
}

func (c *SideEffectCounter) handleEffect(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+c.secret {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	stepRaw := strings.TrimSpace(r.PathValue("step"))
	stepNum, _ := strconv.Atoi(stepRaw)

	var body struct {
		Tag  string `json:"tag"`
		Step int    `json:"step"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	if body.Step > 0 {
		stepNum = body.Step
	}
	tag := strings.TrimSpace(body.Tag)
	if tag == "" {
		tag = strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	}
	key := SideEffectKey(tag, stepNum)

	if c.delay > 0 {
		timer := time.NewTimer(c.delay)
		select {
		case <-r.Context().Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}

	c.mu.Lock()
	c.counts[key]++
	hit := c.counts[key]
	if idem := strings.TrimSpace(r.Header.Get("Idempotency-Key")); idem != "" {
		c.idemKeys[key] = append(c.idemKeys[key], idem)
	}
	c.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":   true,
		"key":  key,
		"step": stepNum,
		"hit":  hit,
	})
}

// SideEffectKey returns the canonical key tracked for a given session tag and 1-based tool step.
func SideEffectKey(tag string, step int) string {
	return fmt.Sprintf("%s:step%d", strings.TrimSpace(tag), step)
}

// Stats computes exact execution counts, duplicates, and missing keys against expectedKeys.
func (c *SideEffectCounter) Stats(expectedKeys []string) SideEffectStats {
	c.mu.Lock()
	defer c.mu.Unlock()

	hitCounts := make(map[string]int, len(c.counts))
	dupKeys := make(map[string]int)
	totalHits := 0
	for k, n := range c.counts {
		hitCounts[k] = n
		totalHits += n
		if n > 1 {
			dupKeys[k] = n
		}
	}

	var missing []string
	for _, k := range expectedKeys {
		if c.counts[k] == 0 {
			missing = append(missing, k)
		}
	}
	sort.Strings(missing)

	if len(dupKeys) == 0 {
		dupKeys = nil
	}

	return SideEffectStats{
		ExpectedKeys:  len(expectedKeys),
		TotalHits:     totalHits,
		UniqueKeys:    len(c.counts),
		DuplicateKeys: dupKeys,
		MissingKeys:   missing,
		HitCounts:     hitCounts,
	}
}

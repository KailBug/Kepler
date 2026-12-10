package mockllm

import (
	"fmt"
	"sort"
	"strings"
	"sync"
)

type requestMetricKey struct {
	model  string
	stream string
	status string
}

// Metrics records lightweight concurrency-safe Prometheus-style counters for kepler-mockllm.
type Metrics struct {
	mu              sync.Mutex
	requests        map[requestMetricKey]int64
	faults          map[string]int64
	streamChunks    int64
	durationMsSum   int64
	durationMsCount int64
}

func NewMetrics() *Metrics {
	return &Metrics{
		requests: make(map[requestMetricKey]int64),
		faults:   make(map[string]int64),
	}
}

func (m *Metrics) RecordRequest(model string, stream bool, status int, durationMs int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	streamLabel := "false"
	if stream {
		streamLabel = "true"
	}
	if model == "" {
		model = "unknown"
	}
	key := requestMetricKey{
		model:  model,
		stream: streamLabel,
		status: fmt.Sprintf("%d", status),
	}
	m.requests[key]++
	if durationMs >= 0 {
		m.durationMsSum += durationMs
	}
	m.durationMsCount++
}

func (m *Metrics) RecordFault(fault string) {
	if fault == "" {
		return
	}
	m.mu.Lock()
	m.faults[fault]++
	m.mu.Unlock()
}

func (m *Metrics) AddStreamChunks(n int64) {
	if n <= 0 {
		return
	}
	m.mu.Lock()
	m.streamChunks += n
	m.mu.Unlock()
}

// FaultCounts returns a snapshot copy of injected fault counts keyed by fault type.
func (m *Metrics) FaultCounts() map[string]int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]int64, len(m.faults))
	for k, v := range m.faults {
		out[k] = v
	}
	return out
}

// TotalRequests returns the total number of chat completion requests handled.
func (m *Metrics) TotalRequests() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	var total int64
	for _, v := range m.requests {
		total += v
	}
	return total
}

// RenderPrometheus renders metrics in Prometheus text exposition format (0.0.4).
func (m *Metrics) RenderPrometheus() string {
	m.mu.Lock()
	defer m.mu.Unlock()

	var b strings.Builder
	b.WriteString("# HELP kepler_mockllm_requests_total Total OpenAI chat completion requests handled.\n")
	b.WriteString("# TYPE kepler_mockllm_requests_total counter\n")
	reqKeys := make([]requestMetricKey, 0, len(m.requests))
	for k := range m.requests {
		reqKeys = append(reqKeys, k)
	}
	sort.Slice(reqKeys, func(i, j int) bool {
		if reqKeys[i].model != reqKeys[j].model {
			return reqKeys[i].model < reqKeys[j].model
		}
		if reqKeys[i].stream != reqKeys[j].stream {
			return reqKeys[i].stream < reqKeys[j].stream
		}
		return reqKeys[i].status < reqKeys[j].status
	})
	for _, k := range reqKeys {
		fmt.Fprintf(&b, "kepler_mockllm_requests_total{model=%q,stream=%q,status=%q} %d\n",
			k.model, k.stream, k.status, m.requests[k])
	}

	b.WriteString("# HELP kepler_mockllm_faults_total Total injected faults by fault type.\n")
	b.WriteString("# TYPE kepler_mockllm_faults_total counter\n")
	faultKeys := make([]string, 0, len(m.faults))
	for k := range m.faults {
		faultKeys = append(faultKeys, k)
	}
	sort.Strings(faultKeys)
	for _, k := range faultKeys {
		fmt.Fprintf(&b, "kepler_mockllm_faults_total{fault=%q} %d\n", k, m.faults[k])
	}

	b.WriteString("# HELP kepler_mockllm_stream_chunks_total Total SSE chunks flushed.\n")
	b.WriteString("# TYPE kepler_mockllm_stream_chunks_total counter\n")
	fmt.Fprintf(&b, "kepler_mockllm_stream_chunks_total %d\n", m.streamChunks)

	b.WriteString("# HELP kepler_mockllm_request_duration_ms_sum Cumulative request duration in milliseconds.\n")
	b.WriteString("# TYPE kepler_mockllm_request_duration_ms_sum counter\n")
	fmt.Fprintf(&b, "kepler_mockllm_request_duration_ms_sum %d\n", m.durationMsSum)

	b.WriteString("# HELP kepler_mockllm_request_duration_ms_count Total completed requests counted in duration sum.\n")
	b.WriteString("# TYPE kepler_mockllm_request_duration_ms_count counter\n")
	fmt.Fprintf(&b, "kepler_mockllm_request_duration_ms_count %d\n", m.durationMsCount)

	return b.String()
}

package sandbox

import (
	"context"
	"io"
	"time"
)

const (
	// LabelManaged marks every container created by Kepler's sandbox provider.
	LabelManaged = "kepler.managed"
	// LabelPool marks containers owned by Kepler's Warm Pool ("1").
	LabelPool = "kepler.pool"
	// LabelInstance identifies the keplerd instance owning a sandbox container.
	LabelInstance = "kepler.instance"
	// LabelCreatedAtMs stores the container creation timestamp in Unix milliseconds.
	LabelCreatedAtMs = "kepler.created_at_ms"
)

// PoolLabels returns the standard label set attached to Warm Pool containers for instanceID.
func PoolLabels(instanceID string) map[string]string {
	labels := map[string]string{
		LabelPool: "1",
	}
	if instanceID != "" {
		labels[LabelInstance] = instanceID
	}
	return labels
}

// ContainerInfo describes an underlying sandbox container discovered via ContainerLister.
type ContainerInfo struct {
	ID        string
	Name      string
	State     string // e.g. "running", "exited", "dead", "created"
	Labels    map[string]string
	CreatedAt time.Time
}

// ContainerLister is an optional capability implemented by container-backed providers
// (such as docker.Provider) so the Warm Pool Reaper can discover and remove orphan containers.
type ContainerLister interface {
	ListContainers(ctx context.Context, labels map[string]string) ([]ContainerInfo, error)
}

// HealthChecker is an optional capability implemented by providers to verify that an idle
// sandbox container is still running and healthy before reuse or during periodic maintenance.
type HealthChecker interface {
	CheckHealth(ctx context.Context, lease Lease) error
}

// InteractiveSession represents a long-lived process with bidirectional stdio streams
// executing inside an acquired sandbox Lease.
// Callers must finish reading Stdout and Stderr before calling Wait.
type InteractiveSession interface {
	Stdin() io.WriteCloser
	Stdout() io.ReadCloser
	Stderr() io.ReadCloser
	Wait() error
	Kill() error
}

// InteractiveExecutor is an optional capability implemented by sandbox.Providers
// (such as docker.Provider and pool.Provider) to host persistent interactive
// stdio processes (e.g. sandboxed stdio MCP servers) inside an isolated container.
type InteractiveExecutor interface {
	StartInteractive(ctx context.Context, lease Lease, req ExecRequest) (InteractiveSession, error)
}

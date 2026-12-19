package collector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"
	"k8s.io/apimachinery/pkg/version"
	"k8s.io/client-go/kubernetes"
)

const (
	// VersionRefresh is how often the API server's version is read again: an upgrade of the control
	// plane shows on the next hour's report.
	VersionRefresh = time.Hour
	// VersionTimeout bounds one read, so a slow API server never holds the version back for long.
	VersionTimeout = 5 * time.Second
	// MaxVersionLength is the longest version sent; the API drops a longer one, so it is left out here.
	MaxVersionLength = 64
)

// ServerVersion keeps the API server's version as /version gives it (gitVersion, such as
// v1.34.2-eks-595af52). It reads the control plane, not a kubelet, because a cloud's extended support
// fee follows the control plane, which a node may trail by several minor versions. Every
// authenticated client may read /version, so it needs no permission of the agent's ClusterRole.
// It is safe for concurrent use.
type ServerVersion struct {
	read    func(context.Context) (string, error)
	timeout time.Duration
	logger  *zap.Logger

	mu    sync.Mutex
	value string
}

// NewServerVersion reads through client, the one NewClient builds.
func NewServerVersion(client kubernetes.Interface, logger *zap.Logger) *ServerVersion {
	return &ServerVersion{read: readServerVersion(client), timeout: VersionTimeout, logger: logger.Named("version")}
}

func readServerVersion(client kubernetes.Interface) func(context.Context) (string, error) {
	return func(ctx context.Context) (string, error) {
		raw, err := client.Discovery().RESTClient().Get().AbsPath("/version").Do(ctx).Raw()
		if err != nil {
			return "", err
		}
		var info version.Info
		if err := json.Unmarshal(raw, &info); err != nil {
			return "", fmt.Errorf("decoding /version: %w", err)
		}
		return info.GitVersion, nil
	}
}

// Run reads the version now and then every VersionRefresh until ctx ends.
func (v *ServerVersion) Run(ctx context.Context) {
	ticker := time.NewTicker(VersionRefresh)
	defer ticker.Stop()
	for {
		v.Refresh(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Refresh reads the version once. A refused or failed read keeps the last value read, because an
// hour in which the API server did not answer says nothing new; a version longer than
// MaxVersionLength is not kept.
func (v *ServerVersion) Refresh(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, v.timeout)
	defer cancel()
	read, err := v.read(ctx)
	if err != nil {
		// A read cut short by the agent stopping is no failure worth a line.
		if !errors.Is(ctx.Err(), context.Canceled) {
			v.logger.Warn("reading the Kubernetes version failed; keeping the last one read", zap.Error(err))
		}
		return
	}
	if len(read) > MaxVersionLength {
		v.logger.Warn("the Kubernetes version is too long to send; leaving it out", zap.Int("length", len(read)))
		read = ""
	}
	v.mu.Lock()
	v.value = read
	v.mu.Unlock()
}

// Current is the last version read, empty before any read succeeded.
func (v *ServerVersion) Current() string {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.value
}

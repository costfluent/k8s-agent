package collector

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// apiServer answers /version with each answer in turn, the last one from then on, as an API server
// that is upgraded or starts refusing would.
func apiServer(t *testing.T, answers ...func(http.ResponseWriter)) (*ServerVersion, *atomic.Int32) {
	t.Helper()
	var reads atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/version" {
			http.NotFound(w, r)
			return
		}
		n := int(reads.Add(1)) - 1
		answers[min(n, len(answers)-1)](w)
	}))
	t.Cleanup(srv.Close)
	client, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	return NewServerVersion(client, zap.NewNop()), &reads
}

func answer(gitVersion string) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"major":"1","minor":"34","gitVersion":"` + gitVersion + `","platform":"linux/amd64"}`))
	}
}

func refuse(status int) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) { w.WriteHeader(status) }
}

func TestServerVersion_ReadsTheAPIServersGitVersion(t *testing.T) {
	version, _ := apiServer(t, answer("v1.34.2-eks-595af52"))
	if got := version.Current(); got != "" {
		t.Fatalf("before a read = %q, want empty", got)
	}
	version.Refresh(context.Background())
	if got := version.Current(); got != "v1.34.2-eks-595af52" {
		t.Errorf("version = %q", got)
	}
}

func TestServerVersion_RefusedBeforeAnyRead_StaysEmpty(t *testing.T) {
	version, _ := apiServer(t, refuse(http.StatusForbidden))
	version.Refresh(context.Background())
	if got := version.Current(); got != "" {
		t.Errorf("version = %q, want empty after a refused read", got)
	}
}

func TestServerVersion_FailedRefreshAfterAGoodRead_KeepsTheLastVersion(t *testing.T) {
	for name, failure := range map[string]func(http.ResponseWriter){
		"refused":  refuse(http.StatusForbidden),
		"an error": refuse(http.StatusInternalServerError),
		"not json": func(w http.ResponseWriter) { _, _ = w.Write([]byte("<html>")) },
	} {
		t.Run(name, func(t *testing.T) {
			version, reads := apiServer(t, answer("v1.35.0-eks-3cfe7e1"), failure)
			version.Refresh(context.Background())
			version.Refresh(context.Background())
			if reads.Load() != 2 {
				t.Fatalf("reads = %d, want 2", reads.Load())
			}
			if got := version.Current(); got != "v1.35.0-eks-3cfe7e1" {
				t.Errorf("version = %q, want the last one read", got)
			}
		})
	}
}

func TestServerVersion_AnUpgradeShowsOnTheNextRead(t *testing.T) {
	version, _ := apiServer(t, answer("v1.34.2-eks-595af52"), answer("v1.35.0-eks-3cfe7e1"))
	version.Refresh(context.Background())
	version.Refresh(context.Background())
	if got := version.Current(); got != "v1.35.0-eks-3cfe7e1" {
		t.Errorf("version = %q, want the upgraded one", got)
	}
}

func TestServerVersion_ASlowAPIServer_IsCutAtTheTimeoutAndKeepsTheLastVersion(t *testing.T) {
	release := make(chan struct{})
	version, _ := apiServer(t, answer("v1.34.2-eks-595af52"), func(w http.ResponseWriter) {
		<-release
		answer("v1.35.0")(w)
	})
	// Registered after the server's, so it runs first: closing the server waits for this handler.
	t.Cleanup(func() { close(release) })
	version.timeout = 50 * time.Millisecond
	version.Refresh(context.Background())

	began := time.Now()
	version.Refresh(context.Background())
	if took := time.Since(began); took > 2*time.Second {
		t.Errorf("a read that does not answer took %s, want it cut at the timeout", took)
	}
	if got := version.Current(); got != "v1.34.2-eks-595af52" {
		t.Errorf("version = %q, want the last one read", got)
	}
}

func TestServerVersion_LongerThanTheAPIKeeps_IsLeftOut(t *testing.T) {
	version, _ := apiServer(t, answer("v1.34.2"), answer("v1.34.2-"+strings.Repeat("x", MaxVersionLength)), answer("v1.34.2-"+strings.Repeat("x", MaxVersionLength-8)))
	version.Refresh(context.Background())
	version.Refresh(context.Background())
	if got := version.Current(); got != "" {
		t.Errorf("version = %q, want it left out", got)
	}
	version.Refresh(context.Background())
	if got := version.Current(); len(got) != MaxVersionLength {
		t.Errorf("version of %d characters, want one at the limit kept", len(got))
	}
}

func TestServerVersion_RunReadsAtStartAndStopsWithItsContext(t *testing.T) {
	version, _ := apiServer(t, answer("v1.34.2-eks-595af52"))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		version.Run(ctx)
		close(done)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for version.Current() == "" && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := version.Current(); got != "v1.34.2-eks-595af52" {
		t.Errorf("version = %q, want it read at start", got)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop with its context")
	}
}

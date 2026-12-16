package collector

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"

	v1 "github.com/costfluent/k8s-agent/api/v1"
	"github.com/costfluent/k8s-agent/internal/config"
	"github.com/costfluent/k8s-agent/internal/metrics"
)

func controllerRef(kind, name string) []metav1.OwnerReference {
	yes := true
	return []metav1.OwnerReference{{Kind: kind, Name: name, Controller: &yes}}
}

func runningPod(ns, name, node string, owners []metav1.OwnerReference, labels, annotations map[string]string, containers ...corev1.Container) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, OwnerReferences: owners, Labels: labels, Annotations: annotations},
		Spec:       corev1.PodSpec{NodeName: node, Containers: containers},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
}

func startMetadata(t *testing.T, cfg *config.Config, objects ...interface{ GetName() string }) *Metadata {
	t.Helper()
	m, _ := startMetadataWith(t, cfg, nil, objects...)
	return m
}

// startMetadataWith starts the informers over a fake API server holding objects, after prepare,
// when given, has added its reactors.
func startMetadataWith(t *testing.T, cfg *config.Config, prepare func(*fake.Clientset), objects ...interface{ GetName() string }) (*Metadata, *fake.Clientset) {
	t.Helper()
	return startMetadataLogging(t, cfg, zap.NewNop(), prepare, objects...)
}

// startMetadataLogging is startMetadataWith logging to logger.
func startMetadataLogging(t *testing.T, cfg *config.Config, logger *zap.Logger, prepare func(*fake.Clientset), objects ...interface{ GetName() string }) (*Metadata, *fake.Clientset) {
	t.Helper()
	client := fake.NewClientset()
	if prepare != nil {
		prepare(client)
	}
	for _, o := range objects {
		var err error
		switch obj := o.(type) {
		case *corev1.Node:
			_, err = client.CoreV1().Nodes().Create(context.Background(), obj, metav1.CreateOptions{})
		case *corev1.Pod:
			_, err = client.CoreV1().Pods(obj.Namespace).Create(context.Background(), obj, metav1.CreateOptions{})
		case *corev1.Namespace:
			_, err = client.CoreV1().Namespaces().Create(context.Background(), obj, metav1.CreateOptions{})
		case *appsv1.ReplicaSet:
			_, err = client.AppsV1().ReplicaSets(obj.Namespace).Create(context.Background(), obj, metav1.CreateOptions{})
		case *batchv1.Job:
			_, err = client.BatchV1().Jobs(obj.Namespace).Create(context.Background(), obj, metav1.CreateOptions{})
		case *corev1.PersistentVolume:
			_, err = client.CoreV1().PersistentVolumes().Create(context.Background(), obj, metav1.CreateOptions{})
		case *corev1.PersistentVolumeClaim:
			_, err = client.CoreV1().PersistentVolumeClaims(obj.Namespace).Create(context.Background(), obj, metav1.CreateOptions{})
		case *storagev1.StorageClass:
			_, err = client.StorageV1().StorageClasses().Create(context.Background(), obj, metav1.CreateOptions{})
		default:
			t.Fatalf("unsupported object %T", o)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	m := NewMetadata(client, cfg, logger)
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	// Start does not wait for storage. A test that adds a reactor once Start returns would race the
	// storage informers' first list in the fake client's reactor chain.
	if !cache.WaitForCacheSync(ctx.Done(), m.storage.synced...) {
		t.Fatal("the storage informers did not sync")
	}
	return m, client
}

func TestConvertNode_SendsOnlyTheRateAnnotations(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "n1",
			Labels: map[string]string{
				"node.kubernetes.io/instance-type": "m6i.large",
				"topology.kubernetes.io/region":    "eu-central-1",
				"topology.kubernetes.io/zone":      "eu-central-1a",
				"eks.amazonaws.com/capacityType":   "SPOT",
			},
			Annotations: map[string]string{
				v1.AnnotationVCPUHourlyRate:   "0.02",
				v1.AnnotationPhysicalGPUCount: "1",
				"secret.example.com/config":   "do-not-send",
				// The storage rate is read from a volume's storage class, never from a node.
				"costfluent.com/storage-gb-hourly-rate": "0.0001",
			},
		},
		Spec: corev1.NodeSpec{ProviderID: "aws:///eu-central-1a/i-0abc"},
		Status: corev1.NodeStatus{
			Capacity: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: resource.MustParse("8Gi"),
				gpuResource:           resource.MustParse("1"),
			},
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1930m"),
				corev1.ResourceMemory: resource.MustParse("7Gi"),
			},
		},
	}
	n := ConvertNode(node)
	if n.InstanceType != "m6i.large" || n.Region != "eu-central-1" || n.Zone != "eu-central-1a" || !n.Spot || n.ProviderID != "aws:///eu-central-1a/i-0abc" {
		t.Errorf("identity = %+v", n)
	}
	if n.CapacityCPUCores != 2 || n.AllocatableCPUCores != 1.93 || n.CapacityMemoryBytes != 8<<30 || n.CapacityGPU != 1 {
		t.Errorf("shape = %+v", n)
	}
	if len(n.Annotations) != 2 || n.Annotations[v1.AnnotationVCPUHourlyRate] != "0.02" || n.Annotations[v1.AnnotationPhysicalGPUCount] != "1" {
		t.Errorf("annotations = %v", n.Annotations)
	}
}

func TestConvertNode_ReadsEveryProvidersSpotAndTopologyLabels(t *testing.T) {
	ga := map[string]string{
		"node.kubernetes.io/instance-type": "n2-standard-4",
		"topology.kubernetes.io/region":    "europe-west3",
		"topology.kubernetes.io/zone":      "europe-west3-b",
	}
	beta := map[string]string{
		"beta.kubernetes.io/instance-type":         "Standard_D4s_v5",
		"failure-domain.beta.kubernetes.io/region": "westeurope",
		"failure-domain.beta.kubernetes.io/zone":   "westeurope-2",
	}
	tests := []struct {
		name                       string
		labels                     map[string]string
		spot                       bool
		instanceType, region, zone string
	}{
		{name: "EKS spot", labels: map[string]string{"eks.amazonaws.com/capacityType": "SPOT"}, spot: true},
		{name: "EKS on demand", labels: map[string]string{"eks.amazonaws.com/capacityType": "ON_DEMAND"}},
		{name: "Karpenter spot", labels: map[string]string{"karpenter.sh/capacity-type": "spot"}, spot: true},
		{name: "GKE spot", labels: map[string]string{"cloud.google.com/gke-spot": "true"}, spot: true},
		{name: "GKE spot off", labels: map[string]string{"cloud.google.com/gke-spot": "false"}},
		{name: "GKE preemptible", labels: map[string]string{"cloud.google.com/gke-preemptible": "true"}, spot: true},
		{name: "AKS spot", labels: map[string]string{"kubernetes.azure.com/scalesetpriority": "spot"}, spot: true},
		{name: "AKS spot capitalised", labels: map[string]string{"kubernetes.azure.com/scalesetpriority": "Spot"}, spot: true},
		{name: "AKS regular", labels: map[string]string{"kubernetes.azure.com/scalesetpriority": "Regular"}},
		{name: "no labels"},
		{name: "beta topology only", labels: beta, instanceType: "Standard_D4s_v5", region: "westeurope", zone: "westeurope-2"},
		{name: "GA topology wins over beta", labels: merged(beta, ga), instanceType: "n2-standard-4", region: "europe-west3", zone: "europe-west3-b"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := ConvertNode(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: tc.labels}})
			if n.Spot != tc.spot {
				t.Errorf("spot = %v, want %v", n.Spot, tc.spot)
			}
			if n.InstanceType != tc.instanceType || n.Region != tc.region || n.Zone != tc.zone {
				t.Errorf("instance type, region, zone = %q, %q, %q, want %q, %q, %q",
					n.InstanceType, n.Region, n.Zone, tc.instanceType, tc.region, tc.zone)
			}
		})
	}
}

func merged(ms ...map[string]string) map[string]string {
	out := map[string]string{}
	for _, m := range ms {
		maps.Copy(out, m)
	}
	return out
}

func TestMetadata_PodsFiltersAndResolvesControllers(t *testing.T) {
	cfg := &config.Config{AllowedAnnotations: []string{"owner"}, CollectNamespaceLabels: true}
	long := strings.Repeat("é", 150)
	gpu := corev1.Container{Name: "trainer", Resources: corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m"), corev1.ResourceMemory: resource.MustParse("1Gi")},
		Limits:   corev1.ResourceList{gpuResource: resource.MustParse("2")},
	}}
	m := startMetadata(t, cfg,
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ml", Labels: map[string]string{"cost-center": "rnd"}}},
		&appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Namespace: "ml", Name: "web-7f9", OwnerReferences: controllerRef("Deployment", "web")}},
		&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: "ml", Name: "nightly-123", OwnerReferences: controllerRef("CronJob", "nightly")}},
		runningPod("ml", "web-7f9-abc", "n1", controllerRef("ReplicaSet", "web-7f9"),
			map[string]string{"app": "web", "pod-template-hash": "7f9"},
			map[string]string{"owner": long, "kubectl.kubernetes.io/last-applied-configuration": "{}"},
			corev1.Container{Name: "web"}),
		runningPod("ml", "nightly-123-x", "n1", controllerRef("Job", "nightly-123"), nil, nil, gpu),
		runningPod("ml", "orphan-rs-pod", "n1", controllerRef("ReplicaSet", "missing"), nil, nil, corev1.Container{Name: "c"}),
		runningPod("ml", "unscheduled", "", nil, nil, nil, corev1.Container{Name: "c"}),
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ml", Name: "done"}, Spec: corev1.PodSpec{NodeName: "n1"}, Status: corev1.PodStatus{Phase: corev1.PodSucceeded}},
	)

	pods, err := m.Pods(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]PodInfo{}
	for _, p := range pods {
		byName[p.Name] = p
	}
	if len(byName) != 3 {
		t.Fatalf("pods = %v, want only the three running and scheduled ones", byName)
	}

	web := byName["web-7f9-abc"]
	if web.ControllerKind != "Deployment" || web.Controller != "web" {
		t.Errorf("web controller = %s/%s", web.ControllerKind, web.Controller)
	}
	if len(web.Labels) != 1 || web.Labels["app"] != "web" {
		t.Errorf("web labels = %v", web.Labels)
	}
	if len(web.Annotations) != 1 || len([]rune(web.Annotations["owner"])) != config.MaxAnnotationValueChars {
		t.Errorf("web annotations = %v", web.Annotations)
	}
	if web.NamespaceLabels["cost-center"] != "rnd" {
		t.Errorf("namespace labels = %v", web.NamespaceLabels)
	}

	job := byName["nightly-123-x"]
	if job.ControllerKind != "CronJob" || job.Controller != "nightly" {
		t.Errorf("job controller = %s/%s", job.ControllerKind, job.Controller)
	}
	if len(job.Specs) != 1 || job.Specs[0].GPURequest != 2 || job.Specs[0].CPURequestCores != 0.5 || job.Specs[0].MemoryRequestBytes != 1<<30 {
		t.Errorf("job specs = %+v", job.Specs)
	}

	orphan := byName["orphan-rs-pod"]
	if orphan.ControllerKind != "ReplicaSet" || orphan.Controller != "missing" {
		t.Errorf("unresolvable owner = %s/%s", orphan.ControllerKind, orphan.Controller)
	}
}

// A ReplicaSet or Job is followed to its controller reference wherever it sits in the owner list,
// and to its first reference when none is a controller, the rule the pod's own owner follows.
func TestMetadata_ResolveControllerPrefersTheOwnersController(t *testing.T) {
	yes, no := true, false
	gcOwner := metav1.OwnerReference{Kind: "ConfigMap", Name: "x"}
	operator := metav1.OwnerReference{Kind: "Operator", Name: "op", Controller: &no}
	deployment := metav1.OwnerReference{Kind: "Deployment", Name: "web", Controller: &yes}
	cronJob := metav1.OwnerReference{Kind: "CronJob", Name: "nightly", Controller: &yes}

	cases := []struct {
		name      string
		ownerKind string
		owners    []metav1.OwnerReference
		wantKind  string
		wantName  string
	}{
		{"replicaset lists a non-controller before its deployment", "ReplicaSet", []metav1.OwnerReference{gcOwner, deployment}, "Deployment", "web"},
		{"replicaset lists a false controller before its deployment", "ReplicaSet", []metav1.OwnerReference{operator, deployment}, "Deployment", "web"},
		{"job lists a non-controller before its cronjob", "Job", []metav1.OwnerReference{gcOwner, cronJob}, "CronJob", "nightly"},
		{"replicaset with only non-controller owners takes the first", "ReplicaSet", []metav1.OwnerReference{gcOwner, operator}, "ConfigMap", "x"},
		{"job with only non-controller owners takes the first", "Job", []metav1.OwnerReference{operator, gcOwner}, "Operator", "op"},
		{"replicaset with one controller owner", "ReplicaSet", []metav1.OwnerReference{deployment}, "Deployment", "web"},
		{"replicaset with no owner stays the controller", "ReplicaSet", nil, "ReplicaSet", "owned"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			meta := metav1.ObjectMeta{Namespace: "ml", Name: "owned", OwnerReferences: tc.owners}
			var owned interface{ GetName() string } = &appsv1.ReplicaSet{ObjectMeta: meta}
			if tc.ownerKind == "Job" {
				owned = &batchv1.Job{ObjectMeta: meta}
			}
			m := startMetadata(t, &config.Config{}, owned,
				runningPod("ml", "pod", "n1", controllerRef(tc.ownerKind, "owned"), nil, nil, corev1.Container{Name: "c"}))

			pods, err := m.Pods(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if len(pods) != 1 {
				t.Fatalf("pods = %+v, want the one running pod", pods)
			}
			if pods[0].ControllerKind != tc.wantKind || pods[0].Controller != tc.wantName {
				t.Errorf("controller = %s/%s, want %s/%s", pods[0].ControllerKind, pods[0].Controller, tc.wantKind, tc.wantName)
			}
		})
	}
}

func TestMetadata_NamespaceLabelsCachedRefreshedAndKeptOnFailure(t *testing.T) {
	cfg := &config.Config{CollectNamespaceLabels: true}
	rnd := map[string]string{"cost-center": "rnd"}
	objects := func() []interface{ GetName() string } {
		return []interface{ GetName() string }{
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ml", Labels: map[string]string{"cost-center": "rnd"}}},
			runningPod("ml", "web", "n1", nil, nil, nil, corev1.Container{Name: "web"}),
		}
	}
	namespaceLists := func(client *fake.Clientset) int {
		n := 0
		for _, a := range client.Actions() {
			if a.GetVerb() == "list" && a.GetResource().Resource == "namespaces" {
				n++
			}
		}
		return n
	}
	labelsOnPoll := func(t *testing.T, m *Metadata) map[string]string {
		t.Helper()
		pods, err := m.Pods(context.Background())
		if err != nil || len(pods) != 1 {
			t.Fatalf("pods = %+v, %v; want the one running pod", pods, err)
		}
		return pods[0].NamespaceLabels
	}
	pastTheRefresh := func(m *Metadata) {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.namespacesAt = m.namespacesAt.Add(-namespaceLabelsRefresh - time.Second)
	}
	var refused atomic.Int32
	refuse := func(client *fake.Clientset) {
		client.PrependReactor("list", "namespaces", func(clienttesting.Action) (bool, runtime.Object, error) {
			refused.Add(1)
			return true, nil, apierrors.NewServiceUnavailable("the API server is restarting")
		})
	}
	const keeping = "keeping the previous namespace labels"

	t.Run("within the refresh", func(t *testing.T) {
		m, client := startMetadataWith(t, cfg, nil, objects()...)
		first, second := labelsOnPoll(t, m), labelsOnPoll(t, m)
		if !reflect.DeepEqual(first, rnd) || !reflect.DeepEqual(second, rnd) {
			t.Errorf("namespace labels = %v then %v, want %v on both polls", first, second, rnd)
		}
		if n := namespaceLists(client); n != 1 {
			t.Errorf("namespaces listed %d times in two polls, want once per refresh", n)
		}
	})

	t.Run("past the refresh", func(t *testing.T) {
		m, client := startMetadataWith(t, cfg, nil, objects()...)
		if got := labelsOnPoll(t, m); !reflect.DeepEqual(got, rnd) {
			t.Fatalf("first poll namespace labels = %v, want %v", got, rnd)
		}
		relabelled := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ml", Labels: map[string]string{"cost-center": "ops"}}}
		if _, err := client.CoreV1().Namespaces().Update(context.Background(), relabelled, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if got := labelsOnPoll(t, m); !reflect.DeepEqual(got, rnd) {
			t.Errorf("namespace labels within the refresh = %v, want the cached %v", got, rnd)
		}
		pastTheRefresh(m)
		if got := labelsOnPoll(t, m); !reflect.DeepEqual(got, map[string]string{"cost-center": "ops"}) {
			t.Errorf("namespace labels past the refresh = %v, want the relabelled cost-center ops", got)
		}
		if n := namespaceLists(client); n != 2 {
			t.Errorf("namespaces listed %d times, want once at the start and once past the refresh", n)
		}
	})

	t.Run("refused after a success", func(t *testing.T) {
		refused.Store(0)
		core, logs := observer.New(zap.WarnLevel)
		m, client := startMetadataLogging(t, cfg, zap.New(core), nil, objects()...)
		if got := labelsOnPoll(t, m); !reflect.DeepEqual(got, rnd) {
			t.Fatalf("first poll namespace labels = %v, want %v", got, rnd)
		}
		refuse(client)
		pastTheRefresh(m)
		if got := labelsOnPoll(t, m); !reflect.DeepEqual(got, rnd) {
			t.Errorf("namespace labels after a refused list = %v, want the previous %v", got, rnd)
		}
		if refused.Load() != 1 {
			t.Errorf("%d refused namespace lists, want the poll past the refresh to list once", refused.Load())
		}
		if n := logs.FilterMessageSnippet(keeping).Len(); n != 1 {
			t.Errorf("%d warnings saying %q, want one: %v", n, keeping, logs.All())
		}
	})

	t.Run("refused before any success", func(t *testing.T) {
		refused.Store(0)
		core, logs := observer.New(zap.WarnLevel)
		m, _ := startMetadataLogging(t, cfg, zap.New(core), refuse, objects()...)
		if got := labelsOnPoll(t, m); got != nil {
			t.Errorf("namespace labels = %v with every namespace list refused, want none", got)
		}
		if got := labelsOnPoll(t, m); got != nil {
			t.Errorf("namespace labels on the second poll = %v, want none", got)
		}
		if refused.Load() != 2 {
			t.Errorf("%d namespace lists in two polls, want each poll to list again while none succeeded", refused.Load())
		}
		if n := logs.FilterMessageSnippet(keeping).Len(); n != 2 {
			t.Errorf("%d warnings saying %q, want one per refused list: %v", n, keeping, logs.All())
		}
	})
}

func TestMetadata_DefaultsSendNoAnnotationsOrNamespaceLabels(t *testing.T) {
	m := startMetadata(t, &config.Config{},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "a", Labels: map[string]string{"x": "y"}}},
		runningPod("a", "p", "n1", nil, map[string]string{"app": "p"}, map[string]string{"owner": "me"}, corev1.Container{Name: "c"}),
	)
	pods, err := m.Pods(context.Background())
	if err != nil || len(pods) != 1 {
		t.Fatalf("pods = %v, %v", pods, err)
	}
	if pods[0].Annotations != nil || pods[0].NamespaceLabels != nil {
		t.Errorf("defaults sent %v %v", pods[0].Annotations, pods[0].NamespaceLabels)
	}
	if pods[0].Labels["app"] != "p" {
		t.Errorf("labels = %v", pods[0].Labels)
	}
}

func TestMetadata_LabelAllowlist(t *testing.T) {
	m := startMetadata(t, &config.Config{AllowedLabels: []string{"team"}},
		runningPod("a", "p", "n1", nil, map[string]string{"app": "p", "team": "core"}, nil, corev1.Container{Name: "c"}),
	)
	pods, err := m.Pods(context.Background())
	if err != nil || len(pods) != 1 {
		t.Fatalf("pods = %v, %v", pods, err)
	}
	if len(pods[0].Labels) != 1 || pods[0].Labels["team"] != "core" {
		t.Errorf("labels = %v", pods[0].Labels)
	}
}

// manyLabels returns n labels with short keys and values, named so that sorted order is index
// order.
func manyLabels(n int) map[string]string {
	m := make(map[string]string, n)
	for i := range n {
		m[fmt.Sprintf("example.com/l%03d", i)] = "v"
	}
	return m
}

func dropped(t *testing.T, mapName string) float64 {
	t.Helper()
	return testutil.ToFloat64(metrics.MapEntriesDropped.WithLabelValues(mapName))
}

func assertFitsTheAPI(t *testing.T, what string, m map[string]string) {
	t.Helper()
	if len(m) > v1.MaxMapEntries {
		t.Errorf("%s has %d entries, over the API's %d", what, len(m), v1.MaxMapEntries)
	}
	for k, v := range m {
		if len(utf16.Encode([]rune(k))) > v1.MaxMapKeyLength || len(utf16.Encode([]rune(v))) > v1.MaxMapValueLength {
			t.Errorf("%s entry %q is over the API's length caps", what, k)
		}
	}
}

func TestConvertNode_TrimsLabelsToTheAPICapsDeterministically(t *testing.T) {
	labels := manyLabels(200)
	tooLongKey := "example.com/" + strings.Repeat("k", v1.MaxMapKeyLength)
	labels[tooLongKey] = "v"
	tooLongValue := "example.com/a-too-long-value"
	labels[tooLongValue] = strings.Repeat("v", v1.MaxMapValueLength+1)
	// 1024 runes outside the Basic Multilingual Plane are 2048 UTF-16 code units: the API refuses it.
	astral := "example.com/a-astral-value"
	labels[astral] = strings.Repeat("\U0001F600", v1.MaxMapValueLength)
	// 1024 two-byte runes are 2048 bytes but 1024 code units: the API accepts it.
	accented := "example.com/a-accented-value"
	labels[accented] = strings.Repeat("é", v1.MaxMapValueLength)
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:        "gpu-1",
		Labels:      labels,
		Annotations: map[string]string{v1.AnnotationVCPUHourlyRate: strings.Repeat("9", v1.MaxMapValueLength+1)},
	}}

	before, beforeAnnotations := dropped(t, "node_labels"), dropped(t, "node_annotations")
	got := ConvertNode(node)

	assertFitsTheAPI(t, "node labels", got.Labels)
	if len(got.Labels) != v1.MaxMapEntries {
		t.Fatalf("kept %d labels, want the first %d that fit", len(got.Labels), v1.MaxMapEntries)
	}
	if got.Labels[accented] == "" {
		t.Error("a value within the cap in UTF-16 code units was dropped for its byte length")
	}
	for _, k := range []string{tooLongKey, tooLongValue, astral} {
		if _, ok := got.Labels[k]; ok {
			t.Errorf("label %q over the length caps was kept", k)
		}
	}
	if _, ok := got.Labels["example.com/l126"]; !ok {
		t.Error("the 127th label in sorted order was dropped; trimming must keep the first that fit")
	}
	if _, ok := got.Labels["example.com/l127"]; ok {
		t.Error("a label past the first 128 that fit was kept")
	}
	if again := ConvertNode(node); !reflect.DeepEqual(again.Labels, got.Labels) {
		t.Error("trimming is not deterministic")
	}
	if d := dropped(t, "node_labels") - before; d != 2*(float64(len(labels))-v1.MaxMapEntries) {
		t.Errorf("node_labels drops = %v, want %d per conversion", d, len(labels)-v1.MaxMapEntries)
	}
	if got.Annotations != nil || dropped(t, "node_annotations")-beforeAnnotations != 2 {
		t.Errorf("annotations = %v, want the over-long rate dropped and counted", got.Annotations)
	}
}

func TestMetadata_PodsTrimLabelMapsToTheAPICaps(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "shop", Labels: manyLabels(200)}}
	pod := runningPod("shop", "web-1", "n1", nil, manyLabels(200), map[string]string{"owner": strings.Repeat("o", 50)},
		corev1.Container{Name: "web"})

	for _, tc := range []struct {
		name string
		cfg  *config.Config
	}{
		{"every label", &config.Config{AllowedAnnotations: []string{"owner"}, CollectNamespaceLabels: true}},
		{"allowlisted labels", &config.Config{AllowedLabels: slices.Collect(maps.Keys(manyLabels(200))), CollectNamespaceLabels: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			podBefore, nsBefore := dropped(t, "pod_labels"), dropped(t, "namespace_labels")
			m := startMetadata(t, tc.cfg, ns, pod)
			pods, err := m.Pods(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if len(pods) != 1 {
				t.Fatalf("pods = %d, want 1", len(pods))
			}
			got := pods[0]
			assertFitsTheAPI(t, "pod labels", got.Labels)
			assertFitsTheAPI(t, "namespace labels", got.NamespaceLabels)
			if len(got.Labels) != v1.MaxMapEntries || len(got.NamespaceLabels) != v1.MaxMapEntries {
				t.Fatalf("kept %d pod and %d namespace labels, want %d each", len(got.Labels), len(got.NamespaceLabels), v1.MaxMapEntries)
			}
			if d := dropped(t, "pod_labels") - podBefore; d != 72 {
				t.Errorf("pod_labels drops = %v, want 72", d)
			}
			if d := dropped(t, "namespace_labels") - nsBefore; d != 72 {
				t.Errorf("namespace_labels drops = %v, want 72", d)
			}
		})
	}
}

func TestNewClient_BuildsAClientOrReportsWhyNot(t *testing.T) {
	if c, err := NewClient(&rest.Config{Host: "https://10.0.0.1:443"}, &config.Config{}); err != nil || c == nil {
		t.Fatalf("NewClient = %v, %v; want a client", c, err)
	}
	if _, err := NewClient(&rest.Config{Host: "https://10.0.0.1:443", TLSClientConfig: rest.TLSClientConfig{CAFile: filepath.Join(t.TempDir(), "missing-ca.crt")}}, &config.Config{}); err == nil {
		t.Fatal("NewClient accepted an unreadable CA file")
	}
}

func TestMetadata_PodsCollectNativeSidecarsAndNoOtherInitContainers(t *testing.T) {
	always, never := corev1.ContainerRestartPolicyAlways, corev1.ContainerRestartPolicy("Never")
	requests := func(cpu, mem string) corev1.ResourceRequirements {
		return corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}}
	}
	app := corev1.Container{Name: "app", Resources: requests("500m", "256Mi")}
	sidecar := corev1.Container{Name: "mesh-proxy", RestartPolicy: &always, Resources: requests("100m", "64Mi")}
	migrate := corev1.Container{Name: "migrate", Resources: requests("1", "1Gi")}
	oneShot := corev1.Container{Name: "fetch", RestartPolicy: &never, Resources: requests("200m", "128Mi")}
	withInit := func(p *corev1.Pod, init ...corev1.Container) *corev1.Pod {
		p.Spec.InitContainers = init
		return p
	}
	appSpec := ContainerSpec{Name: "app", CPURequestCores: 0.5, MemoryRequestBytes: 256 << 20}
	sidecarSpec := ContainerSpec{Name: "mesh-proxy", CPURequestCores: 0.1, MemoryRequestBytes: 64 << 20}

	m := startMetadata(t, &config.Config{},
		runningPod("shop", "regular", "n1", nil, nil, nil, app),
		withInit(runningPod("shop", "sidecar", "n1", nil, nil, nil, app), sidecar),
		withInit(runningPod("shop", "plain-init", "n1", nil, nil, nil, app), migrate),
		withInit(runningPod("shop", "not-always", "n1", nil, nil, nil, app), oneShot),
		withInit(runningPod("shop", "both", "n1", nil, nil, nil, app), migrate, sidecar, oneShot),
	)
	want := map[string][]ContainerSpec{
		"regular":    {appSpec},
		"sidecar":    {appSpec, sidecarSpec},
		"plain-init": {appSpec},
		"not-always": {appSpec},
		"both":       {appSpec, sidecarSpec},
	}

	pods, err := m.Pods(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(pods) != len(want) {
		t.Fatalf("pods = %+v, want %d", pods, len(want))
	}
	usage := map[ContainerKey]ContainerUsage{}
	for _, p := range pods {
		if got := slices.SortedFunc(slices.Values(p.Specs), func(a, b ContainerSpec) int { return strings.Compare(a.Name, b.Name) }); !reflect.DeepEqual(got, want[p.Name]) {
			t.Errorf("pod %s specs = %+v, want %+v", p.Name, got, want[p.Name])
		}
		for _, c := range []string{"app", "mesh-proxy", "migrate", "fetch"} {
			usage[ContainerKey{p.Namespace, p.Name, c}] = ContainerUsage{CPUCores: 0.2, HasCPU: true, MemoryBytes: 32 << 20}
		}
	}

	a := NewAggregator("c", "0.2.0", "id", 10*time.Second, t0)
	a.Observe(obsAt(t0, []string{"n1"}, pods, usage))
	a.Observe(obsAt(t0.Add(10*time.Second), []string{"n1"}, pods, usage))
	r, ok := a.Finish(t0.Add(10 * time.Second))
	if !ok {
		t.Fatal("the window saw nothing")
	}
	for name, specs := range want {
		p := findPod(r, name, "n1")
		if p == nil {
			t.Errorf("pod %s missing from the report", name)
			continue
		}
		var got []string
		for _, c := range p.Containers {
			got = append(got, c.Name)
			if !near(c.ObservedSeconds, 10) || !near(c.CPUUsageCoreSeconds, 2) {
				t.Errorf("pod %s container %s = %+v, want 10s observed at 0.2 cores", name, c.Name, c)
			}
		}
		var names []string
		for _, s := range specs {
			names = append(names, s.Name)
		}
		if !slices.Equal(got, names) {
			t.Errorf("pod %s reports containers %v, want %v", name, got, names)
		}
	}
}

func TestConvertNode_ReadsEachGPUResourceFamily(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-1"},
		Status: corev1.NodeStatus{
			Capacity: corev1.ResourceList{
				corev1.ResourceCPU:                     resource.MustParse("32"),
				corev1.ResourceMemory:                  resource.MustParse("256Gi"),
				corev1.ResourcePods:                    resource.MustParse("110"),
				"nvidia.com/gpu":                       resource.MustParse("2"),
				"nvidia.com/mig-1g.5gb":                resource.MustParse("7"),
				"nvidia.com/mig-3g.20gb":               resource.MustParse("2"),
				"nvidia.com/gpu.shared":                resource.MustParse("16"),
				"amd.com/gpu":                          resource.MustParse("4"),
				"gpu.intel.com/i915":                   resource.MustParse("1"),
				"hugepages-2Mi":                        resource.MustParse("0"),
				corev1.ResourceName("nvidia.com/mig-"): resource.MustParse("1"),
			},
		},
	}

	n := ConvertNode(node)

	want := map[string]int{
		"nvidia.com/gpu": 2, "nvidia.com/mig-1g.5gb": 7, "nvidia.com/mig-3g.20gb": 2, "nvidia.com/gpu.shared": 16, "amd.com/gpu": 4,
	}
	if !reflect.DeepEqual(n.GPUResources, want) {
		t.Errorf("gpu_resources = %v, want %v", n.GPUResources, want)
	}
	if n.CapacityGPU != 2 {
		t.Errorf("capacity_gpu = %d, want the nvidia.com/gpu count, 2", n.CapacityGPU)
	}
	if cpuOnly := ConvertNode(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "cpu-1"}}); cpuOnly.GPUResources != nil {
		t.Errorf("a node without GPUs sends gpu_resources %v", cpuOnly.GPUResources)
	}
}

func TestConvertNode_ForwardsGPULabelsPastTheLabelCap(t *testing.T) {
	labels := make(map[string]string, 200)
	for i := range 195 {
		// Node Feature Discovery writes dozens of these, and they sort before nvidia.com/.
		labels[fmt.Sprintf("feature.node.kubernetes.io/cpu-%03d", i)] = "true"
	}
	gpuLabels := map[string]string{
		v1.LabelMIGStrategy: "single",
		v1.LabelGPUProduct:  "NVIDIA-A100-SXM4-40GB-MIG-1g.5gb",
		v1.LabelGPUCount:    "7",
		v1.LabelGPUReplicas: "1",
		v1.LabelGPUSlicesGI: "1",
	}
	maps.Copy(labels, gpuLabels)
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-1", Labels: labels}}

	n := ConvertNode(node)

	if len(n.Labels) != v1.MaxMapEntries {
		t.Fatalf("labels = %d entries, want the cap %d", len(n.Labels), v1.MaxMapEntries)
	}
	if _, ok := n.Labels[v1.LabelGPUProduct]; ok {
		t.Fatalf("the test needs the GPU labels to sort past the label cap")
	}
	if !reflect.DeepEqual(n.GPULabels, gpuLabels) {
		t.Errorf("gpu_labels = %v, want %v", n.GPULabels, gpuLabels)
	}
	if plain := ConvertNode(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n", Labels: map[string]string{"team": "core"}}}); plain.GPULabels != nil {
		t.Errorf("a node without GPU labels sends gpu_labels %v", plain.GPULabels)
	}
}

func TestContainerSpec_RequestsEachGPUResourceFamily(t *testing.T) {
	for _, tc := range []struct {
		name         string
		resources    corev1.ResourceRequirements
		wantRequest  int
		wantRequests map[string]int
	}{
		{
			name: "each family, a request before its limit",
			resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1"), "nvidia.com/mig-1g.5gb": resource.MustParse("2")},
				Limits: corev1.ResourceList{
					"nvidia.com/gpu": resource.MustParse("3"), "nvidia.com/mig-1g.5gb": resource.MustParse("2"),
					"nvidia.com/gpu.shared": resource.MustParse("1"), "amd.com/gpu": resource.MustParse("2"),
				},
			},
			wantRequest:  1,
			wantRequests: map[string]int{"nvidia.com/gpu": 1, "nvidia.com/mig-1g.5gb": 2, "nvidia.com/gpu.shared": 1, "amd.com/gpu": 2},
		},
		{
			name:         "a limit alone",
			resources:    corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/mig-3g.40gb": resource.MustParse("1")}},
			wantRequests: map[string]int{"nvidia.com/mig-3g.40gb": 1},
		},
		{
			name: "no GPU",
			resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m"), "gpu.intel.com/i915": resource.MustParse("1")},
				Limits:   corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("0")},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := containerSpec(&corev1.Container{Name: "trainer", Resources: tc.resources})
			if spec.GPURequest != tc.wantRequest {
				t.Errorf("gpu_request = %d, want %d", spec.GPURequest, tc.wantRequest)
			}
			if !reflect.DeepEqual(spec.GPURequests, tc.wantRequests) {
				t.Errorf("gpu_requests = %#v, want %#v", spec.GPURequests, tc.wantRequests)
			}
		})
	}
}

func TestConvertNode_GPUMapsWithinTheAPIsCaps(t *testing.T) {
	capacity := corev1.ResourceList{}
	for i := range v1.MaxGPUMapEntries + 4 {
		capacity[corev1.ResourceName(fmt.Sprintf("nvidia.com/mig-%dg.%dgb", i+1, 5*(i+1)))] = resource.MustParse("1")
	}
	// Both sort first, so only the guards keep them out.
	capacity["amd.com/gpu"] = *resource.NewQuantity(v1.MaxGPUUnits+1, resource.DecimalSI)
	long := corev1.ResourceName("nvidia.com/mig-0" + strings.Repeat("0", v1.MaxGPUResourceNameLength))
	capacity[long] = resource.MustParse("1")

	n := ConvertNode(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-1"}, Status: corev1.NodeStatus{Capacity: capacity}})

	var names []string
	for name := range capacity {
		if s := string(name); s != string(long) && s != "amd.com/gpu" {
			names = append(names, s)
		}
	}
	slices.Sort(names)
	want := map[string]int{}
	for _, name := range names[:v1.MaxGPUMapEntries] {
		want[name] = 1
	}
	if !reflect.DeepEqual(n.GPUResources, want) {
		t.Errorf("gpu_resources = %v, want the first %d fitting names in order: %v", n.GPUResources, v1.MaxGPUMapEntries, want)
	}
}

// The pod cache is cluster-wide, so what one namespace's pods carry must not grow it without
// bound: it keeps per pod only the labels a report can send, the same ones a report keeps, and
// counts the rest as dropped each time a report reads the pod, as it did when the report trimmed.
func TestMetadata_PodCacheKeepsNoMoreLabelsThanAReportSends(t *testing.T) {
	labels := manyLabels(5000)
	labels["example.com/a-long-value"] = strings.Repeat("v", v1.MaxMapValueLength+1)
	labels[strings.Repeat("k", v1.MaxMapKeyLength+1)] = "v"
	pod := runningPod("tenant", "heavy", "n1", nil, labels, nil, corev1.Container{Name: "c"})

	before := dropped(t, "pod_labels")
	m := startMetadata(t, &config.Config{}, pod)

	for _, obj := range m.pods.List() {
		cached := obj.(*cachedPod)
		assertFitsTheAPI(t, "cached pod labels", cached.Labels)
		if len(cached.Labels) != v1.MaxMapEntries {
			t.Fatalf("cached %d labels, want the %d a report sends", len(cached.Labels), v1.MaxMapEntries)
		}
	}
	pods, err := m.Pods(context.Background())
	if err != nil || len(pods) != 1 {
		t.Fatalf("pods = %v, %v", pods, err)
	}
	if want := fitMap(labels, "test"); !maps.Equal(pods[0].Labels, want) {
		t.Errorf("a report sends other labels than it did when it trimmed at send time")
	}
	if d := dropped(t, "pod_labels") - before; d != float64(len(labels)-v1.MaxMapEntries) {
		t.Errorf("pod_labels drops = %v, want %d", d, len(labels)-v1.MaxMapEntries)
	}
	if _, err := m.Pods(context.Background()); err != nil {
		t.Fatal(err)
	}
	if d := dropped(t, "pod_labels") - before; d != float64(2*(len(labels)-v1.MaxMapEntries)) {
		t.Errorf("pod_labels drops after a second read = %v, want them counted again", d)
	}
}

// A pod with no more labels than a report holds keeps every one that fits and drops the over-long
// ones, counted once per read; an allowlist naming a key twice keeps and counts it once; a pod whose
// every label is over-long sends none.
func TestMetadata_PodCacheDropsOnlyTheLabelsThatDoNotFit(t *testing.T) {
	long := strings.Repeat("v", v1.MaxMapValueLength+1)
	for _, tc := range []struct {
		name    string
		cfg     *config.Config
		labels  map[string]string
		want    map[string]string
		dropped float64
	}{
		{"some over-long", &config.Config{}, map[string]string{"app": "web", "note": long, strings.Repeat("k", v1.MaxMapKeyLength+1): "v"},
			map[string]string{"app": "web"}, 2},
		{"an allowlist naming a key twice", &config.Config{AllowedLabels: []string{"app", "app", "team"}}, map[string]string{"app": "web", "team": "core", "other": "x"},
			map[string]string{"app": "web", "team": "core"}, 0},
		{"an allowlisted key twice, over-long", &config.Config{AllowedLabels: []string{"note", "note"}}, map[string]string{"note": long},
			nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := dropped(t, "pod_labels")
			m := startMetadata(t, tc.cfg, runningPod("shop", "web-1", "n1", nil, tc.labels, nil, corev1.Container{Name: "web"}))
			pods, err := m.Pods(context.Background())
			if err != nil || len(pods) != 1 {
				t.Fatalf("pods = %v, %v", pods, err)
			}
			if !maps.Equal(pods[0].Labels, tc.want) || (tc.want == nil) != (pods[0].Labels == nil) {
				t.Errorf("labels = %v, want %v", pods[0].Labels, tc.want)
			}
			if d := dropped(t, "pod_labels") - before; d != tc.dropped {
				t.Errorf("pod_labels drops = %v, want %v", d, tc.dropped)
			}
		})
	}
}

// Only a Running pod is sent, so the cache asks the API server for Running pods alone: pending,
// finished and failed pods, which a namespace tenant can create without bound, never reach it.
// Every page of the list and the watch carry the selector.
func TestMetadata_ListsAndWatchesRunningPodsOnly(t *testing.T) {
	var mu sync.Mutex
	var selectors []string
	record := func(s string) {
		mu.Lock()
		defer mu.Unlock()
		selectors = append(selectors, s)
	}
	served := &pagedPods{}
	for i := range listPageSize + 1 {
		served.pods = append(served.pods, *richPod(i))
	}
	_, _ = startMetadataWith(t, &config.Config{}, func(c *fake.Clientset) {
		c.PrependReactor("list", "pods", served.react)
		c.PrependWatchReactor("pods", func(action clienttesting.Action) (bool, watch.Interface, error) {
			record("watch " + action.(clienttesting.WatchActionImpl).WatchRestrictions.Fields.String())
			return false, nil, nil
		})
	})

	served.mu.Lock()
	calls := slices.Clone(served.calls)
	served.mu.Unlock()
	if len(calls) < 2 {
		t.Fatalf("listed in %d pages, want at least 2", len(calls))
	}
	for i, opts := range calls {
		if opts.FieldSelector != "status.phase=Running" {
			t.Errorf("list page %d asked with field selector %q, want status.phase=Running", i, opts.FieldSelector)
		}
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		mu.Lock()
		n := len(selectors)
		mu.Unlock()
		if n > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the pod informer never watched")
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for _, s := range selectors {
		if s != "watch status.phase=Running" {
			t.Errorf("watched pods with %q, want status.phase=Running", s)
		}
	}
}

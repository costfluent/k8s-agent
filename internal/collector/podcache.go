package collector

import (
	"slices"
	"unique"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	v1 "github.com/costfluent/k8s-agent/api/v1"
	"github.com/costfluent/k8s-agent/internal/config"
)

// cachedPod is all the agent keeps of a pod between polls: about a tenth of a decoded Pod. Its
// maps, strings and containers are shared with the observations and reports built from it, so
// it is never modified once stored.
type cachedPod struct {
	Namespace, Name, Node, Phase string
	OwnerKind, OwnerName         string
	Labels, Annotations          map[string]string
	// LabelsDropped counts the labels the agent may send that Labels leaves out to fit the API's
	// caps, which a report counts as dropped each time it reads the pod.
	LabelsDropped int
	Containers    []ContainerSpec
	// Claims names the claims the pod mounts; nil when none.
	Claims []string
}

func (p *cachedPod) GetObjectKind() schema.ObjectKind { return schema.EmptyObjectKind }

func (p *cachedPod) DeepCopyObject() runtime.Object {
	c := *p
	return &c
}

// GetObjectMeta gives the informer the namespace and name it keys the pod by.
func (p *cachedPod) GetObjectMeta() metav1.Object {
	return &metav1.ObjectMeta{Namespace: p.Namespace, Name: p.Name}
}

// cachedPodList is a page-built pod list the reflector stores item by item.
type cachedPodList struct {
	metav1.ListMeta
	Items []*cachedPod
}

func (l *cachedPodList) GetObjectKind() schema.ObjectKind { return schema.EmptyObjectKind }

func (l *cachedPodList) DeepCopyObject() runtime.Object {
	c := *l
	c.Items = slices.Clone(l.Items)
	return &c
}

// intern returns the one shared copy of s, so the label keys and values, namespaces and node names
// thousands of pods repeat are held once. Copies nothing references any more are collected.
func intern(s string) string { return unique.Make(s).Value() }

// cachePod keeps what the agent reads of p: where it runs, its phase, its controller, the labels
// and annotations it may send, and its containers' requests.
func (m *Metadata) cachePod(p *corev1.Pod) *cachedPod {
	c := &cachedPod{
		Namespace:   intern(p.Namespace),
		Name:        p.Name,
		Node:        intern(p.Spec.NodeName),
		Phase:       intern(string(p.Status.Phase)),
		Annotations: cachedAnnotations(p.Annotations, m.cfg.AllowedAnnotations),
		Claims:      podClaims(p),
	}
	c.Labels, c.LabelsDropped = m.cachedLabels(p.Labels)
	ref := metav1.GetControllerOf(p)
	if ref == nil && len(p.OwnerReferences) > 0 {
		ref = &p.OwnerReferences[0]
	}
	if ref != nil {
		c.OwnerKind, c.OwnerName = intern(ref.Kind), intern(ref.Name)
	}
	n := len(p.Spec.Containers)
	for i := range p.Spec.InitContainers {
		if isSidecar(&p.Spec.InitContainers[i]) {
			n++
		}
	}
	if n > 0 {
		c.Containers = make([]ContainerSpec, 0, n)
	}
	for i := range p.Spec.InitContainers {
		if isSidecar(&p.Spec.InitContainers[i]) {
			c.Containers = append(c.Containers, containerSpec(&p.Spec.InitContainers[i]))
		}
	}
	for i := range p.Spec.Containers {
		c.Containers = append(c.Containers, containerSpec(&p.Spec.Containers[i]))
	}
	return c
}

// podClaims names the claims p mounts: each persistentVolumeClaim volume's, and each generic
// ephemeral volume's as Kubernetes names it, <pod>-<volume>. Sorted, the first MaxClaimsPerPod, and
// nil when there is none; a name past the API's cap would refuse the whole report, so it is left out.
func podClaims(p *corev1.Pod) []string {
	var out []string
	for i := range p.Spec.Volumes {
		vol := &p.Spec.Volumes[i]
		var name string
		switch {
		case vol.PersistentVolumeClaim != nil:
			name = vol.PersistentVolumeClaim.ClaimName
		case vol.Ephemeral != nil:
			name = p.Name + "-" + vol.Name
		default:
			continue
		}
		if name != "" && utf16Len(name) <= v1.MaxNameLength {
			out = append(out, intern(name))
		}
	}
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)
	out = slices.Compact(out)
	return slices.Clip(out[:min(len(out), v1.MaxClaimsPerPod)])
}

// isSidecar reports a native sidecar: an init container that keeps running beside the pod's
// containers for the pod's whole life. Other init containers finish before the pod is Running.
func isSidecar(ct *corev1.Container) bool {
	return ct.RestartPolicy != nil && *ct.RestartPolicy == corev1.ContainerRestartPolicyAlways
}

func containerSpec(ct *corev1.Container) ContainerSpec {
	return ContainerSpec{
		Name:               intern(ct.Name),
		CPURequestCores:    cores(ct.Resources.Requests.Cpu()),
		MemoryRequestBytes: bytesOf(ct.Resources.Requests.Memory()),
		GPURequest:         gpuRequest(ct.Resources),
		GPURequests:        gpuCounts(ct.Resources.Requests, ct.Resources.Limits),
	}
}

// cachedLabels are the pod labels the agent may send (the allowlisted ones, or every label but the
// revision and ordinal ones) cut to the API's caps as fitMap cuts them, and how many it left out.
// The cache is cluster-wide and a namespace tenant chooses its pods' labels, so it holds no more of
// them than a report can carry.
func (m *Metadata) cachedLabels(l map[string]string) (map[string]string, int) {
	var keys []string
	if len(m.cfg.AllowedLabels) > 0 {
		for _, k := range m.cfg.AllowedLabels {
			// An allowlist may name a key twice; the pod carries it once.
			if _, ok := l[k]; ok && !slices.Contains(keys, k) {
				keys = append(keys, k)
			}
		}
	} else {
		for k := range l {
			if !noisePodLabels[k] {
				keys = append(keys, k)
			}
		}
	}
	if len(keys) == 0 {
		return nil, 0
	}
	if len(keys) > v1.MaxMapEntries {
		slices.Sort(keys)
	}
	out := make(map[string]string, min(len(keys), v1.MaxMapEntries))
	for _, k := range keys {
		if len(out) == v1.MaxMapEntries {
			break
		}
		if v := l[k]; utf16Len(k) <= v1.MaxMapKeyLength && utf16Len(v) <= v1.MaxMapValueLength {
			out[intern(k)] = intern(v)
		}
	}
	dropped := len(keys) - len(out)
	if len(out) == 0 {
		return nil, dropped
	}
	return out, dropped
}

func cachedAnnotations(a map[string]string, allowed []string) map[string]string {
	picked := pick(a, allowed, config.MaxAnnotationValueChars)
	for k, v := range picked {
		picked[k] = intern(v)
	}
	return picked
}

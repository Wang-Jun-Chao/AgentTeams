package server

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"time"

	v1beta1 "github.com/agentscope-ai/AgentTeams/agentteams-controller/api/v1beta1"
	"github.com/agentscope-ai/AgentTeams/agentteams-controller/internal/backend"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	typedcore "k8s.io/client-go/kubernetes/typed/core/v1"
)

type kubeMonitoring struct {
	core                  typedcore.CoreV1Interface
	namespace, controller string
}

// Only accept the main container of an allowlisted resource. Component Pods
// are outside the controller's agent-only informer cache.
func (k *kubeMonitoring) resolve(ctx context.Context, row monitoringTarget) (*corev1.Pod, string, error) {
	selector := labels.Set{}
	container := "worker" // also used by Manager Pods
	deployment := row.container
	switch row.Kind {
	case "manager", "worker":
		if row.ownerUID == "" {
			return nil, "", backend.ErrNotFound
		}
		if k.controller != "" {
			selector[v1beta1.LabelController] = k.controller
		}
		if row.Kind == "worker" {
			selector[v1beta1.LabelWorker] = row.Name
		} else {
			selector[v1beta1.LabelManager] = row.Name
		}
	case "component":
		container = row.Name
		switch row.Name {
		case "controller":
			selector["app.kubernetes.io/component"] = "controller"
			if k.controller != "" {
				deployment = k.controller
			}
		case "dashboard":
			selector["app"] = deployment
		default:
			return nil, "", backend.ErrNotFound
		}
	default:
		return nil, "", backend.ErrNotFound
	}
	pods, err := k.core.Pods(k.namespace).List(ctx, metav1.ListOptions{LabelSelector: selector.String()})
	if err != nil {
		return nil, "", err
	}
	var best *corev1.Pod
	bestReady := false
	for i := range pods.Items {
		p := &pods.Items[i]
		owner := metav1.GetControllerOf(p)
		if p.DeletionTimestamp != nil || owner == nil {
			continue
		}
		if row.Kind == "component" {
			hash := p.Labels["pod-template-hash"]
			if hash == "" || owner.Kind != "ReplicaSet" || owner.Name != deployment+"-"+hash {
				continue
			}
		} else if owner.UID != row.ownerUID || owner.Name != row.Name || !strings.EqualFold(owner.Kind, row.Kind) {
			continue
		}
		// During a rollout prefer a ready replica, then the newest one.
		ready := false
		for _, c := range p.Status.Conditions {
			if c.Type == corev1.PodReady {
				ready = c.Status == corev1.ConditionTrue
			}
		}
		if best == nil || (ready && !bestReady) || (ready == bestReady && best.CreationTimestamp.Before(&p.CreationTimestamp)) {
			best, bestReady = p, ready
		}
	}
	if best != nil {
		for _, c := range best.Spec.Containers {
			if c.Name == container {
				return best, container, nil
			}
		}
	}
	return nil, "", backend.ErrNotFound
}

func (k *kubeMonitoring) metrics(ctx context.Context, row monitoringTarget) (*backend.ContainerMetrics, error) {
	p, name, err := k.resolve(ctx, row)
	if err != nil {
		return nil, err
	}
	m := &backend.ContainerMetrics{State: strings.ToLower(string(p.Status.Phase))}
	for _, c := range p.Spec.Containers {
		if c.Name == name {
			if limit := c.Resources.Limits.Memory().Value(); limit > 0 {
				v := uint64(limit)
				m.MemoryLimitBytes = &v
			}
		}
	}
	for _, s := range p.Status.ContainerStatuses {
		if s.Name != name {
			continue
		}
		m.RestartCount = int(s.RestartCount)
		termination := s.LastTerminationState.Terminated
		switch {
		case s.State.Running != nil:
			m.State = "running"
			if !s.State.Running.StartedAt.IsZero() {
				m.StartedAt = &s.State.Running.StartedAt.Time
			}
		case s.State.Waiting != nil:
			m.State = "waiting"
		case s.State.Terminated != nil:
			m.State = "exited"
			termination = s.State.Terminated
			if !termination.StartedAt.IsZero() {
				m.StartedAt = &termination.StartedAt.Time
			}
		}
		if termination != nil {
			m.OOMKilled = termination.Reason == "OOMKilled"
			m.ExitCode = int(termination.ExitCode)
		}
		break
	}
	if m.State == "running" {
		k.readUsage(ctx, p.Name, name, m)
	}
	return m, nil
}

// Metrics Server can lag Pod startup or be absent. Preserve Pod status and
// log access and leave missing readings null instead of reporting zero.
func (k *kubeMonitoring) readUsage(ctx context.Context, pod, container string, m *backend.ContainerMetrics) {
	m.UsageError = "Resource usage unavailable"
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	data, err := k.core.RESTClient().Get().AbsPath("/apis/metrics.k8s.io/v1beta1/namespaces", k.namespace, "pods", pod).SetHeader("Accept", "application/json").Do(ctx).Raw()
	var sample struct {
		Timestamp  time.Time
		Containers []struct {
			Name  string
			Usage corev1.ResourceList
		}
	}
	if err != nil || json.Unmarshal(data, &sample) != nil {
		return
	}
	for _, c := range sample.Containers {
		if c.Name != container {
			continue
		}
		if cpu, ok := c.Usage[corev1.ResourceCPU]; ok && cpu.Sign() >= 0 {
			v := cpu.AsApproximateFloat64() * 100
			m.CPUPercent = &v
		}
		if mem, ok := c.Usage[corev1.ResourceMemory]; ok && mem.Sign() >= 0 {
			v := uint64(mem.Value())
			m.MemoryUsageBytes = &v
		}
		if !sample.Timestamp.IsZero() {
			m.SampledAt = &sample.Timestamp
		}
		if m.CPUPercent != nil && m.MemoryUsageBytes != nil {
			m.UsageError = ""
		}
		return
	}
}

func (k *kubeMonitoring) logs(ctx context.Context, row monitoringTarget, tail int, since time.Time) (*backend.ContainerLogs, error) {
	p, name, err := k.resolve(ctx, row)
	if err != nil {
		return nil, err
	}
	const maxBytes = 1 << 20
	lines, limit := int64(tail), int64(maxBytes+1)
	opts := &corev1.PodLogOptions{Container: name, TailLines: &lines, LimitBytes: &limit}
	if !since.IsZero() {
		t := metav1.NewTime(since)
		opts.SinceTime = &t
	}
	stream, err := k.core.Pods(k.namespace).GetLogs(p.Name, opts).Stream(ctx)
	if apierrors.IsNotFound(err) {
		return nil, backend.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	data, err := io.ReadAll(io.LimitReader(stream, limit))
	if err != nil {
		return nil, err
	}
	return &backend.ContainerLogs{Text: string(data[:min(len(data), maxBytes)]), Truncated: len(data) > maxBytes}, nil
}

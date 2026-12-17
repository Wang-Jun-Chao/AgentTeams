package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	v1beta1 "github.com/agentscope-ai/AgentTeams/agentteams-controller/api/v1beta1"
	"github.com/agentscope-ai/AgentTeams/agentteams-controller/internal/backend"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	kfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestMonitoringKubeSnapshotAndLogs(t *testing.T) {
	const pods = "/api/v1/namespaces/team/pods"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Errorf("unexpected method %s", r.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case pods:
			if r.URL.Query().Get("labelSelector") != "agentteams.io/controller=release,agentteams.io/worker=alice" {
				t.Error("missing label scope")
			}
			io.WriteString(w, `{"kind":"PodList","apiVersion":"v1","items":[{
    "metadata":{"name":"worker-alice","namespace":"team","ownerReferences":[{"kind":"Worker","name":"alice","uid":"uid1","controller":true}]},
    "spec":{"containers":[{"name":"worker","resources":{"limits":{"memory":"1Gi"}}}]},
    "status":{"containerStatuses":[{"name":"worker","restartCount":2,"state":{"running":{"startedAt":"2026-01-01T10:00:00Z"}},"lastState":{"terminated":{"reason":"OOMKilled","exitCode":137}}}]}
   }]}`)
		case "/apis/metrics.k8s.io/v1beta1/namespaces/team/pods/worker-alice":
			io.WriteString(w, `{"timestamp":"2026-01-01T11:00:00Z","containers":[{"name":"sidecar","usage":{"cpu":"1"}},{"name":"worker","usage":{"cpu":"125000000n","memory":"1024Ki"}}]}`)
		case pods + "/worker-alice/log":
			q := r.URL.Query()
			if q.Get("container") != "worker" || q.Get("tailLines") != "20" || q.Get("sinceTime") != "2026-01-01T10:00:00Z" || q.Get("limitBytes") != "1048577" {
				t.Errorf("bad log query %v", q)
			}
			w.Header().Set("Content-Type", "text/plain")
			io.WriteString(w, "ok password=hidden\n")
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	cs, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	worker := &v1beta1.Worker{ObjectMeta: metav1.ObjectMeta{Name: "alice", UID: "uid1", Namespace: "team", Labels: map[string]string{v1beta1.LabelController: "release"}}}
	c := fake.NewClientBuilder().WithScheme(newProjectTestScheme(t)).WithObjects(worker).Build()
	h := newMonitoringHandler(ServerDeps{Client: c, K8sClient: cs, Namespace: "team", ControllerName: "release", KubeMode: "incluster"})
	w := httptest.NewRecorder()
	h.snapshot(w, httptest.NewRequest("GET", "/monitoring?search=alice", nil))
	var out struct{ Items []monitoringTarget }
	if json.Unmarshal(w.Body.Bytes(), &out) != nil || len(out.Items) != 1 || out.Items[0].Availability != "available" {
		t.Fatal(w.Body.String())
	}
	m := out.Items[0].Metrics
	if m == nil || m.State != "running" || m.RestartCount != 2 || !m.OOMKilled || m.ExitCode != 137 || m.StartedAt == nil || m.SampledAt == nil || m.CPUPercent == nil || *m.CPUPercent != 12.5 || m.MemoryUsageBytes == nil || *m.MemoryUsageBytes != 1<<20 || m.MemoryLimitBytes == nil || *m.MemoryLimitBytes != 1<<30 || m.UsageError != "" {
		t.Fatal(w.Body.String())
	}
	r := httptest.NewRequest("GET", "/logs?tail=20&since=2026-01-01T10:00:00Z", nil)
	r.SetPathValue("kind", "worker")
	r.SetPathValue("name", "alice")
	w = httptest.NewRecorder()
	h.logs(w, r)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "[REDACTED]") || strings.Contains(w.Body.String(), "hidden") {
		t.Fatal(w.Body.String())
	}
}

func TestMonitoringKubeRolloutAndOwnership(t *testing.T) {
	controller := true
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "old", Labels: map[string]string{"app": "dev-dashboard", "pod-template-hash": "abc"}, OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "dev-dashboard-abc", Controller: &controller}}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "dashboard"}}},
		Status:     corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
	next := p.DeepCopy()
	next.Name = "next"
	next.CreationTimestamp = metav1.Now()
	next.Status.Conditions = nil
	foreign := p.DeepCopy()
	foreign.Name = "foreign"
	foreign.CreationTimestamp = metav1.Now()
	foreign.OwnerReferences[0].Name = "dev-dashboard-other-abc"
	stale := p.DeepCopy()
	stale.Name = "stale"
	stale.Labels = map[string]string{v1beta1.LabelManager: "default"}
	stale.OwnerReferences[0] = metav1.OwnerReference{Kind: "Manager", Name: "default", UID: "old", Controller: &controller}
	stale.Spec.Containers[0].Name = "worker"
	k := &kubeMonitoring{core: kfake.NewSimpleClientset(p, next, foreign, stale).CoreV1(), namespace: "team"}
	got, _, err := k.resolve(context.Background(), monitoringTarget{Kind: "component", Name: "dashboard", container: "dev-dashboard"})
	if err != nil || got.Name != "old" {
		t.Fatalf("wrong ready replica: %v %v", got, err)
	}
	_, _, err = k.resolve(context.Background(), monitoringTarget{Kind: "manager", Name: "default", ownerUID: "new"})
	if !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("stale owner accepted: %v", err)
	}
}

func TestMonitoringKubeAbsentMetrics(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/apis/") {
			http.Error(w, "private detail", 403)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"kind":"PodList","apiVersion":"v1","items":[{
   "metadata":{"name":"ctrl-pod","labels":{"pod-template-hash":"abc"},"ownerReferences":[{"kind":"ReplicaSet","name":"release-controller-abc","controller":true}]},
   "spec":{"containers":[{"name":"controller"}]},"status":{"phase":"Running"}
  }]}`)
	}))
	defer srv.Close()
	cs, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	k := &kubeMonitoring{core: cs.CoreV1(), namespace: "team", controller: "release-controller"}
	m, err := k.metrics(context.Background(), monitoringTarget{Kind: "component", Name: "controller", container: "agentteams-controller"})
	if err != nil || m.State != "running" || m.CPUPercent != nil || m.MemoryUsageBytes != nil || m.MemoryLimitBytes != nil || m.UsageError != "Resource usage unavailable" {
		t.Fatalf("unexpected fallback: %+v %v", m, err)
	}
}

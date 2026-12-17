package skillscan

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestK8sScanTargetsRunningManager(t *testing.T) {
	manager := qwenpawManager()
	manager.UID = "current"
	cfg := Config{Namespace: manager.Namespace, RESTConfig: &rest.Config{}, Client: fake.NewClientBuilder().WithScheme(managerScheme(t)).WithObjects(manager).Build()}
	yes := true
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: cfg.ResourcePrefix.ManagerPodName(manager.Name), Namespace: manager.Namespace,
		OwnerReferences: []metav1.OwnerReference{{Controller: &yes, Kind: "Manager", Name: manager.Name, UID: manager.UID}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	cfg.K8sClient = kubefake.NewSimpleClientset(pod)
	name, cmd, err := (&k8sBackend{cfg}).command(context.Background())
	if err != nil || name != pod.Name || len(cmd) != 5 || cmd[0] != "/opt/venv/qwenpaw/bin/python" || cmd[3] != streamProbe || cmd[4] != probeScript {
		t.Fatalf("bad scan target %q: %v", name, err)
	}
	for _, change := range []func(*corev1.Pod){
		func(p *corev1.Pod) { p.OwnerReferences[0].UID = "previous" },
		func(p *corev1.Pod) { p.OwnerReferences = nil },
		func(p *corev1.Pod) { p.Status.Phase = corev1.PodPending },
	} {
		p := pod.DeepCopy()
		change(p)
		cfg.K8sClient = kubefake.NewSimpleClientset(p)
		if _, _, err := (&k8sBackend{cfg}).command(context.Background()); err == nil {
			t.Fatal("accepted unavailable or unowned Manager pod")
		}
	}
}

func TestK8sScanRejectsInvalidPathsBeforeExec(t *testing.T) {
	for _, path := range []string{"", ".", "../x", "/x", "a/../x", "a\\b", "a\x00b"} {
		if _, err := (&k8sBackend{}).Run(context.Background(), "skill", map[string][]byte{path: []byte("x")}); err == nil || !strings.Contains(err.Error(), "invalid skill path") {
			t.Errorf("path %q: %v", path, err)
		}
	}
}

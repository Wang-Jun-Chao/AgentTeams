package skillscan

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"
)

type k8sBackend struct{ cfg Config }

// Keep user data off the exec URL. Only the fixed probe is executed. The
// scratch directory is private and removed even when the scanner fails.
const streamProbe = `
import base64, json, subprocess, sys, tempfile
from pathlib import Path
payload = json.load(sys.stdin)
with tempfile.TemporaryDirectory(prefix="skillscan-") as tmp:
    root = Path(tmp) / "skill"
    verdict = Path(tmp) / "verdict.json"
    for key, data in payload["files"].items():
        path = root / key
        if not path.resolve().is_relative_to(root):
            raise ValueError("invalid skill path")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(base64.b64decode(data, validate=True))
    subprocess.run([sys.executable, "-I", "-c", sys.argv[1], str(root), payload["name"], str(verdict)],
                   check=True, timeout=70, stdout=sys.stderr)
    print(verdict.read_text())
`

func (b *k8sBackend) command(ctx context.Context) (string, []string, error) {
	cfg := b.cfg
	if cfg.K8sClient == nil || cfg.Namespace == "" || cfg.RESTConfig == nil {
		return "", nil, errors.New("Kubernetes skill scanner is not configured")
	}
	manager, err := scanManager(ctx, cfg)
	if err != nil {
		return "", nil, err
	}
	name := cfg.ResourcePrefix.ManagerPodName(manager.Name)
	pod, err := cfg.K8sClient.CoreV1().Pods(cfg.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", nil, fmt.Errorf("resolve scanner pod: %w", err)
	}
	owner := metav1.GetControllerOf(pod)
	if manager.UID == "" || owner == nil || owner.Kind != "Manager" || owner.UID != manager.UID || owner.Name != manager.Name || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
		return "", nil, errors.New("no running scanner pod owned by the selected Manager")
	}
	python := "/opt/venv/qwenpaw/bin/python"
	if manager.Spec.Runtime == "codex" {
		python = "/opt/venv/bin/python"
	}
	return name, []string{python, "-I", "-c", streamProbe, probeScript}, nil
}

func (b *k8sBackend) Run(ctx context.Context, name string, files map[string][]byte) (string, error) {
	if len(files) == 0 {
		return "", errors.New("empty skill package")
	}
	for path := range files {
		if !fs.ValidPath(path) || path == "." || strings.ContainsAny(path, "\\\x00") {
			return "", errors.New("invalid skill path")
		}
	}
	pod, cmd, err := b.command(ctx)
	if err != nil {
		return "", err
	}
	payload, err := json.Marshal(struct {
		Name  string            `json:"name"`
		Files map[string][]byte `json:"files"`
	}{name, files})
	if err != nil {
		return "", err
	}
	req := b.cfg.K8sClient.CoreV1().RESTClient().Post().Namespace(b.cfg.Namespace).Resource("pods").Name(pod).SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{Container: "worker", Command: cmd, Stdin: true, Stdout: true, Stderr: true}, scheme.ParameterCodec)
	executor, err := remotecommand.NewSPDYExecutor(b.cfg.RESTConfig, http.MethodPost, req.URL())
	if err != nil {
		return "", fmt.Errorf("prepare Manager scan: %w", err)
	}
	var out bytes.Buffer
	if err := executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: bytes.NewReader(payload), Stdout: &out, Stderr: io.Discard}); err != nil {
		return "", fmt.Errorf("Manager scan failed: %w", err)
	}
	if !json.Valid(out.Bytes()) {
		return "", errors.New("invalid Manager scan response")
	}
	return out.String(), nil
}

# Kubernetes manifests

Kustomize base + overlay. `kubectl apply -k` is built in; the YAML is not Helm-templated.

| Path                                | What                                                         |
| ----------------------------------- | ------------------------------------------------------------ |
| [`base/`](base)                     | Namespace, ConfigMap, frontend, inference worker             |
| [`overlays/local/`](overlays/local) | Adds Valkey, Temporal, control plane; patches in-cluster DNS |

GKE overlays are omitted on purpose. Cloud is a later overlay (images, resources, GPU tolerations), not a rewrite of `base`.

Local deploy:

```bash
make minikube-deploy
```

That is `kubectl apply -k k8s/overlays/local`. No PVC. No `LoadBalancer`. KServe model YAML lives in [`models/`](../models), not here.

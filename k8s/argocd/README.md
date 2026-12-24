# Argo CD (GitOps)

Each environment's cluster runs its own Argo CD, which deploys from this
repository. Nothing is applied by hand after bootstrap.

```
k8s/argocd/
  project.yaml        AppProject: what the apps may deploy, and where
  root-<env>.yaml     the one Application applied by hand (app of apps)
  apps/<env>/         the Applications the root app manages
```

Bootstrap a cluster once (pin `stable` to a release tag for prod):

    kubectl create namespace argocd
    kubectl apply -n argocd --server-side -f https://raw.githubusercontent.com/argoproj/argo-cd/stable/manifests/install.yaml
    kubectl apply -n argocd -f k8s/argocd/project.yaml -f k8s/argocd/root-dev.yaml

From then on:

| Environment | Tracks | Changes when |
|---|---|---|
| dev | `k8s/overlays/aws-dev` on `main` | CI's `promote-dev` job commits the new image tags after every green build of `main` |
| staging | `k8s/overlays/aws-staging` on `main` | a promotion PR (`make promote FROM=dev TO=staging`) is merged |
| prod | `k8s/overlays/aws-prod` on `main` | an approved promotion PR (`make promote FROM=staging TO=prod`) is merged |

`make promote` refuses to promote tags the source environment is not running
healthily (Argo CD's sync and health status), so a release that broke dev
never reaches staging.

Each environment also runs `monitoring-<env>` (kube-prometheus-stack:
Prometheus, Alertmanager, Grafana) and `loki-<env>`, from their Helm charts
under the `platform` project. The pipeline's scrape targets and alert rules
are in `k8s/monitoring`, generated from the same `infra/prometheus` files the
Compose stack loads. Chart versions are pinned to a major version (`77.*`,
`6.*`); pin exact versions before the first prod sync.

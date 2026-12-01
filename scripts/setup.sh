#!/usr/bin/env bash
# Usage: ./scripts/setup.sh   (defaults to https://github.com/Khushi894/dr-demo.git; override with REPO_URL=...)
set -euo pipefail
REPO_URL="${REPO_URL:-https://github.com/Khushi894/dr-demo.git}"

kind get clusters | grep -q '^gitops$' || kind create cluster --name gitops
kubectl create namespace argocd --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -n argocd --server-side -f \
  https://raw.githubusercontent.com/argoproj/argo-cd/stable/manifests/install.yaml
kubectl -n argocd rollout status deploy/argocd-server --timeout=300s
kubectl -n argocd rollout status deploy/argocd-repo-server --timeout=300s

# Poll Git every 30s instead of the default 3 min (demo only; use webhooks in prod)
kubectl -n argocd patch cm argocd-cm --type merge -p '{"data":{"timeout.reconciliation":"30s"}}'
kubectl -n argocd rollout restart deploy/argocd-repo-server
kubectl -n argocd rollout restart statefulset/argocd-application-controller
kubectl -n argocd rollout status statefulset/argocd-application-controller --timeout=180s

sed "s#repoURL: .*#repoURL: ${REPO_URL}#" argocd/application.yaml | kubectl apply -f -
echo "Waiting for sync..."
kubectl -n argocd wait --for=jsonpath='{.status.sync.status}'=Synced app/guestbook-dev --timeout=180s
kubectl -n guestbook get deploy,svc,pods

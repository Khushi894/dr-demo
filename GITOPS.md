# GitOps delivery with Argo CD

Git is the **single source of truth**. Argo CD runs in the cluster, continuously compares
the live state with what is declared in this repo, and reconciles any difference.

```
Developer ── PR/merge ──> Git (main) <── polls/webhook ── Argo CD ── apply/prune/self-heal ──> Kubernetes
```

## Layout
| Path | Purpose |
|---|---|
| `apps/guestbook/base` | Declarative Deployment + Service |
| `apps/guestbook/overlays/dev` | Environment overlay (namespace, replicas) |
| `argocd/application.yaml` | Argo CD `Application` with `automated: {prune, selfHeal}` |
| `scripts/setup.sh` | Creates kind cluster, installs Argo CD, registers the app |
| `scripts/demo.sh` | Triggers drift + Git changes and shows reconciliation |
| `.github/workflows/validate.yaml` | CI gate: render + schema-validate before merge |

## Prerequisites
`docker`, `kind`, `kubectl`, `git`, and a Git remote you can push to.

## Run it (inside your existing `dr-demo` repo)
```bash
git clone https://github.com/Khushi894/dr-demo.git && cd dr-demo
# copy apps/ argocd/ scripts/ .github/ GITOPS.md from this bundle into the repo root, then:
git add -A && git commit -m "add GitOps delivery (Argo CD + guestbook app)" && git push origin main

./scripts/setup.sh     # kind + Argo CD + registers the Application for this repo
./scripts/demo.sh      # drift + Git-change reconciliation demo (run from the repo clone; it pushes commits)
```
The existing DR files (`drill.py`, `node.py`, ...) are untouched; Argo CD only watches `apps/guestbook/overlays/dev`.
The repo is public, so Argo CD needs no credentials. `demo.sh` pushes to `main`, so you must be logged in to git with push rights.

Optional UI: `kubectl -n argocd port-forward svc/argocd-server 8080:443`, user `admin`,
password: `kubectl -n argocd get secret argocd-initial-admin-secret -o jsonpath='{.data.password}' | base64 -d`.

## What the demo proves
| Action | Mechanism | Expected result |
|---|---|---|
| `kubectl scale --replicas=5` | `selfHeal` | Reverted to 2 within seconds |
| `kubectl set image ...:1.26` | `selfHeal` | Reverted to the Git-pinned tag |
| `kubectl delete svc` | `selfHeal` | Service recreated |
| Edit replicas in Git, push | automated sync | Cluster converges to 3 (within poll interval, 30s here) |
| `git revert` | automated sync | Rollback with full audit trail |
| Delete a manifest from Git | `prune` | Resource removed from cluster |

## Key concepts for the report
- **Declarative**: manifests describe desired state, not steps.
- **Versioned and immutable**: every change is a commit (who/what/when/why); rollback = `git revert`.
- **Pulled automatically**: the in-cluster agent pulls, so CI needs no cluster credentials.
- **Continuously reconciled**: drift is detected and corrected, not just at deploy time.
- **Production notes**: use a webhook instead of polling, protect `main` with required PR review + the validate check, pin image tags/digests, and keep secrets out of Git (Sealed Secrets / External Secrets).

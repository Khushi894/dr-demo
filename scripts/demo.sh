#!/usr/bin/env bash
# Demonstrates automated reconciliation. Run after setup.sh.
set -uo pipefail
NS=guestbook
APP=guestbook-dev
step() { echo; echo "=== $* ==="; }
status() { kubectl -n argocd get app $APP -o custom-columns=SYNC:.status.sync.status,HEALTH:.status.health.status --no-headers; }
replicas() { kubectl -n $NS get deploy guestbook -o jsonpath='{.spec.replicas}'; }
wait_for() { # wait_for "<description>" "<command that succeeds when true>"
  for i in $(seq 1 60); do eval "$2" >/dev/null 2>&1 && { echo "  -> $1 (after ~$((i*2))s)"; return; }; sleep 2; done
  echo "  -> TIMEOUT waiting: $1"
}

step "0. Baseline: Git says replicas=2"
echo "cluster replicas: $(replicas) | $(status)"

step "1. DRIFT: kubectl scale to 5 (bypassing Git)"
kubectl -n $NS scale deploy guestbook --replicas=5
echo "cluster replicas now: $(replicas)"
wait_for "self-heal restored replicas to 2" '[ "$(replicas)" = "2" ]'
echo "cluster replicas: $(replicas) | $(status)"

step "2. DRIFT: kubectl set image to a different tag"
kubectl -n $NS set image deploy/guestbook web=nginxinc/nginx-unprivileged:1.26
wait_for "image reverted to Git-declared version" \
  'kubectl -n $NS get deploy guestbook -o jsonpath="{.spec.template.spec.containers[0].image}" | grep -q 1.27.2'

step "3. DRIFT: delete the Service"
kubectl -n $NS delete svc guestbook
wait_for "Service recreated" 'kubectl -n $NS get svc guestbook'

step "4. DRIFT: add an out-of-band ConfigMap (not in Git) -> pruned only if Argo owns it"
echo "  (Argo CD only prunes resources it tracks; unmanaged objects are shown as 'extraneous' but left alone.)"

step "5. GIT CHANGE (the legitimate path): replicas 2 -> 3"
sed -i 's/value: 2/value: 3/' apps/guestbook/overlays/dev/kustomization.yaml
git add -A && git commit -m "scale guestbook to 3 replicas" && git push
wait_for "cluster converged to Git (replicas=3)" '[ "$(replicas)" = "3" ]'
echo "cluster replicas: $(replicas) | $(status)"

step "6. ROLLBACK via git revert"
git revert --no-edit HEAD && git push
wait_for "cluster rolled back (replicas=2)" '[ "$(replicas)" = "2" ]'
echo "cluster replicas: $(replicas) | $(status)"

step "Audit trail from Git"
git --no-pager log --oneline -n 5

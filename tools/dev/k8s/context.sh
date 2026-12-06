# shellcheck shell=bash
# Sourced by up.sh, down.sh and load.sh (not run): these scripts work with the dev-us-east-0 cluster and with no other, whatever kubectl's
# current context is (it may be another, or none). There is no variable that changes it. After this file, `kubectl` in the script is a
# function that adds --context to every call, so no call can reach another cluster, and a script stops here when kubectl does not have the
# context (the credentials of the cluster are not in the kubeconfig).
context=dev-us-east-0

contexts=$(command kubectl config get-contexts -o name)
if ! grep -qx "$context" <<<"$contexts"; then
  echo "kubectl has no context named $context (kubectl config get-contexts -o name): these scripts use that cluster only" >&2
  exit 1
fi

kubectl() { command kubectl --context "$context" "$@"; }

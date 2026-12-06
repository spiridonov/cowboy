# shellcheck shell=bash
# Sourced by up.sh, down.sh and load.sh (not run), after context.sh: the namespace the scripts work in, and which of what is in it is
# Cowboy's. Every object Cowboy makes carries the label app.kubernetes.io/part-of=cowboy-dev (kustomization.yaml, and the secret and the
# k6 Job and ConfigMap the scripts make), and the scripts act on what has it and on nothing else.
#
# A namespace is one of:
#   new     there is none: up.sh makes it and labels it
#   own     up.sh made it (it has the label): down.sh deletes the namespace, and with it everything
#   shared  it was there before and holds other things (a Loki cell, say). It is used only when SHARED_NAMESPACE=1 says so. Nothing of it
#           is changed: not the namespace, not what is in it. up.sh adds Cowboy's objects, and stops if one of the names is taken;
#           down.sh deletes the objects that have the label, which are Cowboy's, and never the namespace.
ns=${NAMESPACE:-cowboy}
label_key=app.kubernetes.io/part-of
label_value=cowboy-dev
label=$label_key=$label_value
# the kinds Cowboy makes, that down.sh deletes in a shared namespace (the pods go with their owners)
# shellcheck disable=SC2034 # used by the scripts that source this file
owned_kinds=deployment,statefulset,service,job,configmap,secret,persistentvolumeclaim

# resolve_namespace sets ns_mode, and stops the script on a namespace it must not use
resolve_namespace() {
  local found part
  found=$(kubectl get namespace "$ns" --ignore-not-found -o name)
  if [ -z "$found" ]; then
    # shellcheck disable=SC2034
    ns_mode=new
    return
  fi
  part=$(kubectl get namespace "$ns" -o jsonpath='{.metadata.labels.app\.kubernetes\.io/part-of}')
  if [ "$part" = "$label_value" ]; then
    # shellcheck disable=SC2034
    ns_mode=own
  elif [ "${SHARED_NAMESPACE-}" = 1 ]; then
    # shellcheck disable=SC2034
    ns_mode=shared
  else
    echo "namespace $ns exists and is not Cowboy's (it has no label $label). To use it as it is, beside what it holds, run with" >&2
    echo "SHARED_NAMESPACE=1: then nothing in it is changed, and Cowboy's objects (they have the label) are the only ones the scripts delete." >&2
    echo "Or choose another namespace with NAMESPACE=..." >&2
    exit 1
  fi
}

# refuse_foreign OBJECT...: stops the script when any of the objects (kind/name) exists in the namespace and is not Cowboy's, which is what
# "replace it" would be. A read that fails, for want of the right to read, stops it too.
refuse_foreign() {
  local obj found taken=""
  for obj in "$@"; do
    found=$(kubectl -n "$ns" get "$obj" --ignore-not-found -o 'jsonpath={.metadata.name}|{.metadata.labels.app\.kubernetes\.io/part-of}')
    if [ -n "$found" ] && [ "${found#*|}" != "$label_value" ]; then
      taken+=" $obj"
    fi
  done
  if [ -n "$taken" ]; then
    echo "in namespace $ns, and not Cowboy's (no label $label), so left alone:$taken" >&2
    echo "Cowboy does not replace them: rename them or choose another namespace." >&2
    exit 1
  fi
}

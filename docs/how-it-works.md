# How it works

## Startup

1. **Claim** `<cluster>/` by writing the UID of the cluster's `kube-system` namespace to `<cluster>/_cluster-id.txt`. If the directory already holds another cluster's UID, pickle exits: two clusters with the same `PICKLE_CLUSTER` would delete each other's files. See [Committing](#committing).
2. **Discover** every resource type that supports `list` and `watch`, minus noise, subresources and `PICKLE_EXCLUDE`.
3. **Probe** each type with a 1-item `LIST`. Failures are skipped and listed in `<cluster>/_unreadable.txt` with the reason.
4. **Watch** each readable type cluster-wide, from now on. Types in `PICKLE_METADATA_WATCH` (Pods, ReplicaSets and Jobs by default) are watched and listed as metadata only: an object with an owner is skipped from its metadata alone, one without is read whole with a `GET`.
5. **Backfill** existing objects: one list per type across all namespaces, cluster-scoped types first, `PICKLE_PAGE_SIZE` per page with `PICKLE_PAGE_PAUSE` between pages, at most `PICKLE_QPS` requests per second. Objects in `PICKLE_EXCLUDE_NAMESPACES` are skipped. A list that outlives etcd's compaction window (its continue token expires) is redone namespace by namespace. A list that fails is retried after every other type, up to 5 times over about 5 minutes; a type that still fails is logged as `backfill incomplete`, and its existing objects are mirrored only when they change or after a restart. `_secrets-referenced.txt` files are written once the backfill is complete, never from a partial view.
6. **Clean up** files of objects deleted while pickle was down (only for fully listed types, so a permission hiccup never wipes files), and files of anything now excluded.
7. **Push** an `initial sync complete` commit.

Watches start before the backfill because a long backfill outlives etcd's compaction window (~5 minutes): a watch started afterwards would fail with `410 Gone`. Objects a watch already wrote are skipped by the backfill, since a backfill page is always older.

Afterwards:

- Watches reconnect every 30–60 minutes from the last seen resourceVersion. A reconnect is one request, not a relist.
- An expired watch (`410 Gone`) triggers a full relist of that type.
- Any change to a CustomResourceDefinition or APIService triggers a rediscovery 5 seconds later, so new CRDs are picked up within seconds and nothing polls for them. Set `PICKLE_REDISCOVERY_INTERVAL` to also rediscover on a timer.

Nothing runs on a timer while the cluster is quiet: no commit ticks and no discovery polling.

## Normalization

Kept: `apiVersion`, `kind`, `name`, `namespace`, `labels`, `annotations`, and the body.

| Removed | Why |
|---|---|
| `status` | runtime state |
| `uid`, `resourceVersion`, `generation`, `creationTimestamp`, `selfLink` | server-assigned |
| `managedFields` | used for the header, then dropped |
| `finalizers`, `ownerReferences` | would block deletes or point at missing UIDs |
| `last-applied-configuration` annotation | duplicate of the object |
| `argocd.argoproj.io/refresh` annotation, Application `operation` | one-shot Argo CD requests the controller clears |
| `deployment.kubernetes.io/revision`, `pv.kubernetes.io/*`, `volume.kubernetes.io/selected-node` | controller bookkeeping |
| Service `clusterIP(s)`, except `None` | allocated per cluster |
| PVC `volumeName`, PV `claimRef.uid` / `resourceVersion` | bound per cluster |

Fields the API server filled in with its own default are removed too, but only where the value is exactly that default, so applying the file gives back the same object: `dnsPolicy: ClusterFirst`, `restartPolicy: Always`, `terminationMessagePath`, probe thresholds, `protocol: TCP`, a Service `targetPort` equal to its `port`, a Deployment's default rolling update, `imagePullPolicy` when it's what the image's tag implies, and so on. A value you set that differs from the default always stays.

Files are written the way manifests are written by hand: `apiVersion`, `kind`, `metadata` (`name`, `namespace`, `labels`, `annotations`), then the body; `name` first in every list item; a container's `image` before its `ports`, `env` and probes; block style, with lists indented under their key. Maps of your own keys (labels, annotations, `data`, selectors) are alphabetical.

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: api
  namespace: payments
spec:
  replicas: 2
  selector:
    matchLabels:
      component: api
  template:
    metadata:
      labels:
        component: api
    spec:
      containers:
        - name: api
          image: registry.example.com/payments/api:v112
          ports:
            - name: http
              containerPort: 80
          readinessProbe:
            httpGet:
              path: /health
              port: http
```

Output is deterministic. Unchanged bytes mean no write and no commit, so status updates are free.

## Header

From `managedFields`, ignoring the `status` subresource:

```yaml
# last-manager: argocd-controller (Apply)
# last-changed: 2026-10-14T17:52:03Z
# argocd-app: payments-api
# argocd-initiated-by: hatam
```

- `last-manager`: the tool that last changed the object (`argocd-controller`, `helm`, `kubectl-edit`, an operator...).
- `last-changed`: when that happened on the cluster.
- `argocd-app`: from Argo's tracking annotation or instance label.
- `argocd-initiated-by`: who started the Argo CD sync that made this change, from the Application's `status.operationState`: the operation's `Triggered by` info if it has one, else the Argo CD username, else `automated` for auto-sync and self-heal. Portals that sync through Argo CD's API with their own account, like [tiphys](https://github.com/ravanbod/tiphys), name their user in that info, so a sync from tiphys shows as `sara (tiphys)`; a rollback from tiphys has no info and shows the portal's Argo CD account. A workload restart from tiphys isn't a sync: it shows as `last-manager: tiphys-kubeaccess`, without the user, who is only in the API server audit log. The info is free text from whoever called the sync API, not a verified identity. It is written only when Argo CD made the last change and made it during the Application's last sync, so a change from an older sync or from `kubectl` never gets someone else's name. The Application must be mirrored too (it is, unless excluded or watched as metadata only). Secrets masked without a fingerprint key don't get it; see below. With no Argo CD in the cluster, or an Application with nothing usable in its status, the line is simply left out.

The header is only refreshed when the rest of the file changes. Some controllers, such as the Argo CD application controller, write status through the object itself, which moves its `managedFields` time on every reconcile even though nothing pickle writes has changed.

A commit only holds net changes against the commit before it. An object that changes and changes back between two commits, such as an Application with a sync or refresh request that Argo CD clears seconds later, is left as it was committed, header included. Secrets masked without a [fingerprint key](security.md#secrets) are the exception: their header is the only sign a value changed, so it is always written.

For changes outside Argo CD, the user, source IP and the RBAC binding that allowed the change aren't stored on objects; only API server audit logs have them.

## Skipped

- **Derived objects:** anything with `ownerReferences` (ReplicaSets, Pods, Jobs of CronJobs, Applications from ApplicationSets). Their parent is mirrored. Objects owned by a kind in `PICKLE_MIRROR_OWNED_BY`, by default Secrets made from SealedSecrets, are mirrored anyway; see [configuration](configuration.md#owned-objects).
- **Runtime churn:** events, leases, endpoints, endpointslices, controllerrevisions, volumeattachments, csinodes, csistoragecapacities, certificatesigningrequests, ipaddresses, resourceslices, componentstatuses, and the `metrics.k8s.io` group.
- **ServiceAccount token Secrets**, which the cluster regenerates.
- **Secret types in `PICKLE_EXCLUDE_SECRET_TYPES`**, by default Helm's release records (`helm.sh/release.v1`).
- **Your exclusions:** `PICKLE_EXCLUDE` and `PICKLE_EXCLUDE_NAMESPACES`, see [configuration](configuration.md#excluding).

## Layout

```text
<cluster>/
  _cluster-id.txt
  _kinds.txt
  _unreadable.txt
  _cluster/<kind>-<name>.yaml
  <namespace>/<kind>-<name>.yaml
  <namespace>/_secrets-referenced.txt
```

- Lowercase; characters outside `a-z 0-9 . -` become `_` (`system:view` → `clusterrole-system_view.yaml`).
- `_cluster` can't collide with a namespace, since namespaces can't contain `_`.
- Helper files end in `.txt`, so `kubectl apply -R` ignores them.

When two API groups define the same kind, the first keeps the short prefix (`certificate-web.yaml`) and later ones add their group (`certificate.acme.example.com-web.yaml`). Built-in groups claim first. Claims live in `_kinds.txt`, so files are never renamed.

## Committing

A change wakes the committer, which waits until changes have been quiet for `PICKLE_COMMIT_DELAY`, but never longer than `PICKLE_COMMIT_MAX_DELAY` after the first one. A Helm upgrade touching 30 objects becomes one commit. Then: fetch the remote head and build a commit on top of it that rewrites only the trees along pickle's changed paths, so a commit costs the same in a small repo as in a huge one. If another cluster pushed in between, pickle takes the new remote head, puts its own `<cluster>/` directory on top and pushes again after a short random pause; since each cluster only ever writes its own directory, this never needs a merge and never touches another cluster's files. Every cycle checks `<cluster>/_cluster-id.txt` in the remote head first: if another cluster has claimed the directory, pickle stops without pushing rather than replace that cluster's files with its own. Other failures (Git host unreachable, auth) are retried with backoff, up to 5 minutes. On `SIGTERM`, pickle pushes once more before exiting.

## Local clone

The clone is shallow and sparse. Several clusters can share one branch, but pickle only ever reads the remote head's root tree and its own `<cluster>/` directory: that is all it needs to build the next commit on. So the first download, a depth-1 pack of the whole branch, is streamed to a temporary file and indexed with a few dozen bytes per object; only the head commit, its root tree and `<cluster>/` are kept, and only `<cluster>/` is written to the working tree. Other clusters' directories stay referenced by hash in the root tree, never stored, read or walked. History is never downloaded, kept on disk or held in memory, however long the shared branch gets.

After that, every fetch is incremental: pickle tells the server which commits it has and receives only what other clusters committed since, not the whole tree again. Every push sends only the objects along the paths the commit changed, found by comparing trees from the root and skipping every directory whose hash didn't change. So the cost of a sync cycle follows the size of the change, not the size of the repo or the number of clusters on the branch. If the branch's history was rewritten and the server no longer has any commit pickle knows, pickle downloads the new head afresh (as on the first start) rather than the rewritten history.

Each cycle still leaves a few objects behind: the packs fetched, and earlier commits. Every `PICKLE_GIT_COMPACT_EVERY` commits, pickle copies what it reads (the head, its root tree and `<cluster>/`) into a new store next to the old one, swaps it in and deletes the old one. This touches nothing but local files. If anything fails, the old store is kept. Without this, the store would slowly fill the `emptyDir` until the pod is evicted.

The first clone writes a marker inside `.git` and removes it once the checkout is complete. An interrupted clone is redone on the next start. A `PICKLE_REPO_DIR` that is non-empty and not a pickle clone is refused, never deleted.

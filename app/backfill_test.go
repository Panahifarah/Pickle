package main

import (
	"context"
	"errors"
	"os"
	"path"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"
)

func TestSecretsIndexWrittenOnlyOnceBackfillIsComplete(t *testing.T) {
	cfg := &config{Cluster: "stg", RepoDir: t.TempDir()}
	e, err := newEngine(cfg, nil, testDisco, nil, newMetrics("stg"))
	if err != nil {
		t.Fatal(err)
	}
	deps := &resource{gvr: schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, kind: "Deployment", namespaced: true, token: "deployment"}
	dep := func(name, secret string) *unstructured.Unstructured {
		return obj(t, `{apiVersion: apps/v1, kind: Deployment, metadata: {name: `+name+`, namespace: team},
		  spec: {template: {spec: {containers: [{name: c, envFrom: [{secretRef: {name: `+secret+`}}]}]}}}}`)
	}
	idx := path.Join("stg", "team", secretsIndexFile)

	// A live event during the backfill, then the backfill's own pages: the
	// index must not be written while it only knows part of the namespace.
	e.handle(deps, dep("web", "web-env"), false, true)
	e.handle(deps, dep("worker", "worker-env"), false, false)
	if _, err := os.Stat(e.abs(idx)); err == nil {
		t.Fatal("index written before the backfill was complete")
	}
	if _, pending := e.dirty[idx]; pending {
		t.Fatal("partial index queued for commit")
	}

	e.finishBackfill()
	b, err := os.ReadFile(e.abs(idx))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"web-env", "worker-env", "deployment/web", "deployment/worker"} {
		if !strings.Contains(string(b), want) {
			t.Errorf("index lacks %s:\n%s", want, b)
		}
	}

	// After the backfill, changes update it right away.
	e.handle(deps, dep("cron", "cron-env"), false, true)
	if b, _ := os.ReadFile(e.abs(idx)); !strings.Contains(string(b), "cron-env") {
		t.Errorf("index not updated after the backfill:\n%s", b)
	}
}

func TestBackfillListsEachTypeOnceAcrossNamespaces(t *testing.T) {
	var objs []runtime.Object
	for _, ns := range []string{"a", "b", "c", "d", "e"} {
		objs = append(objs, obj(t, `{apiVersion: v1, kind: Namespace, metadata: {name: `+ns+`}}`),
			obj(t, `{apiVersion: v1, kind: ConfigMap, metadata: {name: cm, namespace: `+ns+`}}`))
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Version: "v1", Resource: "namespaces"}: "NamespaceList",
		{Version: "v1", Resource: "configmaps"}: "ConfigMapList",
	}, objs...)
	cfg := &config{Cluster: "stg", RepoDir: t.TempDir(), PageSize: 50}
	e, err := newEngine(cfg, dyn, claimDisco, nil, newMetrics("stg"))
	if err != nil {
		t.Fatal(err)
	}
	e.order = []*resource{
		{gvr: schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}, kind: "Namespace", token: "namespace"},
		{gvr: schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, kind: "ConfigMap", namespaced: true, token: "configmap"},
	}
	if err := e.runBackfill(context.Background()); err != nil {
		t.Fatal(err)
	}
	lists := 0
	for _, a := range dyn.Actions() {
		if l, ok := a.(clienttesting.ListAction); ok {
			lists++
			if l.GetNamespace() != "" {
				t.Errorf("listed %s in namespace %s", l.GetResource().Resource, l.GetNamespace())
			}
		}
	}
	if lists != 2 {
		t.Errorf("%d lists for 2 types, want 2", lists)
	}
	if len(e.entries) != 10 {
		t.Errorf("%d objects mirrored, want 10", len(e.entries))
	}
	if !e.backfilled["core/configmaps"] {
		t.Error("configmaps not marked as backfilled")
	}
}

func TestBackfillRetriesFailedLists(t *testing.T) {
	defer func(d time.Duration) { backfillRetryDelay = d }(backfillRetryDelay)
	backfillRetryDelay = time.Millisecond
	for _, tc := range []struct {
		name            string
		failures, lists int
		mirrored        bool
	}{
		{"transient", 2, 3, true},
		{"permanent", 1000, 1 + backfillRetries, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
				{Version: "v1", Resource: "configmaps"}: "ConfigMapList",
			}, obj(t, `{apiVersion: v1, kind: ConfigMap, metadata: {name: cm, namespace: team}}`))
			lists := 0
			dyn.PrependReactor("list", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
				if lists++; lists <= tc.failures {
					return true, nil, apierrors.NewInternalError(errors.New("etcdserver: request timed out"))
				}
				return false, nil, nil
			})
			e, err := newEngine(&config{Cluster: "stg", RepoDir: t.TempDir(), PageSize: 50}, dyn, claimDisco, nil, newMetrics("stg"))
			if err != nil {
				t.Fatal(err)
			}
			e.order = []*resource{{gvr: schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, kind: "ConfigMap", namespaced: true, token: "configmap"}}
			if err := e.runBackfill(context.Background()); err != nil {
				t.Fatal(err)
			}
			if lists != tc.lists {
				t.Errorf("listed %d times, want %d", lists, tc.lists)
			}
			if got := len(e.entries) == 1; got != tc.mirrored {
				t.Errorf("%d objects mirrored", len(e.entries))
			}
			if e.backfilled["core/configmaps"] != tc.mirrored {
				t.Errorf("backfilled: %v", e.backfilled)
			}
			if got := e.m.backfillTypesDone.Load() == 1; got != tc.mirrored {
				t.Errorf("types done: %d", e.m.backfillTypesDone.Load())
			}
		})
	}
}

func TestBackfillStopsDuringRetryWait(t *testing.T) {
	defer func(d time.Duration) { backfillRetryDelay = d }(backfillRetryDelay)
	backfillRetryDelay = time.Hour
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Version: "v1", Resource: "configmaps"}: "ConfigMapList",
	})
	lists := 0
	dyn.PrependReactor("list", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		lists++
		return true, nil, apierrors.NewInternalError(errors.New("etcdserver: request timed out"))
	})
	e, err := newEngine(&config{Cluster: "stg", RepoDir: t.TempDir(), PageSize: 50}, dyn, claimDisco, nil, newMetrics("stg"))
	if err != nil {
		t.Fatal(err)
	}
	e.order = []*resource{{gvr: schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, kind: "ConfigMap", namespaced: true, token: "configmap"}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	time.AfterFunc(100*time.Millisecond, cancel)
	if err := e.runBackfill(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("got %v, want context.Canceled", err)
	}
	if lists != 1 {
		t.Errorf("listed %d times, want 1", lists)
	}
}

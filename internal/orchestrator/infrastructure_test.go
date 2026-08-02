package orchestrator

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestEnsureReuseAndExplicitCleanupNFSVolumes(t *testing.T) {
	t.Parallel()

	client := fake.NewSimpleClientset()
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config: config.Config{
			NFSServer:    "nfs-server.internal",
			NFSPath:      "/exports/restic",
			NFSSubpath:   "app-subpath",
			NFSCSIDriver: "nfs.csi.k8s.io",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	targetNS := []string{"target-ns-1", "target-ns-2"}
	if err := o.ensureNFSVolumesForNamespaces(context.Background(), targetNS); err != nil {
		t.Fatalf("ensureNFSVolumesForNamespaces returned error: %v", err)
	}
	if err := o.ensureNFSVolumesForNamespaces(context.Background(), targetNS); err != nil {
		t.Fatalf("ensureNFSVolumesForNamespaces retry returned error: %v", err)
	}

	pvList, err := client.CoreV1().PersistentVolumes().List(context.Background(), metav1.ListOptions{})
	if err != nil || len(pvList.Items) != 2 {
		t.Fatalf("expected 2 PVs created, got %d (err: %v)", len(pvList.Items), err)
	}

	for _, pv := range pvList.Items {
		if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != "nfs.csi.k8s.io" {
			t.Errorf("expected CSI driver nfs.csi.k8s.io on PV %s", pv.Name)
		}
		if pv.Spec.CSI.VolumeAttributes["server"] != "nfs-server.internal" || pv.Spec.CSI.VolumeAttributes["share"] != "/exports/restic/app-subpath" {
			t.Errorf("unexpected volume attributes on PV %s: %v", pv.Name, pv.Spec.CSI.VolumeAttributes)
		}
	}

	for _, namespace := range targetNS {
		pv, pvc, err := kube.BuildNFSResources(o.nfsInfrastructureSpec(namespace))
		if err != nil {
			t.Fatalf("BuildNFSResources returned error: %v", err)
		}
		activePod, err := o.kubeClient.CleanupNFSResources(context.Background(), pv, pvc)
		if err != nil {
			t.Fatalf("CleanupNFSResources returned error: %v", err)
		}
		if activePod != "" {
			t.Fatalf("CleanupNFSResources found unexpected active pod %q", activePod)
		}
	}

	pvListAfter, err := client.CoreV1().PersistentVolumes().List(context.Background(), metav1.ListOptions{})
	if err != nil || len(pvListAfter.Items) != 0 {
		t.Fatalf("expected 0 PVs remaining after cleanup, got %d", len(pvListAfter.Items))
	}
}

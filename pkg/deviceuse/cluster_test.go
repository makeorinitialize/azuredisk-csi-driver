// Copyright 2026 The Kubernetes Authors.
// Licensed under the Apache License, Version 2.0.

package deviceuse

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	kubetesting "k8s.io/client-go/testing"

	pb "sigs.k8s.io/azuredisk-csi-driver/pkg/deviceuse/usev1"
)

func clusterFixture(t *testing.T) (*ClusterDomain, *pb.UseIdentity, *core.ConfigMap) {
	t.Helper()
	const (
		driver   = GuardedDriver
		nodeName = "node"
		nodeUID  = "11111111-2222-4333-8444-555555555555"
		ns       = "applications"
	)
	compositeName := "compositedisk-" + strings.Repeat("a", 52)
	compositeUID := "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	handle := compositeName + "." + compositeUID
	id := &pb.UseIdentity{UseId: "origin-use", CompositeId: handle, NodeId: nodeName,
		Source: &pb.SourceVolume{Driver: driver, VolumeHandle: "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.Compute/disks/origin",
			PvName: "origin-pv", PvUid: "pv-uid"}}
	claimUID := types.UID("pvc-uid")
	mode := core.PersistentVolumeBlock
	scope := Scope{Driver: driver, Node: nodeName, NodeUID: nodeUID}
	data, err := InitialData(scope)
	if err != nil {
		t.Fatal(err)
	}
	journal := &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "origin-use-" + nodeUID, Namespace: ns,
		UID: types.UID("journal-uid"), ResourceVersion: "1",
		Labels: map[string]string{JournalLabel: JournalLabelValue}}, Data: data}
	inventoryRaw, err := json.Marshal(&JournalInventory{Version: 1, Expected: map[string]ExpectedJournal{
		journal.Name: {JournalUID: string(journal.UID), Node: nodeName, NodeUID: nodeUID},
	}})
	if err != nil {
		t.Fatal(err)
	}
	inventory := &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: InventoryName, Namespace: ns,
		UID: types.UID("inventory-uid"), ResourceVersion: "1",
		Labels: map[string]string{InventoryLabel: JournalLabelValue}},
		Data: map[string]string{InventoryKey: string(inventoryRaw)}}
	kube := kubefake.NewSimpleClientset(
		&core.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName, UID: types.UID(nodeUID)}},
		&core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, UID: types.UID("ns-uid"),
			Annotations: map[string]string{InventoryUIDAnnotation: string(inventory.UID)}}},
		&core.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: id.Source.PvName, UID: types.UID(id.Source.PvUid)},
			Spec: core.PersistentVolumeSpec{PersistentVolumeSource: core.PersistentVolumeSource{CSI: &core.CSIPersistentVolumeSource{
				Driver: driver, VolumeHandle: id.Source.VolumeHandle}}, ClaimRef: &core.ObjectReference{Name: "origin-pvc", Namespace: ns, UID: claimUID},
				VolumeMode: &mode, AccessModes: []core.PersistentVolumeAccessMode{core.ReadWriteOnce}},
			Status: core.PersistentVolumeStatus{Phase: core.VolumeBound}},
		&core.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "origin-pvc", Namespace: ns, UID: claimUID},
			Spec: core.PersistentVolumeClaimSpec{VolumeName: id.Source.PvName, VolumeMode: &mode,
				AccessModes: []core.PersistentVolumeAccessMode{core.ReadWriteOnce}},
			Status: core.PersistentVolumeClaimStatus{Phase: core.ClaimBound}},
		journal, inventory,
	)
	revision := 1
	kube.PrependReactor("update", "configmaps", func(action kubetesting.Action) (bool, runtime.Object, error) {
		next := action.(kubetesting.UpdateAction).GetObject().(*core.ConfigMap).DeepCopy()
		revision++
		next.ResourceVersion = strconv.Itoa(revision)
		if err := kube.Tracker().Update(core.SchemeGroupVersion.WithResource("configmaps"), next, next.Namespace); err != nil {
			return true, nil, err
		}
		return true, next, nil
	})
	object := map[string]any{
		"apiVersion": "storage.infinitydb.io/v1alpha1", "kind": "CompositeVolume",
		"metadata": map[string]any{"name": compositeName, "uid": compositeUID},
		"spec": map[string]any{"origin": map[string]any{"driver": driver, "volumeHandle": id.Source.VolumeHandle,
			"pvName": id.Source.PvName, "pvUID": id.Source.PvUid}},
		"status": map[string]any{"nodes": []any{map[string]any{"nodeID": nodeName, "nodeUID": nodeUID,
			"nodeProviderID": "azure:///subscriptions/sub/resourceGroups/rg/providers/Microsoft.Compute/virtualMachines/node",
			"activationID":   "12345678-1234-4123-8123-123456789abc", "originUseID": id.UseId,
			"originAttachmentName": "va-old", "originAttachmentUID": "va-uid"}}},
	}
	cv := &unstructured.Unstructured{Object: object}
	domain := &ClusterDomain{Driver: driver,
		Composite: CompositeResource{Group: "storage.infinitydb.io", Version: "v1alpha1", Resource: "compositevolumes"},
		Journals:  JournalSet{Namespace: ns, NamePrefix: "origin-use-"}, Kube: kube, Match: strings.EqualFold,
		GetComposite: func(context.Context, schema.GroupVersionResource, string) (*unstructured.Unstructured, error) {
			return cv.DeepCopy(), nil
		},
		Native: func(context.Context, *core.PersistentVolume, *core.Node) (Resource, error) {
			return Resource{Key: "disk-guid", Target: strings.ToLower(id.Source.VolumeHandle), Group: "origin"}, nil
		}}
	return domain, id, journal
}

func appendExpectedJournal(t *testing.T, domain *ClusterDomain, name string, expected ExpectedJournal) {
	t.Helper()
	client := domain.Kube.(*kubefake.Clientset)
	current, err := client.CoreV1().ConfigMaps(domain.Journals.Namespace).Get(t.Context(), InventoryName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var inventory JournalInventory
	if err := json.Unmarshal([]byte(current.Data[InventoryKey]), &inventory); err != nil {
		t.Fatal(err)
	}
	inventory.Expected[name] = expected
	raw, err := json.Marshal(&inventory)
	if err != nil {
		t.Fatal(err)
	}
	current.Data[InventoryKey] = string(raw)
	if err = client.Tracker().Update(core.SchemeGroupVersion.WithResource("configmaps"), current, current.Namespace); err != nil {
		t.Fatal(err)
	}
}

func TestClusterDomainDerivesLiveAuthorityAndPerNodeJournal(t *testing.T) {
	domain, id, _ := clusterFixture(t)
	got, err := domain.AcquireUse(t.Context(), &pb.AcquireUseRequest{Identity: id})
	requireCode(t, err, codes.OK)
	if got.GetState() != pb.UseState_USE_STATE_ACTIVE {
		t.Fatal(got)
	}
	wrong := proto.CloneOf(id)
	wrong.UseId = "not-authorized"
	_, err = domain.AcquireUse(t.Context(), &pb.AcquireUseRequest{Identity: wrong})
	requireCode(t, err, codes.PermissionDenied)
}

func TestClusterDomainRejectsHelmOwnedOrReplacedJournal(t *testing.T) {
	domain, id, journal := clusterFixture(t)
	client := domain.Kube.(*kubefake.Clientset)
	current, err := client.CoreV1().ConfigMaps(journal.Namespace).Get(t.Context(), journal.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}

	current.Labels = map[string]string{"app.kubernetes.io/managed-by": "Helm"}
	if err = client.Tracker().Update(core.SchemeGroupVersion.WithResource("configmaps"), current, journal.Namespace); err != nil {
		t.Fatal(err)
	}
	_, err = domain.GetUse(t.Context(), &pb.GetUseRequest{Identity: id})
	requireCode(t, err, codes.Unavailable)
}

func TestClusterFenceAuthorityUsesExactRetainedNodeAndAttachmentEvidence(t *testing.T) {
	domain, id, _ := clusterFixture(t)
	if err := domain.Kube.CoreV1().Nodes().Delete(t.Context(), id.NodeId, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}

	q := fenceRequest(id)
	q.OldNodeUid = "11111111-2222-4333-8444-555555555555"
	q.AzureDisk.NodeProviderId = "azure:///subscriptions/sub/resourceGroups/rg/providers/Microsoft.Compute/virtualMachines/node"
	scope, err := domain.authority(t.Context(), id, q)
	requireCode(t, err, codes.OK)
	if scope.NodeUID != q.OldNodeUid {
		t.Fatalf("scope=%+v", scope)
	}
	q.VolumeAttachmentUid = "replacement"
	_, err = domain.authority(t.Context(), id, q)
	requireCode(t, err, codes.PermissionDenied)
}

func TestDynamicJournalDataContract(t *testing.T) {
	scope := Scope{Driver: GuardedDriver, Node: "node-a", NodeUID: "11111111-2222-4333-8444-555555555555"}
	data, err := InitialData(scope)
	requireCode(t, err, codes.OK)
	const want = `{"Version":1,"Scope":{"Driver":"disk.compositedisk.infinitydb.io","Namespace":"","NamespaceUID":"","Node":"node-a","NodeUID":"11111111-2222-4333-8444-555555555555"},"Uses":{},"Busy":null,"Last":null}`
	if len(data) != 1 || data[JournalKey] != want {
		t.Fatalf("journal data=%q", data)
	}
}

func TestClusterDomainPinsPrecreatedReplacementNodeJournal(t *testing.T) {
	domain, _, journal := clusterFixture(t)
	const (
		nodeName = "replacement"
		nodeUID  = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	)
	if _, err := domain.Kube.CoreV1().Nodes().Create(t.Context(), &core.Node{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName, UID: types.UID(nodeUID)}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	data, err := InitialData(Scope{Driver: GuardedDriver, Node: nodeName, NodeUID: nodeUID})
	if err != nil {
		t.Fatal(err)
	}
	name := domain.Journals.NamePrefix + nodeUID
	if _, err = domain.Kube.CoreV1().ConfigMaps(journal.Namespace).Create(t.Context(), &core.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: journal.Namespace, UID: types.UID("replacement-journal-uid"),
			ResourceVersion: "1", Labels: map[string]string{JournalLabel: JournalLabelValue}},
		Data: data,
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	appendExpectedJournal(t, domain, name, ExpectedJournal{
		JournalUID: "replacement-journal-uid", Node: nodeName, NodeUID: nodeUID})
	routed, err := domain.domainForNode(t.Context(), nodeName)
	requireCode(t, err, codes.OK)
	if routed.Scope.NodeUID != nodeUID {
		t.Fatalf("scope=%+v", routed.Scope)
	}
	created, err := domain.Kube.CoreV1().ConfigMaps(journal.Namespace).Get(t.Context(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if created.UID == "" || created.Labels[JournalLabel] != JournalLabelValue || len(created.OwnerReferences) != 0 ||
		len(created.Data) != 1 || created.Data[JournalKey] == "" {
		t.Fatalf("replacement journal=%+v", created)
	}
}

func TestClusterDomainNeverRecreatesDeletedJournal(t *testing.T) {
	for _, state := range []pb.UseState{pb.UseState_USE_STATE_ACTIVE, pb.UseState_USE_STATE_RELEASED} {
		t.Run(state.String(), func(t *testing.T) {
			domain, id, journal := clusterFixture(t)
			client := domain.Kube.(*kubefake.Clientset)
			current, err := client.CoreV1().ConfigMaps(journal.Namespace).Get(t.Context(), journal.Name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			scope := Scope{Driver: GuardedDriver, Node: id.NodeId, NodeUID: "11111111-2222-4333-8444-555555555555"}
			snapshot, err := Decode([]byte(current.Data[JournalKey]), scope)
			if err != nil {
				t.Fatal(err)
			}
			record := Record{Identity: proto.CloneOf(id), State: state}
			if state == pb.UseState_USE_STATE_ACTIVE {
				record.Resource = Resource{Key: "disk-guid", Target: strings.ToLower(id.Source.VolumeHandle), Group: "origin"}
			}
			snapshot.Uses[id.UseId] = record
			raw, err := json.Marshal(snapshot)
			if err != nil {
				t.Fatal(err)
			}
			current.Data[JournalKey] = string(raw)
			if err = client.Tracker().Update(core.SchemeGroupVersion.WithResource("configmaps"), current, journal.Namespace); err != nil {
				t.Fatal(err)
			}
			if err = domain.Kube.CoreV1().ConfigMaps(journal.Namespace).Delete(t.Context(), journal.Name, metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
			_, err = domain.domainForNode(t.Context(), id.NodeId)
			requireCode(t, err, codes.Unavailable)
			_, _, err = domain.BeginNative(t.Context(), "DeleteVolume", id.Source.VolumeHandle, "")
			requireCode(t, err, codes.Unavailable)
			if _, err = domain.Kube.CoreV1().ConfigMaps(journal.Namespace).Get(t.Context(), journal.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Fatalf("deleted journal recreated: %v", err)
			}
		})
	}
}

func TestDestructiveAdmissionScansJournalsWhenCompositeVolumeIsMissing(t *testing.T) {
	domain, id, journal := clusterFixture(t)
	client := domain.Kube.(*kubefake.Clientset)
	current, err := client.CoreV1().ConfigMaps(journal.Namespace).Get(t.Context(), journal.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := Decode([]byte(current.Data[JournalKey]), Scope{Driver: GuardedDriver, Node: id.NodeId,
		NodeUID: "11111111-2222-4333-8444-555555555555"})
	if err != nil {
		t.Fatal(err)
	}
	snapshot.Uses[id.UseId] = Record{Identity: proto.CloneOf(id), State: pb.UseState_USE_STATE_ACTIVE,
		Resource: Resource{Key: "disk-guid", Target: strings.ToLower(id.Source.VolumeHandle), Group: "origin"}}
	raw, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	current.Data[JournalKey] = string(raw)
	if err = client.Tracker().Update(core.SchemeGroupVersion.WithResource("configmaps"), current, journal.Namespace); err != nil {
		t.Fatal(err)
	}
	domain.GetComposite = func(context.Context, schema.GroupVersionResource, string) (*unstructured.Unstructured, error) {
		return nil, errors.New("CRD absent")
	}
	_, _, err = domain.BeginNative(t.Context(), "DeleteVolume", id.Source.VolumeHandle, "")
	requireCode(t, err, codes.FailedPrecondition)
}

func TestDestructiveAdmissionFailsClosedOnStaleJournal(t *testing.T) {
	domain, id, journal := clusterFixture(t)
	client := domain.Kube.(*kubefake.Clientset)
	current, err := client.CoreV1().ConfigMaps(journal.Namespace).Get(t.Context(), journal.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	current.Data[JournalKey] = `{"Version":1}`
	if err = client.Tracker().Update(core.SchemeGroupVersion.WithResource("configmaps"), current, journal.Namespace); err != nil {
		t.Fatal(err)
	}
	_, _, err = domain.BeginNative(t.Context(), "DeleteVolume", id.Source.VolumeHandle, "")
	requireCode(t, err, codes.Unavailable)
}

func TestClusterDomainRejectsUnguardedDriver(t *testing.T) {
	domain, _, _ := clusterFixture(t)
	domain.Driver = "disk.csi.azure.com"
	if domain.Valid() {
		t.Fatal("official Azure Disk driver must not enable CompositeDisk authority")
	}
}

func TestMultiJournalAdmissionContextChecksEveryReservation(t *testing.T) {
	domain, id, journal := clusterFixture(t)
	const (
		nodeName = "replacement"
		nodeUID  = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	)
	if _, err := domain.Kube.CoreV1().Nodes().Create(t.Context(), &core.Node{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName, UID: types.UID(nodeUID)}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	scope := Scope{Driver: GuardedDriver, Node: nodeName, NodeUID: nodeUID}
	data, err := InitialData(scope)
	if err != nil {
		t.Fatal(err)
	}
	name := domain.Journals.NamePrefix + nodeUID
	if _, err = domain.Kube.CoreV1().ConfigMaps(journal.Namespace).Create(t.Context(), &core.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: journal.Namespace, UID: types.UID("replacement-journal-uid"),
			ResourceVersion: "1", Labels: map[string]string{JournalLabel: JournalLabelValue}},
		Data: data,
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	appendExpectedJournal(t, domain, name, ExpectedJournal{
		JournalUID: "replacement-journal-uid", Node: nodeName, NodeUID: nodeUID})
	admitted, finish, err := domain.BeginNative(t.Context(), "DeleteVolume", id.Source.VolumeHandle, "")
	requireCode(t, err, codes.OK)
	requireCode(t, domain.CheckUnheld(admitted, id.Source.VolumeHandle, ""), codes.OK)

	client := domain.Kube.(*kubefake.Clientset)
	current, err := client.CoreV1().ConfigMaps(journal.Namespace).Get(t.Context(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := Decode([]byte(current.Data[JournalKey]), scope)
	if err != nil {
		t.Fatal(err)
	}
	replacement := proto.CloneOf(id)
	replacement.NodeId = nodeName
	replacement.UseId = "replacement-use"
	snapshot.Uses[replacement.UseId] = Record{Identity: replacement, State: pb.UseState_USE_STATE_ACTIVE,
		Resource: Resource{Key: "replacement-guid", Target: strings.ToLower(id.Source.VolumeHandle), Group: "origin"}}
	raw, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	current.Data[JournalKey] = string(raw)
	if err = client.Tracker().Update(core.SchemeGroupVersion.WithResource("configmaps"), current, journal.Namespace); err != nil {
		t.Fatal(err)
	}
	requireCode(t, domain.CheckUnheld(admitted, id.Source.VolumeHandle, ""), codes.FailedPrecondition)
	requireCode(t, finish(false), codes.OK)
}

func TestDestructiveAdmissionRejectsJournalOutsideAnchoredInventory(t *testing.T) {
	domain, id, journal := clusterFixture(t)
	const (
		nodeName = "unexpected"
		nodeUID  = "ffffffff-eeee-4ddd-8ccc-bbbbbbbbbbbb"
	)
	data, err := InitialData(Scope{Driver: GuardedDriver, Node: nodeName, NodeUID: nodeUID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = domain.Kube.CoreV1().ConfigMaps(journal.Namespace).Create(t.Context(), &core.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: domain.Journals.NamePrefix + nodeUID, Namespace: journal.Namespace,
			UID: types.UID("unexpected-journal-uid"), ResourceVersion: "1",
			Labels: map[string]string{JournalLabel: JournalLabelValue}},
		Data: data,
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	_, _, err = domain.BeginNative(t.Context(), "DeleteVolume", id.Source.VolumeHandle, "")
	requireCode(t, err, codes.Unavailable)
}

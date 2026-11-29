// Copyright 2026 The Kubernetes Authors.
// Licensed under the Apache License, Version 2.0.

package deviceuse

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"sort"
	"strings"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"

	pb "sigs.k8s.io/azuredisk-csi-driver/pkg/deviceuse/usev1"
)

const GuardedDriver = "disk.compositedisk.infinitydb.io"

const (
	JournalLabel           = "compositedisk.infinitydb.io/device-use-journal"
	JournalLabelValue      = "origin-v1"
	InventoryName          = "compositedisk-origin-journal-inventory"
	InventoryKey           = "expected-origin-journals.v1"
	InventoryLabel         = "compositedisk.infinitydb.io/device-use-inventory"
	InventoryUIDAnnotation = "compositedisk.infinitydb.io/origin-journal-inventory-uid"
)

type ExpectedJournal struct {
	JournalUID, Node, NodeUID string
}

type JournalInventory struct {
	Version  int
	Expected map[string]ExpectedJournal
}

type CompositeResource struct {
	Group    string `json:"group"`
	Version  string `json:"version"`
	Resource string `json:"resource"`
}

func (c CompositeResource) Valid() bool {
	return len(validation.IsDNS1123Subdomain(c.Group)) == 0 && c.Group != "" &&
		len(validation.IsDNS1035Label(c.Version)) == 0 && c.Version != "" &&
		len(validation.IsDNS1035Label(c.Resource)) == 0 && c.Resource != ""
}

type JournalSet struct {
	Namespace  string `json:"namespace"`
	NamePrefix string `json:"namePrefix"`
}

func (j JournalSet) Valid() bool {
	return len(validation.IsDNS1123Label(j.Namespace)) == 0 && j.Namespace != "" &&
		len(j.NamePrefix) <= 128 && len(validation.IsDNS1123Subdomain(j.NamePrefix+"x")) == 0
}

type ClusterDomain struct {
	pb.UnimplementedDeviceUseServer
	Driver         string
	Composite      CompositeResource
	Journals       JournalSet
	NodeID         string
	Kube           kubernetes.Interface
	GetComposite   func(context.Context, schema.GroupVersionResource, string) (*unstructured.Unstructured, error)
	Native         func(context.Context, *core.PersistentVolume, *core.Node) (Resource, error)
	Match          func(string, string) bool
	ValidateDetach func(context.Context, *pb.FencedDetachUseRequest) error
	Detach         func(context.Context, *pb.FencedDetachUseRequest) (pb.FencedDetachOutcome, error)
	fenceMu        sync.Mutex
}

type clusterRouteKey struct{}
type multiRouteKey struct{}

type journalReservation struct {
	domain *Domain
	ctx    context.Context
}

func (c *ClusterDomain) Valid() bool {
	return c != nil && c.Driver == GuardedDriver &&
		c.Composite.Valid() && c.Journals.Valid() && c.Kube != nil && c.GetComposite != nil && c.Native != nil
}

func splitCompositeHandle(handle string) (string, types.UID, bool) {
	name, uid, found := strings.Cut(handle, ".")
	return name, types.UID(uid), found && compositeHandle.MatchString(handle)
}

func nestedString(object map[string]any, fields ...string) (string, bool) {
	var value any = object
	for _, field := range fields {
		current, ok := value.(map[string]any)
		if !ok {
			return "", false
		}
		value, ok = current[field]
		if !ok {
			return "", false
		}
	}
	result, ok := value.(string)
	return result, ok && result != ""
}

func (c *ClusterDomain) authority(ctx context.Context, id *pb.UseIdentity, fence *pb.FencedDetachUseRequest) (Scope, error) {
	if id == nil || id.Source == nil || id.Source.Driver != c.Driver {
		return Scope{}, status.Error(codes.InvalidArgument, "exact cluster use identity required")
	}
	name, uid, ok := splitCompositeHandle(id.CompositeId)
	if !ok {
		return Scope{}, status.Error(codes.InvalidArgument, "exact composite incarnation required")
	}
	gvr := schema.GroupVersionResource{Group: c.Composite.Group, Version: c.Composite.Version, Resource: c.Composite.Resource}
	object, err := c.GetComposite(ctx, gvr, name)
	if err != nil {
		return Scope{}, status.Error(codes.Unavailable, "CompositeVolume authority unavailable")
	}
	if object.GetUID() != uid {
		return Scope{}, status.Error(codes.FailedPrecondition, "CompositeVolume incarnation changed")
	}
	source := object.Object
	driver, driverOK := nestedString(source, "spec", "origin", "driver")
	handle, handleOK := nestedString(source, "spec", "origin", "volumeHandle")
	pvName, pvNameOK := nestedString(source, "spec", "origin", "pvName")
	pvUID, pvUIDOK := nestedString(source, "spec", "origin", "pvUID")
	if !driverOK || !handleOK || !pvNameOK || !pvUIDOK || driver != id.Source.Driver ||
		!strings.EqualFold(handle, id.Source.VolumeHandle) || pvName != id.Source.PvName || pvUID != id.Source.PvUid {
		return Scope{}, status.Error(codes.PermissionDenied, "source is outside live CompositeVolume authority")
	}
	statusObject, _ := source["status"].(map[string]any)
	nodes, _ := statusObject["nodes"].([]any)
	var nodeUID string
	for _, item := range nodes {
		node, _ := item.(map[string]any)
		nodeID, _ := node["nodeID"].(string)
		useID, _ := node["originUseID"].(string)
		uid, _ := node["nodeUID"].(string)
		if nodeID == id.NodeId && useID == id.UseId && uid != "" {
			if fence != nil {
				providerID, _ := node["nodeProviderID"].(string)
				activationID, _ := node["activationID"].(string)
				attachmentName, _ := node["originAttachmentName"].(string)
				attachmentUID, _ := node["originAttachmentUID"].(string)
				if providerID != fence.GetAzureDisk().GetNodeProviderId() || activationID != fence.GetActivationId() ||
					attachmentName != fence.GetVolumeAttachmentName() || attachmentUID != fence.GetVolumeAttachmentUid() ||
					uid != fence.GetOldNodeUid() {
					continue
				}
			}
			if nodeUID != "" {
				return Scope{}, status.Error(codes.FailedPrecondition, "ambiguous CompositeVolume activation authority")
			}
			nodeUID = uid
		}
	}
	if nodeUID == "" {
		return Scope{}, status.Error(codes.PermissionDenied, "use is outside live CompositeVolume activation authority")
	}
	node, err := c.Kube.CoreV1().Nodes().Get(ctx, id.NodeId, metav1.GetOptions{})
	if err != nil {
		if fence != nil && apierrors.IsNotFound(err) {
			return Scope{Driver: c.Driver, Node: id.NodeId, NodeUID: nodeUID}, nil
		}
		return Scope{}, status.Error(codes.Unavailable, "source node unavailable")
	}
	if string(node.UID) != nodeUID {
		return Scope{}, status.Error(codes.FailedPrecondition, "source node incarnation changed")
	}
	return Scope{Driver: c.Driver, Node: id.NodeId, NodeUID: nodeUID}, nil
}

func (c *ClusterDomain) journalName(scope Scope) (string, error) {
	name := c.Journals.NamePrefix + strings.ToLower(scope.NodeUID)
	if len(validation.IsDNS1123Subdomain(name)) != 0 {
		return "", status.Error(codes.FailedPrecondition, "node UID cannot address its durable use journal")
	}
	return name, nil
}

func (c *ClusterDomain) inventory(ctx context.Context) (*JournalInventory, error) {
	namespace, err := c.Kube.CoreV1().Namespaces().Get(ctx, c.Journals.Namespace, metav1.GetOptions{})
	if err != nil || namespace == nil || namespace.DeletionTimestamp != nil {
		return nil, status.Error(codes.Unavailable, "journal inventory namespace unavailable")
	}
	pinnedUID := namespace.Annotations[InventoryUIDAnnotation]
	if !boundedText(pinnedUID, 128) {
		return nil, status.Error(codes.Unavailable, "journal inventory UID is not anchored")
	}
	cm, err := c.Kube.CoreV1().ConfigMaps(c.Journals.Namespace).Get(ctx, InventoryName, metav1.GetOptions{})
	if err != nil || cm == nil || string(cm.UID) != pinnedUID || cm.ResourceVersion == "" ||
		cm.DeletionTimestamp != nil || len(cm.OwnerReferences) != 0 ||
		cm.Labels[InventoryLabel] != JournalLabelValue ||
		cm.Labels["app.kubernetes.io/managed-by"] == "Helm" ||
		cm.Annotations["meta.helm.sh/release-name"] != "" || cm.Annotations["meta.helm.sh/release-namespace"] != "" ||
		len(cm.Data) != 1 || cm.Data[InventoryKey] == "" {
		return nil, status.Error(codes.Unavailable, "anchored journal inventory unavailable")
	}
	raw := []byte(cm.Data[InventoryKey])
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var inventory JournalInventory
	if err := decoder.Decode(&inventory); err != nil || !errors.Is(decoder.Decode(new(any)), io.EOF) ||
		inventory.Version != 1 || inventory.Expected == nil || len(inventory.Expected) > 10000 {
		return nil, status.Error(codes.Unavailable, "invalid journal inventory")
	}
	seenUIDs := map[string]bool{}
	for name, expected := range inventory.Expected {
		scope := Scope{Driver: GuardedDriver, Node: expected.Node, NodeUID: expected.NodeUID}
		wantName, nameErr := c.journalName(scope)
		if nameErr != nil || name != wantName || !boundedText(expected.JournalUID, 128) ||
			strings.ToLower(expected.NodeUID) != expected.NodeUID || seenUIDs[expected.JournalUID] {
			return nil, status.Error(codes.Unavailable, "invalid journal inventory entry")
		}
		seenUIDs[expected.JournalUID] = true
	}
	canonical, err := json.Marshal(&inventory)
	if err != nil || !bytes.Equal(bytes.TrimSpace(raw), canonical) {
		return nil, status.Error(codes.Unavailable, "noncanonical journal inventory")
	}
	return &inventory, nil
}

func (c *ClusterDomain) domain(ctx context.Context, scope Scope) (*Domain, error) {
	name, err := c.journalName(scope)
	if err != nil {
		return nil, err
	}
	inventory, err := c.inventory(ctx)
	if err != nil {
		return nil, err
	}
	expected, ok := inventory.Expected[name]
	if !ok || expected.Node != scope.Node || expected.NodeUID != scope.NodeUID {
		return nil, status.Error(codes.Unavailable, "per-node use journal is not expected by anchored inventory")
	}
	cm, err := c.Kube.CoreV1().ConfigMaps(c.Journals.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil || cm == nil || cm.UID == "" || cm.DeletionTimestamp != nil || len(cm.OwnerReferences) != 0 ||
		string(cm.UID) != expected.JournalUID ||
		cm.Name != name || cm.Namespace != c.Journals.Namespace || cm.Labels[JournalLabel] != JournalLabelValue ||
		cm.Labels["app.kubernetes.io/managed-by"] == "Helm" ||
		cm.Annotations["meta.helm.sh/release-name"] != "" || cm.Annotations["meta.helm.sh/release-namespace"] != "" ||
		len(cm.Data) != 1 || cm.Data[JournalKey] == "" {
		return nil, status.Error(codes.Unavailable, "independent per-node use journal unavailable")
	}
	store := ConfigMapStore{Scope: scope, Client: c.Kube.CoreV1().ConfigMaps(c.Journals.Namespace), Name: name, UID: cm.UID}
	if err := store.Transact(ctx, func(*Snapshot) (bool, error) { return false, nil }); err != nil {
		return nil, err
	}
	return &Domain{Scope: scope, Store: store, Match: c.Match,
		Resolver:       KubernetesResolver{Scope: scope, Client: c.Kube, Native: c.Native},
		ValidateDetach: c.ValidateDetach, Detach: c.Detach}, nil
}

func (c *ClusterDomain) domainForIdentity(ctx context.Context, id *pb.UseIdentity) (*Domain, error) {
	scope, err := c.authority(ctx, id, nil)
	if err != nil {
		return nil, err
	}
	domain, err := c.domain(ctx, scope)
	if err != nil {
		return nil, err
	}
	if err := domain.Resolver.CheckScope(ctx, id); err != nil {
		return nil, err
	}
	return domain, nil
}

func (c *ClusterDomain) domainForNode(ctx context.Context, nodeID string) (*Domain, error) {
	if nodeID == "" {
		nodeID = c.NodeID
	}
	if nodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "exact node required for dynamic use admission")
	}
	node, err := c.Kube.CoreV1().Nodes().Get(ctx, nodeID, metav1.GetOptions{})
	if err != nil || node.UID == "" {
		return nil, status.Error(codes.Unavailable, "source node unavailable")
	}
	return c.domain(ctx, Scope{Driver: c.Driver, Node: nodeID, NodeUID: string(node.UID)})
}

func (c *ClusterDomain) AcquireUse(ctx context.Context, q *pb.AcquireUseRequest) (*pb.Use, error) {
	d, err := c.domainForIdentity(ctx, q.GetIdentity())
	if err != nil {
		return nil, err
	}
	return d.AcquireUse(ctx, q)
}

func (c *ClusterDomain) GetUse(ctx context.Context, q *pb.GetUseRequest) (*pb.Use, error) {
	d, err := c.domainForIdentity(ctx, q.GetIdentity())
	if err != nil {
		return nil, err
	}
	return d.GetUse(ctx, q)
}

func (c *ClusterDomain) ReleaseUse(ctx context.Context, q *pb.ReleaseUseRequest) (*pb.Use, error) {
	d, err := c.domainForIdentity(ctx, q.GetIdentity())
	if err != nil {
		return nil, err
	}
	return d.ReleaseUse(ctx, q)
}

func (c *ClusterDomain) FencedDetachUse(ctx context.Context, q *pb.FencedDetachUseRequest) (*pb.FencedDetachUseResponse, error) {
	c.fenceMu.Lock()
	defer c.fenceMu.Unlock()
	scope, err := c.authority(ctx, q.GetIdentity(), q)
	if err != nil {
		return nil, err
	}
	d, err := c.domain(ctx, scope)
	if err != nil {
		return nil, err
	}
	return d.FencedDetachUse(context.WithValue(ctx, clusterRouteKey{}, d), q)
}

func (c *ClusterDomain) BeginNativeForNode(ctx context.Context, method, target, group, node string) (context.Context, func(bool) error, error) {
	d, _ := ctx.Value(clusterRouteKey{}).(*Domain)
	if d == nil {
		var err error
		d, err = c.domainForNode(ctx, node)
		if err != nil {
			return ctx, nil, err
		}
	}
	next, finish, err := d.BeginNative(ctx, method, target, group)
	return context.WithValue(next, clusterRouteKey{}, d), finish, err
}

func (c *ClusterDomain) BeginNative(ctx context.Context, method, target, group string) (context.Context, func(bool) error, error) {
	if c.NodeID != "" {
		return c.BeginNativeForNode(ctx, method, target, group, c.NodeID)
	}
	if target == "" || strings.HasPrefix(target, "create:") {
		return ctx, func(bool) error { return nil }, nil
	}
	return c.beginAllJournals(ctx, method, target, group)
}

func (c *ClusterDomain) BeginPreparationInGroup(ctx context.Context, method, target, group, node string, block bool) (context.Context, func(bool) error, error) {
	d, err := c.domainForNode(ctx, node)
	if err != nil {
		return ctx, nil, err
	}
	next, finish, err := d.BeginPreparationInGroup(ctx, method, target, group, node, block)
	return context.WithValue(next, clusterRouteKey{}, d), finish, err
}

func (c *ClusterDomain) CheckUnheld(ctx context.Context, target, group string) error {
	d, _ := ctx.Value(clusterRouteKey{}).(*Domain)
	if d != nil {
		return d.CheckUnheld(ctx, target, group)
	}
	reservations, _ := ctx.Value(multiRouteKey{}).([]journalReservation)
	if len(reservations) == 0 {
		return status.Error(codes.Unavailable, "complete dynamic native operation admission required")
	}
	var result error
	for _, reservation := range reservations {
		result = errors.Join(result, reservation.domain.CheckUnheld(reservation.ctx, target, group))
	}
	return result
}

func (c *ClusterDomain) beginAllJournals(ctx context.Context, method, target, group string) (context.Context, func(bool) error, error) {
	inventory, err := c.inventory(ctx)
	if err != nil {
		return ctx, nil, err
	}
	list, err := c.Kube.CoreV1().ConfigMaps(c.Journals.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return ctx, nil, status.Error(codes.Unavailable, "per-node use journals unavailable")
	}
	sort.Slice(list.Items, func(i, j int) bool { return list.Items[i].Name < list.Items[j].Name })
	listed := map[string]*core.ConfigMap{}
	for i := range list.Items {
		cm := &list.Items[i]
		if strings.HasPrefix(cm.Name, c.Journals.NamePrefix) {
			listed[cm.Name] = cm
		}
	}
	if len(listed) != len(inventory.Expected) {
		return ctx, nil, status.Error(codes.Unavailable, "expected per-node use journal set is incomplete")
	}
	for name, expected := range inventory.Expected {
		cm := listed[name]
		if cm == nil || string(cm.UID) != expected.JournalUID {
			return ctx, nil, status.Error(codes.Unavailable, "expected per-node use journal is missing or replaced")
		}
	}
	finishes := make([]func(bool) error, 0, len(list.Items))
	reservations := make([]journalReservation, 0, len(list.Items))
	cleanup := func() error {
		var result error
		for i := len(finishes) - 1; i >= 0; i-- {
			result = errors.Join(result, finishes[i](true))
		}
		return result
	}
	for i := range list.Items {
		cm := &list.Items[i]
		if !strings.HasPrefix(cm.Name, c.Journals.NamePrefix) {
			continue
		}
		expected := inventory.Expected[cm.Name]
		var header struct{ Scope Scope }
		if json.Unmarshal([]byte(cm.Data[JournalKey]), &header) != nil || !header.Scope.Valid() ||
			!header.Scope.Dynamic() || header.Scope.Driver != GuardedDriver {
			_ = cleanup()
			return ctx, nil, status.Error(codes.Unavailable, "invalid per-node use journal")
		}
		name, nameErr := c.journalName(header.Scope)
		if nameErr != nil || cm.Name != name || cm.Namespace != c.Journals.Namespace || cm.UID == "" ||
			cm.DeletionTimestamp != nil || len(cm.OwnerReferences) != 0 || cm.Labels[JournalLabel] != JournalLabelValue ||
			string(cm.UID) != expected.JournalUID || header.Scope.Node != expected.Node ||
			header.Scope.NodeUID != expected.NodeUID ||
			cm.Labels["app.kubernetes.io/managed-by"] == "Helm" ||
			cm.Annotations["meta.helm.sh/release-name"] != "" || cm.Annotations["meta.helm.sh/release-namespace"] != "" ||
			len(cm.Data) != 1 {
			_ = cleanup()
			return ctx, nil, status.Error(codes.Unavailable, "stale per-node use journal")
		}
		store := ConfigMapStore{Scope: header.Scope, Client: c.Kube.CoreV1().ConfigMaps(c.Journals.Namespace),
			Name: cm.Name, UID: cm.UID}
		domain := &Domain{Scope: header.Scope, Store: store, Match: c.Match,
			Resolver: KubernetesResolver{Scope: header.Scope, Client: c.Kube, Native: c.Native}}
		admitted, finish, beginErr := domain.BeginNative(ctx, method, target, group)
		if beginErr != nil {
			return ctx, nil, errors.Join(beginErr, cleanup())
		}
		finishes = append(finishes, finish)
		reservations = append(reservations, journalReservation{domain: domain, ctx: admitted})
	}
	admitted := context.WithValue(ctx, multiRouteKey{}, reservations)
	return admitted, func(success bool) error {
		var result error
		for i := len(finishes) - 1; i >= 0; i-- {
			result = errors.Join(result, finishes[i](success))
		}
		return result
	}, nil
}

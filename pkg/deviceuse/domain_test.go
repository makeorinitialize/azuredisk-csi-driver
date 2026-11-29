// Copyright 2026 The Kubernetes Authors.
// Licensed under the Apache License, Version 2.0.

package deviceuse

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pb "sigs.k8s.io/azuredisk-csi-driver/pkg/deviceuse/usev1"
)

type memoryStore struct {
	mu       sync.Mutex
	data     []byte
	scope    Scope
	loseNext bool
}

func (m *memoryStore) Transact(_ context.Context, fn func(*Snapshot) (bool, error)) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, err := Decode(m.data, m.scope)
	if err != nil {
		return err
	}
	dirty, err := fn(s)
	if err != nil || !dirty {
		return err
	}
	if err := s.Validate(m.scope); err != nil {
		return err
	}
	m.data, err = json.Marshal(s)
	if m.loseNext {
		m.loseNext = false
		return errors.New("committed reply lost")
	}
	return err
}

type fakeResolver struct{ missing bool }

func (r *fakeResolver) CheckScope(_ context.Context, id *pb.UseIdentity) error {
	if r.missing || id.Source.PvUid != "pv-uid" {
		return status.Error(codes.FailedPrecondition, "PV missing or replaced")
	}
	return nil
}
func (r *fakeResolver) Resolve(ctx context.Context, id *pb.UseIdentity) (Resource, error) {
	if err := r.CheckScope(ctx, id); err != nil {
		return Resource{}, err
	}
	return Resource{Key: "actual-native-uuid", Target: "disk", Group: "group"}, nil
}

func fixture(t *testing.T) (*Domain, *memoryStore, *fakeResolver, *pb.UseIdentity) {
	t.Helper()
	scope := Scope{Driver: "disk.csi.azure.com", Namespace: "sources", NamespaceUID: "ns-uid", Node: "node", NodeUID: "node-uid"}
	s, err := Initial(scope)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(s)
	store := &memoryStore{data: b, scope: scope}
	resolver := &fakeResolver{}
	d := &Domain{Scope: scope, Store: store, Resolver: resolver}
	id := &pb.UseIdentity{UseId: "use-1", CompositeId: "compositedisk-" + strings.Repeat("a", 52) + ".cr-uid", NodeId: "node",
		Source: &pb.SourceVolume{Driver: scope.Driver, VolumeHandle: "disk", PvName: "pv", PvUid: "pv-uid"}}
	return d, store, resolver, id
}

func requireCode(t *testing.T, err error, code codes.Code) {
	t.Helper()
	if status.Code(err) != code {
		t.Fatalf("code=%v want=%v err=%v", status.Code(err), code, err)
	}
}

func TestUsePersistsBlocksTeardownAndReleasesWithoutMetadata(t *testing.T) {
	d, store, resolver, id := fixture(t)
	ctx := t.Context()
	got, err := d.AcquireUse(ctx, &pb.AcquireUseRequest{Identity: id})
	requireCode(t, err, codes.OK)
	if got.State != pb.UseState_USE_STATE_ACTIVE {
		t.Fatal(got)
	}
	restarted := &Domain{Scope: d.Scope, Store: store, Resolver: resolver}
	for _, method := range []string{"DeleteVolume", "ControllerUnpublishVolume", "NodeUnpublishVolume", "NodeUnstageVolume", "GC", "LVM"} {
		_, _, err = restarted.BeginNative(ctx, method, "disk", "")
		requireCode(t, err, codes.FailedPrecondition)
	}
	requireCode(t, restarted.CheckPrepare(ctx, "disk"), codes.OK)
	resolver.missing = true
	_, err = restarted.AcquireUse(ctx, &pb.AcquireUseRequest{Identity: id})
	requireCode(t, err, codes.FailedPrecondition)
	got, err = restarted.GetUse(ctx, &pb.GetUseRequest{Identity: id})
	requireCode(t, err, codes.OK)
	if got.State != pb.UseState_USE_STATE_ACTIVE {
		t.Fatal("metadata absence cleared hold")
	}
	_, err = restarted.ReleaseUse(ctx, &pb.ReleaseUseRequest{Identity: id})
	requireCode(t, err, codes.OK)
	_, finish, err := restarted.BeginNative(ctx, "DeleteVolume", "disk", "")
	requireCode(t, err, codes.OK)
	requireCode(t, finish(true), codes.OK)
}

func TestUseTerminalEarlyReleaseAndSuccessorIsolation(t *testing.T) {
	d, _, _, id := fixture(t)
	ctx := t.Context()
	_, err := d.ReleaseUse(ctx, &pb.ReleaseUseRequest{Identity: id})
	requireCode(t, err, codes.OK)
	_, err = d.AcquireUse(ctx, &pb.AcquireUseRequest{Identity: id})
	requireCode(t, err, codes.FailedPrecondition)
	next := proto.CloneOf(id)
	next.UseId = "use-2"
	_, err = d.AcquireUse(ctx, &pb.AcquireUseRequest{Identity: next})
	requireCode(t, err, codes.OK)
	_, err = d.ReleaseUse(ctx, &pb.ReleaseUseRequest{Identity: id})
	requireCode(t, err, codes.OK)
	_, _, err = d.BeginNative(ctx, "NodeUnstageVolume", "disk", "")
	requireCode(t, err, codes.FailedPrecondition)
	conflict := proto.CloneOf(next)
	conflict.Source.PvName = "alias"
	_, err = d.GetUse(ctx, &pb.GetUseRequest{Identity: conflict})
	requireCode(t, err, codes.AlreadyExists)
}

func TestUseNativeAdmissionWinsAgainstAcquireAndUnknownOutcome(t *testing.T) {
	d, store, resolver, id := fixture(t)
	ctx := t.Context()
	_, finish, err := d.BeginNative(ctx, "NodeUnstageVolume", "disk", "")
	requireCode(t, err, codes.OK)
	_, err = d.AcquireUse(ctx, &pb.AcquireUseRequest{Identity: id})
	requireCode(t, err, codes.Unavailable)
	requireCode(t, finish(false), codes.OK)
	restarted := &Domain{Scope: d.Scope, Store: store, Resolver: resolver}
	_, err = restarted.AcquireUse(ctx, &pb.AcquireUseRequest{Identity: id})
	requireCode(t, err, codes.Unavailable)
	store.loseNext = true
	requireCode(t, finish(true), codes.OK)
	_, err = restarted.AcquireUse(ctx, &pb.AcquireUseRequest{Identity: id})
	requireCode(t, err, codes.OK)
	_, _, err = restarted.BeginNative(ctx, "NodeUnstageVolume", "disk", "")
	requireCode(t, err, codes.FailedPrecondition)
}

func TestUseLostRepliesAliasesAndUIDReplacement(t *testing.T) {
	d, store, _, id := fixture(t)
	ctx := t.Context()
	store.loseNext = true
	if _, err := d.AcquireUse(ctx, &pb.AcquireUseRequest{Identity: id}); err == nil {
		t.Fatal("lost reply treated as confirmed")
	}
	_, err := d.AcquireUse(ctx, &pb.AcquireUseRequest{Identity: id})
	requireCode(t, err, codes.OK)
	alias := proto.CloneOf(id)
	alias.UseId, alias.Source.PvName, alias.Source.VolumeHandle = "alias-use", "alias", "alias-handle"
	_, err = d.AcquireUse(ctx, &pb.AcquireUseRequest{Identity: alias})
	requireCode(t, err, codes.AlreadyExists)
	store.loseNext = true
	if _, err = d.ReleaseUse(ctx, &pb.ReleaseUseRequest{Identity: id}); err == nil {
		t.Fatal("lost release reply treated as confirmed")
	}
	_, err = d.ReleaseUse(ctx, &pb.ReleaseUseRequest{Identity: id})
	requireCode(t, err, codes.OK)
	alias.Source.PvUid = "replacement"
	_, err = d.AcquireUse(ctx, &pb.AcquireUseRequest{Identity: alias})
	requireCode(t, err, codes.FailedPrecondition)
	missing := proto.CloneOf(id)
	missing.UseId = "never-observed"
	_, err = d.GetUse(ctx, &pb.GetUseRequest{Identity: missing})
	requireCode(t, err, codes.NotFound)
}

func TestUseConcurrentAcquisitionHasOneActualResourceOwner(t *testing.T) {
	d, _, _, id := fixture(t)
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for _, key := range []string{"one", "two"} {
		wg.Add(1)
		go func(key string) {
			defer wg.Done()
			q := proto.CloneOf(id)
			q.UseId = key
			_, err := d.AcquireUse(t.Context(), &pb.AcquireUseRequest{Identity: q})
			results <- err
		}(key)
	}
	wg.Wait()
	close(results)
	success := 0
	for err := range results {
		if err == nil {
			success++
		} else {
			requireCode(t, err, codes.AlreadyExists)
		}
	}
	if success != 1 {
		t.Fatalf("actual resource has %d owners", success)
	}
}

func fenceRequest(id *pb.UseIdentity) *pb.FencedDetachUseRequest {
	return &pb.FencedDetachUseRequest{
		Identity: id, ActivationId: "12345678-1234-4123-8123-123456789abc",
		OldNodeUid: "node-uid", VolumeAttachmentName: "va-old", VolumeAttachmentUid: "va-uid",
		AzureDisk: &pb.AzureDiskFenceEvidence{ControllerUnpublishObserved: true,
			DiskResourceId: id.Source.VolumeHandle, NodeProviderId: "azure:///subscriptions/sub/resourceGroups/rg/providers/Microsoft.Compute/virtualMachines/node"},
	}
}

func TestFencedDetachPersistsIdempotentReceiptAndBlocksStaleReattach(t *testing.T) {
	d, _, _, id := fixture(t)
	ctx := t.Context()
	_, err := d.AcquireUse(ctx, &pb.AcquireUseRequest{Identity: id})
	requireCode(t, err, codes.OK)
	calls := 0
	validations := 0
	d.ValidateDetach = func(context.Context, *pb.FencedDetachUseRequest) error {
		validations++
		if validations > 1 {
			return status.Error(codes.FailedPrecondition, "old evidence disappeared")
		}
		return nil
	}
	d.Detach = func(context.Context, *pb.FencedDetachUseRequest) (pb.FencedDetachOutcome, error) {
		calls++
		return pb.FencedDetachOutcome_FENCED_DETACH_OUTCOME_DETACHED, nil
	}
	q := fenceRequest(id)
	first, err := d.FencedDetachUse(ctx, q)
	requireCode(t, err, codes.OK)
	second, err := d.FencedDetachUse(ctx, proto.CloneOf(q))
	requireCode(t, err, codes.OK)
	if calls != 1 || validations != 1 || !proto.Equal(first, second) || first.GetUse().GetState() != pb.UseState_USE_STATE_RELEASED ||
		first.GetReceipt().GetEvidenceSha256() == "" || first.GetReceipt().GetReceiptId() == "" {
		t.Fatalf("first=%v second=%v calls=%d", first, second, calls)
	}
	conflict := proto.CloneOf(q)
	conflict.VolumeAttachmentUid = "replacement-uid"
	_, err = d.FencedDetachUse(ctx, conflict)
	requireCode(t, err, codes.AlreadyExists)
	stale := proto.CloneOf(id)
	stale.UseId = "stale-reattach"
	_, err = d.AcquireUse(ctx, &pb.AcquireUseRequest{Identity: stale})
	requireCode(t, err, codes.OK)
}

func TestFencedDetachFailedNativeEffectKeepsUseActiveAndRetryable(t *testing.T) {
	d, _, _, id := fixture(t)
	ctx := t.Context()
	_, err := d.AcquireUse(ctx, &pb.AcquireUseRequest{Identity: id})
	requireCode(t, err, codes.OK)
	fail := true
	d.Detach = func(context.Context, *pb.FencedDetachUseRequest) (pb.FencedDetachOutcome, error) {
		if fail {
			return pb.FencedDetachOutcome_FENCED_DETACH_OUTCOME_UNSPECIFIED, status.Error(codes.Internal, "detach failed")
		}
		return pb.FencedDetachOutcome_FENCED_DETACH_OUTCOME_DETACHED, nil
	}
	q := fenceRequest(id)
	_, err = d.FencedDetachUse(ctx, q)
	requireCode(t, err, codes.Internal)
	got, err := d.GetUse(ctx, &pb.GetUseRequest{Identity: id})
	requireCode(t, err, codes.OK)
	if got.State != pb.UseState_USE_STATE_ACTIVE {
		t.Fatal("failed detach tombstoned active use")
	}
	_, err = d.ReleaseUse(ctx, &pb.ReleaseUseRequest{Identity: id})
	requireCode(t, err, codes.Unavailable)
	_, _, err = d.BeginPreparation(ctx, "ControllerPublishVolume", "disk", "node", true)
	requireCode(t, err, codes.Unavailable)
	fail = false
	_, err = d.FencedDetachUse(ctx, q)
	requireCode(t, err, codes.OK)
}

func TestFencedDetachLostReceiptReplyReturnsDurableReceiptOnRetry(t *testing.T) {
	d, store, _, id := fixture(t)
	ctx := t.Context()
	_, err := d.AcquireUse(ctx, &pb.AcquireUseRequest{Identity: id})
	requireCode(t, err, codes.OK)
	calls := 0
	d.Detach = func(context.Context, *pb.FencedDetachUseRequest) (pb.FencedDetachOutcome, error) {
		calls++
		store.loseNext = true
		return pb.FencedDetachOutcome_FENCED_DETACH_OUTCOME_DETACHED, nil
	}
	q := fenceRequest(id)
	if _, err = d.FencedDetachUse(ctx, q); err == nil {
		t.Fatal("lost receipt reply was reported as confirmed")
	}
	got, err := d.FencedDetachUse(ctx, q)
	requireCode(t, err, codes.OK)
	if calls != 1 || got.GetReceipt().GetReceiptId() == "" {
		t.Fatalf("calls=%d receipt=%v", calls, got.GetReceipt())
	}
}

func TestFencedDetachCarriesNativeAdmissionThroughControllerUnpublish(t *testing.T) {
	d, _, _, id := fixture(t)
	ctx := t.Context()
	_, err := d.AcquireUse(ctx, &pb.AcquireUseRequest{Identity: id})
	requireCode(t, err, codes.OK)
	d.Detach = func(ctx context.Context, _ *pb.FencedDetachUseRequest) (pb.FencedDetachOutcome, error) {
		nested, finish, err := d.BeginNative(ctx, "ControllerUnpublishVolume", "disk", "group")
		if err != nil {
			return 0, err
		}
		if err := d.CheckUnheld(nested, "disk", "group"); err != nil {
			return 0, err
		}
		if err := finish(true); err != nil {
			return 0, err
		}
		return pb.FencedDetachOutcome_FENCED_DETACH_OUTCOME_DETACHED, nil
	}
	_, err = d.FencedDetachUse(ctx, fenceRequest(id))
	requireCode(t, err, codes.OK)
}

func TestFencedDetachRequiresExactEvidence(t *testing.T) {
	d, _, _, id := fixture(t)
	d.Detach = func(context.Context, *pb.FencedDetachUseRequest) (pb.FencedDetachOutcome, error) {
		t.Fatal("invalid evidence reached detach")
		return 0, nil
	}
	_, err := d.AcquireUse(t.Context(), &pb.AcquireUseRequest{Identity: id})
	requireCode(t, err, codes.OK)
	for _, mutate := range []func(*pb.FencedDetachUseRequest){
		func(q *pb.FencedDetachUseRequest) { q.ActivationId = "not-a-uuid" },
		func(q *pb.FencedDetachUseRequest) { q.OldNodeUid = "other-node-uid" },
		func(q *pb.FencedDetachUseRequest) { q.VolumeAttachmentUid = "" },
		func(q *pb.FencedDetachUseRequest) { q.AzureDisk.ControllerUnpublishObserved = false },
		func(q *pb.FencedDetachUseRequest) { q.AzureDisk.DiskResourceId = "other-disk" },
	} {
		q := fenceRequest(id)
		mutate(q)
		_, err = d.FencedDetachUse(t.Context(), q)
		requireCode(t, err, codes.InvalidArgument)
	}
}

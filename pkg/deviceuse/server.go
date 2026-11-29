// Copyright 2026 The Kubernetes Authors.
// Licensed under the Apache License, Version 2.0.

package deviceuse

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/url"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/validation"

	pb "sigs.k8s.io/azuredisk-csi-driver/pkg/deviceuse/usev1"
)

type Grant struct {
	URI       string   `json:"uri"`
	Role      string   `json:"role,omitempty"`
	Node      string   `json:"node"`
	Namespace string   `json:"namespace"`
	PVNames   []string `json:"pvNames"`
	ReadOnly  bool     `json:"readOnly,omitempty"`
}

func Authorize(scope Scope, input []Grant) (grpc.UnaryServerInterceptor, error) {
	grants := map[string]Grant{}
	for _, g := range input {
		u, err := url.Parse(g.URI)
		if err != nil || strings.Contains(g.URI, "*") || u.Scheme != "spiffe" || u.Host == "" || u.User != nil || u.RawQuery != "" ||
			u.Fragment != "" || u.String() != g.URI || grants[g.URI].URI != "" || g.Role != "" || g.Node != scope.Node ||
			g.Namespace != scope.Namespace || len(g.PVNames) == 0 || slices.Contains(g.PVNames, "") {
			return nil, status.Error(codes.InvalidArgument, "exact independent node/namespace/PV certificate grants required")
		}
		for _, name := range g.PVNames {
			if len(validation.IsDNS1123Subdomain(name)) != 0 {
				return nil, status.Error(codes.InvalidArgument, "exact PV names required in certificate grant")
			}
		}
		grants[g.URI] = g
	}
	if !scope.Valid() || len(grants) == 0 {
		return nil, status.Error(codes.InvalidArgument, "use scope and certificate grants required")
	}
	slots := make(chan struct{}, 8)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		caller, _ := peer.FromContext(ctx)
		if caller == nil {
			return nil, status.Error(codes.Unauthenticated, "verified node certificate required")
		}
		t, ok := caller.AuthInfo.(credentials.TLSInfo)
		if !ok || len(t.State.VerifiedChains) == 0 || len(t.State.VerifiedChains[0]) == 0 ||
			len(t.State.PeerCertificates) == 0 || t.State.PeerCertificates[0] == nil {
			return nil, status.Error(codes.Unauthenticated, "verified node certificate required")
		}
		chain := t.State.VerifiedChains[0]
		for _, cert := range chain {
			if cert == nil || time.Now().Before(cert.NotBefore) || !time.Now().Before(cert.NotAfter) {
				return nil, status.Error(codes.Unauthenticated, "client certificate chain is not currently valid")
			}
		}
		leaf := chain[0]
		if len(leaf.Raw) == 0 || !bytes.Equal(leaf.Raw, t.State.PeerCertificates[0].Raw) || len(leaf.URIs) != 1 {
			return nil, status.Error(codes.Unauthenticated, "exact verified client leaf required")
		}
		g, ok := grants[leaf.URIs[0].String()]
		if !ok {
			return nil, status.Error(codes.PermissionDenied, "node certificate has no independent use grant")
		}
		var id *pb.UseIdentity
		switch q := req.(type) {
		case *pb.AcquireUseRequest:
			if info.FullMethod != pb.DeviceUse_AcquireUse_FullMethodName || g.ReadOnly {
				return nil, status.Error(codes.PermissionDenied, "use mutation not permitted")
			}
			id = q.GetIdentity()
		case *pb.GetUseRequest:
			if info.FullMethod != pb.DeviceUse_GetUse_FullMethodName {
				return nil, status.Error(codes.PermissionDenied, "unknown use method")
			}
			id = q.GetIdentity()
		case *pb.ReleaseUseRequest:
			if info.FullMethod != pb.DeviceUse_ReleaseUse_FullMethodName || g.ReadOnly {
				return nil, status.Error(codes.PermissionDenied, "use mutation not permitted")
			}
			id = q.GetIdentity()
		case *pb.FencedDetachUseRequest:
			if info.FullMethod != pb.DeviceUse_FencedDetachUse_FullMethodName || g.ReadOnly {
				return nil, status.Error(codes.PermissionDenied, "use mutation not permitted")
			}
			id = q.GetIdentity()
		default:
			return nil, status.Error(codes.PermissionDenied, "unknown use method")
		}
		if err := validateIdentity(scope, id); err != nil {
			return nil, err
		}
		if id.NodeId != g.Node || !slices.Contains(g.PVNames, id.Source.PvName) {
			return nil, status.Error(codes.PermissionDenied, "source or node outside independent certificate grant")
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			return nil, status.Error(codes.Unavailable, "use service busy")
		}
		return next(ctx, req)
	}, nil
}

func AuthorizeCluster(input []Grant) (grpc.UnaryServerInterceptor, error) {
	grants := map[string]Grant{}
	roles := map[string]bool{}
	for _, g := range input {
		u, err := url.Parse(g.URI)
		if err != nil || strings.Contains(g.URI, "*") || u.Scheme != "spiffe" || u.Host == "" || u.User != nil || u.RawQuery != "" ||
			u.Fragment != "" || u.String() != g.URI || grants[g.URI].URI != "" ||
			(g.Role != "controller" && g.Role != "node") || roles[g.Role] ||
			g.ReadOnly || g.Node != "" || g.Namespace != "" || len(g.PVNames) != 0 {
			return nil, status.Error(codes.InvalidArgument, "exact cluster caller certificate URIs required")
		}
		grants[g.URI] = g
		roles[g.Role] = true
	}
	if len(grants) != 2 || !roles["controller"] || !roles["node"] {
		return nil, status.Error(codes.InvalidArgument, "one exact controller and node caller URI required")
	}
	slots := make(chan struct{}, 8)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		caller, _ := peer.FromContext(ctx)
		if caller == nil {
			return nil, status.Error(codes.Unauthenticated, "verified caller certificate required")
		}
		t, ok := caller.AuthInfo.(credentials.TLSInfo)
		if !ok || len(t.State.VerifiedChains) == 0 || len(t.State.VerifiedChains[0]) == 0 ||
			len(t.State.PeerCertificates) == 0 || t.State.PeerCertificates[0] == nil {
			return nil, status.Error(codes.Unauthenticated, "verified caller certificate required")
		}
		chain := t.State.VerifiedChains[0]
		for _, cert := range chain {
			if cert == nil || time.Now().Before(cert.NotBefore) || !time.Now().Before(cert.NotAfter) {
				return nil, status.Error(codes.Unauthenticated, "client certificate chain is not currently valid")
			}
		}
		leaf := chain[0]
		if len(leaf.Raw) == 0 || !bytes.Equal(leaf.Raw, t.State.PeerCertificates[0].Raw) || len(leaf.URIs) != 1 {
			return nil, status.Error(codes.Unauthenticated, "exact verified client leaf required")
		}
		grant, ok := grants[leaf.URIs[0].String()]
		if !ok {
			return nil, status.Error(codes.PermissionDenied, "caller certificate has no cluster use grant")
		}
		var id *pb.UseIdentity
		mutation := false
		switch q := req.(type) {
		case *pb.AcquireUseRequest:
			if info.FullMethod != pb.DeviceUse_AcquireUse_FullMethodName || grant.Role != "node" {
				return nil, status.Error(codes.PermissionDenied, "unknown use method")
			}
			id = q.GetIdentity()
			mutation = true
		case *pb.GetUseRequest:
			if info.FullMethod != pb.DeviceUse_GetUse_FullMethodName || grant.Role != "node" {
				return nil, status.Error(codes.PermissionDenied, "unknown use method")
			}
			id = q.GetIdentity()
		case *pb.ReleaseUseRequest:
			if info.FullMethod != pb.DeviceUse_ReleaseUse_FullMethodName || grant.Role != "node" {
				return nil, status.Error(codes.PermissionDenied, "unknown use method")
			}
			id = q.GetIdentity()
			mutation = true
		case *pb.FencedDetachUseRequest:
			if info.FullMethod != pb.DeviceUse_FencedDetachUse_FullMethodName || grant.Role != "controller" {
				return nil, status.Error(codes.PermissionDenied, "unknown use method")
			}
			id = q.GetIdentity()
			mutation = true
		default:
			return nil, status.Error(codes.PermissionDenied, "unknown use method")
		}
		if mutation && grant.ReadOnly {
			return nil, status.Error(codes.PermissionDenied, "use mutation not permitted")
		}
		if id == nil || id.Source == nil || !boundedText(id.UseId, 128) || !compositeHandle.MatchString(id.CompositeId) ||
			len(validation.IsDNS1123Subdomain(id.NodeId)) != 0 || !boundedText(id.Source.VolumeHandle, 2048) ||
			len(validation.IsDNS1123Subdomain(id.Source.PvName)) != 0 || !boundedText(id.Source.PvUid, 128) {
			return nil, status.Error(codes.InvalidArgument, "exact cluster use identity required")
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			return nil, status.Error(codes.Unavailable, "use service busy")
		}
		return next(ctx, req)
	}, nil
}

func newServer(implementation pb.DeviceUseServer, cert tls.Certificate, roots *x509.CertPool,
	auth grpc.UnaryServerInterceptor) (*grpc.Server, error) {
	if implementation == nil || roots == nil || len(cert.Certificate) == 0 {
		return nil, status.Error(codes.InvalidArgument, "use domain and mutual TLS required")
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs: roots, Certificates: []tls.Certificate{cert},
	})), grpc.UnaryInterceptor(auth), grpc.MaxRecvMsgSize(64<<10), grpc.MaxConcurrentStreams(16))
	pb.RegisterDeviceUseServer(server, implementation)
	return server, nil
}

func NewServer(domain *Domain, cert tls.Certificate, roots *x509.CertPool, grants []Grant) (*grpc.Server, error) {
	if domain == nil || domain.Store == nil || domain.Resolver == nil {
		return nil, status.Error(codes.InvalidArgument, "use domain and mutual TLS required")
	}
	auth, err := Authorize(domain.Scope, grants)
	if err != nil {
		return nil, err
	}
	return newServer(domain, cert, roots, auth)
}

func NewClusterServer(domain *ClusterDomain, cert tls.Certificate, roots *x509.CertPool, callers []Grant) (*grpc.Server, error) {
	if !domain.Valid() {
		return nil, status.Error(codes.InvalidArgument, "dynamic cluster use domain required")
	}
	auth, err := AuthorizeCluster(callers)
	if err != nil {
		return nil, err
	}
	return newServer(domain, cert, roots, auth)
}

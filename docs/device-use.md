# CompositeDisk source-use gates

The opt-in `compositedisk.provider.v1.DeviceUse` service has four RPCs:
`AcquireUse`, `GetUse`, `ReleaseUse`, and guarded `FencedDetachUse`. It does not reserve capacity, provision
a disk, attach it, format it, return a device path, or own file descriptors.
Normal CSI ControllerPublishVolume and Block NodeStageVolume/NodePublishVolume
remain responsible for attachment and private node publication.

Each request carries the exact caller-persisted printable ASCII `use_id`
(1-128 bytes), full composite CSI handle including CR UID, node ID, and
`SourceVolume {driver, volume_handle, pv_name, pv_uid}`. An ACTIVE response is
a durable teardown hold, **not device or filesystem readiness**.

## Lifetime and native serialization

- Fresh acquisition independently verifies the existing Bound Block/RWO
  PV/PVC binding, configured namespace/node UIDs, CSI identity, node placement,
  and real exclusive Azure disk/VM identity. No creation provenance is required.
- A different live use of the same actual disk GUID is rejected, including a
  different PV that aliases it. An exact ACTIVE retry revalidates the source.
  Missing/replaced metadata fails acquisition but never erases a retained hold.
- GetUse reads the exact durable identity/state. Missing records return
  NotFound; that is never cleanup evidence or permission to tear down a source.
- ReleaseUse trusts the authenticated, independently authorized owning node
  to have completed actual composite/application/mapper cleanup and closed its
  FDs. Exact existing-owner release can use retained identity after Kubernetes
  source metadata disappears. Metadata absence itself never releases anything.
  A never-seen ID is permanently recorded RELEASED only after live scope
  validation; early release is not a success-without-record shortcut.
- RELEASED is permanent. Replaying an old release cannot clear a successor's
  active hold. A later activation needs a new, persisted use ID.

All relevant native mutations admit a durable operation token before effects.
Proven pure request validation runs before admission. Errors after native
handler entry remain ambiguous regardless of their gRPC status code.
Teardown, modification, destruction, and ambiguous VM disk-name aliases are
blocked while the source is ACTIVE. Existing-source **Block** attach/stage/
publish remains allowed on its owning node, without adding a use token to CSI.
Preparation also retains operation admission so detach recovery cannot race
acquisition. Successful completion is persisted before returning the CSI reply,
even when the caller has disconnected. Only exact completion history reconciles
a lost journal-write reply. Native errors/unknown effects retain admission
across process reconstruction; neither ReleaseUse nor stale completion clears
another operation's marker.

Release the use **after composite cleanup but before native child unpublish/
unstage/detach**. Otherwise the source gate correctly blocks the caller's own
teardown. There is no timeout, renewal, NotReady-based unlock, or reclaim on disconnect.
`FencedDetachUse` is the only node-loss transition: it requires the exact live
CompositeVolume activation, old node UID/provider ID, PV incarnation and
VolumeAttachment name/UID, then runs the ordinary ControllerUnpublish path.
Only a successful detach is tombstoned; retries return the durable receipt.

## Explicit configuration

Default behavior is unchanged: no custom listener or use gate without
`--device-use-config=/protected/device-use.json`.

Cluster mode uses this exact JSON shape:

```json
{
  "mode": "cluster",
  "driver": "disk.compositedisk.infinitydb.io",
  "composite": {
    "group": "storage.infinitydb.io",
    "version": "v1alpha1",
    "resource": "compositevolumes"
  },
  "journal": {
    "namespace": "compositedisk-system",
    "namePrefix": "compositedisk-origin-deviceuse-"
  },
  "endpoint": ":9710",
  "serverCertFile": "/etc/compositedisk-origin/server.crt",
  "serverKeyFile": "/etc/compositedisk-origin/server.key",
  "clientCAFile": "/etc/compositedisk-origin/ca.crt",
  "callers": [
    {"uri": "spiffe://infinity/compositedisk/controller", "role": "controller"},
    {"uri": "spiffe://infinity/compositedisk/node", "role": "node"}
  ]
}
```

`scope`, `grants`, `journalNamespace`, `journalName`, and `journalUID` must be
omitted in cluster mode. Exactly one controller and one node URI are required.
The node URI may call AcquireUse/GetUse/ReleaseUse; only the controller URI may
call FencedDetachUse. Caller URIs are exact allowlisted mTLS identities;
wildcards and caller-supplied node/namespace/PV authority are rejected. Live
CompositeVolume status plus exact PV/PVC, node and VolumeAttachment
incarnations provide mutation authority.

Cluster mode is available only when the process `--drivername`, domain driver,
PV CSI driver and journal scope all equal
`disk.compositedisk.infinitydb.io`. It cannot guard the official
`disk.csi.azure.com` identity.
QAD, KataMount, migration monitoring and taint removal must be disabled for the
opt-in domain, so every relevant native mutation traverses the same gate.

The node-journal reconciler creates a ConfigMap before a node UID can use the
provider, including replacement nodes. Its name is
`<NamePrefix><lowercase-node-UID>`.
It must have label
`compositedisk.infinitydb.io/device-use-journal: origin-v1`, no ownerReferences,
`app.kubernetes.io/managed-by: Helm`, or `meta.helm.sh/*` ownership annotations.
Its `data` map has exactly one key, `device-use.v1`, containing canonical
`deviceuse.InitialData(deviceuse.Scope{Driver: driver, Node: nodeName,
NodeUID: nodeUID})`. The provider discovers the ConfigMap UID and pins it for
each routed transaction; the UID is deliberately not copied into domain JSON.
The provider never creates or recreates a missing journal: absence fails closed
because it cannot distinguish first creation from deletion of active/tombstone
history. It never repairs invalid state, drops tombstones or migrates old state.
Controller and node replicas route the same node to
the same journal. No second journal/driver or unguarded actor may independently
manage the same physical source. This is native provider
serialization, not a fence against privileged out-of-band mutations.
Native CSI carries no use token, so the operator must exclude competing source
consumers rather than treating an ACTIVE hold as an ordinary-open security fence.
The prototype retains at most 4096 use records and 768 KiB of use history;
native completion/cleanup has separate reserved journal headroom. Exhaustion
fails new uses closed, never prunes tombstones or releases an existing use.

The reconciler also maintains the append-only, non-Helm ConfigMap
`compositedisk-origin-journal-inventory` in the journal namespace. The namespace
annotation `compositedisk.infinitydb.io/origin-journal-inventory-uid` pins its
API UID. The inventory has label
`compositedisk.infinitydb.io/device-use-inventory: origin-v1`, exactly one data
key `expected-origin-journals.v1`, and canonical JSON:

```json
{"Version":1,"Expected":{"compositedisk-origin-deviceuse-<node-uid>":{"JournalUID":"<configmap-uid>","Node":"<node-name>","NodeUID":"<node-uid>"}}}
```

Entries are appended only after the corresponding journal is durably created;
they are never removed or rebound.

Before any controller-native destructive operation without an explicit node,
the provider lists, validates, UID-pins and admits every prefix-matching per-node
The listed prefix set must exactly equal the anchored inventory. Any missing,
extra or UID-replaced journal fails closed. Any ACTIVE matching target blocks the operation even if the
CompositeVolume was deleted, its status was cleared, or the CRD is unavailable.
An invalid/stale journal fails the operation closed.

TLS 1.3 mutual authentication requires an independently configured exact
certificate URI. `readOnly:true` permits GetUse only. Certificate identity does
not grant wildcard PV/node/namespace authority; every request is resolved
against live cluster objects.
Certificate expiry does not release a hold. Restrict journal write permission
to the provider and source reads to the configured scope; the use service never
writes source PV/PVC metadata or deletes source resources.

This breaks the old private DeviceProvider protocol and journal layout.
Do not mix binaries or point an empty new journal at unresolved old holds.
The existing ZIPs under `experiments/` remain historical, uncompiled artifacts.
The canonical protobuf is mirrored in `pkg/deviceuse/usev1/device_use.proto`;
regenerate with `sh pkg/deviceuse/usev1/generate.sh` using protoc 3.12.4,
protoc-gen-go 1.36.12 and protoc-gen-go-grpc 1.5.1.

Unit/race tests use fake Azure/Kubernetes state and local authenticated gRPC,
not live disks or deployment. They do not qualify physical storage readiness.

The only provider CLI flag is `--device-use-config=<path>`. There is no
`--device-use-port`; `endpoint` in the JSON opens the listener. The chart
Service is controller-only and its `controller.deviceUsePort` must match that
endpoint. Node pods load the same config for native admission but do not serve
the cluster Service.

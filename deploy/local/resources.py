"""Render test resources for a new, disposable, IPv4-only kind cluster."""
from base64 import b64encode
from ipaddress import IPv4Address, IPv4Network
import json

NODE = "kindest/node:v1.36.4@sha256:099e049362a1526b2db71494e1947aae99bd16290d7c895f2b7ea312e3cbfaed"
VOTERS = (1, 2, 3)
NS = "ahadb-local"
ZONE = "topology.kubernetes.io/zone"
VOTER = "ahadb.local/voter"
GATE = "ahadb.local/ClientTraffic"
DATA = "/var/ahadb-local"
SERVICES = IPv4Network("10.96.0.0/16")
UID = 65532


def worker(i):
    return {VOTER: str(i), ZONE: f"local-{i}"}


def kind():
    return {
        "apiVersion": "kind.x-k8s.io/v1alpha4", "kind": "Cluster",
        "networking": {"apiServerAddress": "127.0.0.1", "ipFamily": "ipv4",
                       "serviceSubnet": str(SERVICES)},
        "nodes": [{"role": "control-plane", "image": NODE}] + [
            {"role": "worker", "image": NODE, "labels": worker(i)} for i in VOTERS
        ],
    }


def resource(kind, name, *, namespace=True, version="v1", **body):
    meta = {"name": name}
    if namespace:
        meta["namespace"] = NS
    return {"kind": kind, "apiVersion": version, "metadata": meta, **body}


def namespace():
    ns = resource("Namespace", NS, namespace=False)
    ns["metadata"]["labels"] = {
        "pod-security.kubernetes.io/enforce": "restricted",
        "pod-security.kubernetes.io/enforce-version": "v1.36",
    }
    return ns


def storage(i):
    disk = f"voter-{i}"
    modes = ["ReadWriteOnce"]
    size = {"storage": "1Gi"}
    # A statically paired local PV on this worker only. Keep the volume until
    # the entire disposable cluster is destroyed, including between Pod UIDs.
    pv = resource("PersistentVolume", disk, namespace=False, spec={
        "storageClassName": "", "persistentVolumeReclaimPolicy": "Retain",
        "volumeMode": "Filesystem", "accessModes": modes, "capacity": size,
        "claimRef": {"namespace": NS, "name": disk}, "local": {"path": DATA},
        "nodeAffinity": {"required": {"nodeSelectorTerms": [{"matchExpressions": [
            {"key": k, "operator": "In", "values": [v]} for k, v in worker(i).items()
        ]}]}},
    })
    pvc = resource("PersistentVolumeClaim", disk, spec={
        "storageClassName": "", "accessModes": modes, "volumeName": disk,
        "resources": {"requests": size},
    })
    return pv, pvc


def port(src, dst):
    assert src in VOTERS and dst in VOTERS and src < dst
    return 8500 + 10 * src + dst


def service(i):
    assert i in (2, 3)
    return resource("Service", f"peers-{i}", spec={
        "type": "ClusterIP", "ipFamilyPolicy": "SingleStack", "ipFamilies": ["IPv4"],
        "selector": {VOTER: str(i)}, "publishNotReadyAddresses": True,
        "ports": [{"name": f"from-{j}", "port": port(j, i), "targetPort": port(j, i)}
                  for j in VOTERS if j < i],
    })


def policy(i):
    def rule(direction, j):
        return {direction: [{"podSelector": {"matchLabels": {VOTER: str(j)}}}],
                "ports": [{"protocol": "TCP", "port": port(*sorted((i, j)))}]}

    return resource("NetworkPolicy", f"peers-{i}", version="networking.k8s.io/v1", spec={
        "podSelector": {"matchLabels": {VOTER: str(i)}}, "policyTypes": ["Ingress", "Egress"],
        "ingress": [rule("from", j) for j in VOTERS if j < i],
        "egress": [rule("to", j) for j in VOTERS if j > i],
    })


def boot(i, launches, addresses, pin):
    assert i in VOTERS and len(launches) == 3 and min(launches) >= 1
    assert set(addresses) == {2, 3} and len(set(addresses.values())) == 2
    assert all(IPv4Address(ip) in SERVICES for ip in addresses.values())
    gen = launches[i - 1]
    return {
        "format": "ahadb.boot.1", "bundle_sha256": pin, "node": i, "boot": 100 * gen + i,
        "volumes": [101, 102, 103], "launches": list(launches),
        "mode": "create" if gen == 1 else "fenced", "tick_ms": 150,
        "client": "127.0.0.1:8422",
        "peers": [f"{addresses[j]}:{port(i, j)}" if i < j else f"0.0.0.0:{port(j, i)}"
                  for j in VOTERS if j != i],
    }


def secret(root, name, config):
    shared = ["authority.der", "client.der", "client.key", "bundle.json", "grants.json",
              *(f"peer-{n}.der" for n in VOTERS)]
    files = {key: (root / key).read_bytes() for key in shared}
    files["peer.key"] = (root / f"peer-{config['node']}.key").read_bytes()
    files["boot.json"] = json.dumps(config).encode()
    return resource("Secret", name, immutable=True, type="Opaque",
                    data={key: b64encode(value).decode("ascii") for key, value in files.items()})


def pod(i, name, image):
    spec = {
        "restartPolicy": "Never", "nodeSelector": worker(i),
        "terminationGracePeriodSeconds": 20, "enableServiceLinks": False,
        "automountServiceAccountToken": False,
        # Running and ContainersReady allow a direct test probe only. Never
        # advertise client readiness without the production controller.
        "readinessGates": [{"conditionType": GATE}],
        "securityContext": {
            "runAsNonRoot": True, "runAsUser": UID, "runAsGroup": UID,
            "fsGroup": UID, "seccompProfile": {"type": "RuntimeDefault"},
        },
        "containers": [{
            "name": "node", "image": image, "imagePullPolicy": "Never",
            "securityContext": {"allowPrivilegeEscalation": False,
                                "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}},
            "resources": {
                "requests": {"cpu": "100m", "memory": "128Mi", "ephemeral-storage": "128Mi"},
                "limits": {"cpu": "1", "memory": "1Gi", "ephemeral-storage": "512Mi"},
            },
            "volumeMounts": [{"name": "config", "mountPath": "/config", "readOnly": True},
                             {"name": "data", "mountPath": "/data"},
                             {"name": "tmp", "mountPath": "/tmp"}],
        }],
        "volumes": [
            {"name": "config", "secret": {"secretName": name, "defaultMode": 0o440}},
            {"name": "data", "persistentVolumeClaim": {"claimName": f"voter-{i}"}},
            {"name": "tmp", "emptyDir": {"sizeLimit": "128Mi"}},
        ],
    }
    obj = resource("Pod", name, spec=spec)
    obj["metadata"]["labels"] = {VOTER: str(i)}
    return obj

"""Independent invariants on Helm output, including cross-object relationships."""
from collections import Counter
from json import dumps

PORT = {'gateway': 8443, 'manager': 9443, 'compute': 7443, 'log': 7444, 'archive': 7447}
POOL = {'manager': 'edge', 'gateway': 'edge', 'archive': 'background'}
REQUIRED = 'requiredDuringSchedulingIgnoredDuringExecution'
ZONE = 'topology.kubernetes.io/zone'
POOL_KEY = 'ahadb.io.node-restriction.kubernetes.io/'
COMMAND = '/usr/local/bin/ahadb'


def need(condition, rule):
    if not condition:
        raise AssertionError(rule)


def labels(role, values):
    return {'app.kubernetes.io/name': 'ahadb', 'app.kubernetes.io/instance': 'demo',
            'app.kubernetes.io/component': role, 'ahadb.io/deployment': values['deploymentID']}


def network(spec, role, v):
    def peer(key, label, value):
        return {'namespaceSelector': {'matchLabels': {'kubernetes.io/metadata.name': v[key]}},
                'podSelector': {'matchLabels': {label: value}}}

    peers = {r: {'podSelector': {'matchLabels': labels(r, v)}} for r in PORT}
    peers.update(client=peer('clients', 'ahadb.io/access', v['deploymentID']),
                 operator=peer('operators', 'ahadb.io/access', v['deploymentID']),
                 storage=peer('storageProxy', 'ahadb.io/storage-for', v['deploymentID']),
                 dns={'namespaceSelector': {'matchLabels': {'kubernetes.io/metadata.name': 'kube-system'}},
                      'podSelector': {'matchLabels': {'k8s-app': 'kube-dns'}}})
    edges = [
        ('client', 'gateway', 8443), ('operator', 'manager', 9443), ('archive', 'storage', 443),
        ('gateway', 'compute', 7443), ('manager', 'compute', 7443), ('compute', 'compute', 7443),
        ('compute', 'archive', 7447), ('manager', 'archive', 7447),
        ('log', 'log', 7445), ('log', 'log', 7446), ('archive', 'log', 7446),
        *((r, 'log', 7444) for r in PORT),
    ]
    need(spec['policyTypes'] == ['Ingress', 'Egress']
         and spec['podSelector'] == peers[role]['podSelector'], 'policy scope')
    for direction, key in [('ingress', 'from'), ('egress', 'to')]:
        expected = [(peers[src if key == 'from' else dst], 'TCP', port) for src, dst, port in edges
                    if (dst if key == 'from' else src) == role]
        if key == 'to':
            expected.extend((peers['dns'], protocol, 53) for protocol in ['TCP', 'UDP'])
        seen = []
        for item in spec[direction]:
            need(set(item) == {key, 'ports'} and len(item[key]) == 1 and item['ports'], 'peer scope')
            for entry in item['ports']:
                need(set(entry) == {'protocol', 'port'}, 'port scope')
                seen.append((item[key][0], entry['protocol'], entry['port']))
        need(Counter(dumps(e, sort_keys=True) for e in seen) ==
             Counter(dumps(e, sort_keys=True) for e in expected), 'allowed edges')


def storage(lookup, zone, v):
    name = f"ahadb-{v['deploymentID']}-{zone}"
    resource = lookup('StorageClass', name)
    aws = v['cloud'] == 'eks'
    need(resource['provisioner'] == ('ebs.csi.aws.com' if aws else 'ebs.csi.volcengine.com')
         and resource['allowVolumeExpansion'] is False
         and resource['reclaimPolicy'] == 'Retain'
         and resource['volumeBindingMode'] == 'WaitForFirstConsumer', 'disk policy')
    params = {'type': 'gp3' if aws else 'ESSD_PL0', 'encrypted': 'true'}
    if aws:
        params['csi.storage.k8s.io/fstype'] = 'ext4'
    else:
        params.update(ChargeType='PostPaid', fsType='ext4', projectName=v['diskProject'], zone=zone)
    allowed = [{'matchLabelExpressions': [{'key': 'topology.ebs.csi.aws.com/zone', 'values': [zone]}]}]
    need(resource['parameters'] == params
         and resource.get('allowedTopologies') == (allowed if aws else None), 'disk topology')
    return name


def pod_policy(pod, role, slot, v):
    need(pod['serviceAccountName'] == 'demo-' + role
         and pod.get('automountServiceAccountToken') is False
         and pod['enableServiceLinks'] is False
         and not any(pod.get(k) for k in ('hostNetwork', 'hostPID', 'hostIPC', 'nodeName',
                                          'initContainers', 'ephemeralContainers')), 'pod privileges')
    need(pod['securityContext'] == {
        'runAsNonRoot': True, 'runAsUser': 10001, 'runAsGroup': 10001, 'fsGroup': 10001,
        'fsGroupChangePolicy': 'OnRootMismatch', 'seccompProfile': {'type': 'RuntimeDefault'}
    }, 'pod security')
    container, = pod['containers']
    need(container['image'] == v['image'] and container['command'] == [COMMAND], 'pinned executable')
    args = ['serve', '--role=' + role, '--deployment-id=' + v['deploymentID'],
            '--region=' + v['region'], '--slot=' + slot, '--manifest=/identity/membership.json',
            '--tls-dir=/identity', '--bootstrap=existing-only',
            '--peers=demo-log-peer' if role == 'log' else '--directory=demo-log:7444',
            '--work-dir=/work']
    env = [{'name': 'TMPDIR', 'value': '/work'}]
    if role == 'log':
        mode = 'ReadWriteOnce' if v['cloud'] == 'vke' else 'ReadWriteOncePod'
        args.extend(['--store=/store', '--volume-mode=' + mode, '--exclusive-open=required',
                     '--attachment-proof=/attachment/receipt.json'])
        for key, field in [('AHADB_POD_UID', 'metadata.uid'), ('AHADB_NODE_NAME', 'spec.nodeName')]:
            env.append({'name': key, 'valueFrom': {'fieldRef': {'fieldPath': field}}})
    need(container['args'] == args, 'bootstrap identity')
    need(container['securityContext'] == {
        'privileged': False, 'allowPrivilegeEscalation': False, 'readOnlyRootFilesystem': True,
        'capabilities': {'drop': ['ALL']},
    } and container['env'] == env
         and 'envFrom' not in container, 'container security')
    ports = {'rpc': PORT[role], 'health': 9090}
    if role == 'log':
        ports.update(heartbeat=7445, snapshot=7446)
    need(container['ports'] == [{'name': n, 'containerPort': p} for n, p in ports.items()], 'listeners')
    for probe, path in [('startup', '/startupz'), ('readiness', '/readyz'), ('liveness', '/livez')]:
        check = container[probe + 'Probe']
        need(check['httpGet'] == {'port': 'health', 'path': path}
             and 0 < check['timeoutSeconds'] < check['periodSeconds'], 'role probes')
    need(pod['terminationGracePeriodSeconds'] == 120 and container['lifecycle'] == {
        'preStop': {'exec': {'command': [COMMAND, 'drain', '--local', '--deadline=90s']}}
    }, 'controlled drain')
    b = v['resources'][role]
    quota = {'cpu': f"{b['cpuMilli']}m", 'memory': f"{b['memoryMiB']}Mi",
             'ephemeral-storage': f"{b['scratchMiB'] + 256}Mi"}
    need(container['resources'] == {'requests': quota, 'limits': quota}, 'resource bounds')
    identity = {'secretName': v['identityPrefix'] + '-' + slot, 'optional': False, 'defaultMode': 0o440,
                'items': [{'key': k, 'path': k} for k in ('ca.crt', 'tls.crt', 'tls.key', 'membership.json')]}
    expected = [{'name': 'identity', 'secret': identity}]
    if role == 'log':
        expected.append({'name': 'attachment', 'secret': {
            'secretName': v['attachmentPrefix'] + '-' + slot, 'optional': False, 'defaultMode': 0o440,
            'items': [{'key': 'receipt.json', 'path': 'receipt.json'}]}})
    expected.append({'name': 'scratch', 'emptyDir': {'sizeLimit': f"{b['scratchMiB']}Mi"}})
    need(pod['volumes'] == expected, 'private volumes')
    mounts = [{'name': 'identity', 'mountPath': '/identity', 'readOnly': True},
              {'name': 'scratch', 'mountPath': '/work'}]
    if role == 'log':
        mounts.append({'name': 'store', 'mountPath': '/store'})
        mounts.append({'name': 'attachment', 'mountPath': '/attachment', 'readOnly': True})
    need(container['volumeMounts'] == mounts, 'mount isolation')


def workload(lookup, role, zone, v):
    slot = role if not zone else f'{role}-{zone}'
    base = 'demo-' + role
    spec = lookup('StatefulSet' if zone else 'Deployment', 'demo-' + slot)['spec']
    common = {'matchLabels': labels(role, v)}
    match = labels(role, v)
    if zone:
        match['ahadb.io/zone'] = zone
    need(spec['selector'] == {'matchLabels': match} and spec['template']['metadata']['labels'] == match,
         'controller selectors')
    need(spec['minReadySeconds'] >= 15, 'stabilization')
    if zone:
        need(spec['replicas'] == 1 and spec['podManagementPolicy'] == 'Parallel'
             and spec['updateStrategy'] == {'type': 'OnDelete'}
             and spec['serviceName'] == (base + '-peer' if role == 'log' else base), 'manual replacement')
    else:
        need(spec['replicas'] == 3 and spec['strategy'] == {
            'type': 'RollingUpdate', 'rollingUpdate': {'maxSurge': 1, 'maxUnavailable': 0}
        }, 'stateless rollout')
    if role == 'log':
        need(spec['persistentVolumeClaimRetentionPolicy'] == {
            'whenScaled': 'Retain', 'whenDeleted': 'Retain'
        }, 'claim retention')
        need(spec['volumeClaimTemplates'] == [{'metadata': {'name': 'store'}, 'spec': {
            'accessModes': ['ReadWriteOncePod' if v['cloud'] == 'eks' else 'ReadWriteOnce'],
            'storageClassName': storage(lookup, zone, v),
            'volumeMode': 'Filesystem', 'resources': {'requests': {'storage': f"{v['volumeGiB']}Gi"}}
        }}], 'exclusive claim')
    else:
        need('volumeClaimTemplates' not in spec, 'no shared store')
    pod = spec['template']['spec']
    selector = {'kubernetes.io/os': 'linux', 'topology.kubernetes.io/region': v['region'],
                POOL_KEY + 'pool': POOL.get(role, role)}
    if zone:
        selector[POOL_KEY + 'capacity'] = 'reserved'
    need(pod['nodeSelector'] == selector, 'capacity pool')
    term = {'key': ZONE, 'operator': 'In', 'values': [zone] if zone else v['zones']}
    need(pod['affinity']['nodeAffinity'][REQUIRED]['nodeSelectorTerms'] == [
        {'matchExpressions': [term]}], 'zone pinning')
    need(pod['affinity']['podAntiAffinity'][REQUIRED] == [
        {'topologyKey': 'kubernetes.io/hostname', 'labelSelector': common}], 'host separation')
    if not zone:
        need(pod['topologySpreadConstraints'] == [{
            'topologyKey': ZONE, 'whenUnsatisfiable': 'DoNotSchedule',
            'maxSkew': 1, 'minDomains': 3, 'labelSelector': common,
        }], 'zone spread')
    pod_policy(pod, role, slot, v)


def validate(documents, v):
    index = {(doc['kind'], doc['metadata']['name']): doc for doc in documents}
    need(len(index) == len(documents) == 33, 'resource inventory')

    def lookup(kind, name):
        doc = index.pop((kind, name))
        need(doc['metadata'].get('namespace') == (None if kind == 'StorageClass' else 'appdb'),
             'namespace')
        return doc

    for role, port in PORT.items():
        name = 'demo-' + role
        match = labels(role, v)
        need(lookup('ServiceAccount', name)['automountServiceAccountToken'] is False, 'account token')
        need(lookup('PodDisruptionBudget', name)['spec'] == {
            'selector': {'matchLabels': match}, 'minAvailable': 2,
            'unhealthyPodEvictionPolicy': 'IfHealthyBudget'}, 'disruption budget')
        expected = {'type': 'ClusterIP', 'publishNotReadyAddresses': False, 'selector': match,
                    'ports': [{'name': 'rpc', 'port': port, 'targetPort': 'rpc'}]}
        if role == 'compute':
            expected['clusterIP'] = 'None'
        need(lookup('Service', name)['spec'] == expected, 'ready-only service')
        if role == 'log':
            need(lookup('Service', name + '-peer')['spec'] == {
                'clusterIP': 'None', 'publishNotReadyAddresses': True, 'selector': match,
                'ports': [{'name': 'heartbeat', 'port': 7445, 'targetPort': 'heartbeat'},
                          {'name': 'append', 'port': 7444, 'targetPort': 'rpc'},
                          {'name': 'snapshot', 'port': 7446, 'targetPort': 'snapshot'}]
            }, 'peer discovery')
        network(lookup('NetworkPolicy', name)['spec'], role, v)
        for zone in v['zones'] if role in ('log', 'compute') else [None]:
            workload(lookup, role, zone, v)
    need(not index, 'no extra objects')

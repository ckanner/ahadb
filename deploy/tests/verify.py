"""Offline T50 render tests. No kubectl, server-side operation or cluster credentials."""
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

import yaml

from policy import REQUIRED, need, validate
from tools import CACHE, ROOT, verify

MATRIX = [('eks', '1.36.8'), ('eks', '1.37.4'), ('vke', '1.36.8')]
IMAGE = 'registry.invalid/ahadb/test@sha256:'
SYNTHETIC = dict(deploymentID='reference', identityPrefix='member', attachmentPrefix='verified',
                 clients='app',
                 operators='ops', storageProxy='storage', image=IMAGE + sha256(b'unpublished').hexdigest())
OVERRIDE = dict(volumeGiB=256, deploymentID='other', identityPrefix='other-tls', attachmentPrefix='new',
                clients='clients', operators='operators', storageProxy='proxy',
                resources={'log': {'cpuMilli': 4000, 'memoryMiB': 8192, 'scratchMiB': 3072}})


def run(args, data, env):
    return subprocess.run([CACHE / args[0], *args[1:]], input=data, text=True, env=env,
                          cwd=ROOT, capture_output=True, timeout=20, check=False)


def helm(env, cloud, version, values, *extra, lint=False, error=None):
    args = (['helm', 'lint', 'ahadb', '--strict'] if lint else
            ['helm', 'template', 'demo', 'ahadb', '--dry-run=client'])
    args.extend(['--namespace', 'appdb', '--kube-version', version])
    if cloud:
        args.extend(['-f', 'profiles/' + cloud + '.yaml'])
    result = run([*args, '-f', '-', *extra], json.dumps(values), env)
    if error:
        need(result.returncode == 1 and error in result.stderr and not result.stdout.strip(),
             f'expected Helm to reject {error!r}, got {result!r}')
    else:
        need(result.returncode == 0, result.stdout + result.stderr)
    return result.stdout


def conform(env, version, stream, reject=False):
    local = str(CACHE / version / '{{.ResourceKind}}{{.KindSuffix}}.json')
    result = run(['kubeconform', '-strict', '-summary', '-output', 'json',
                  '-kubernetes-version', version, '-schema-location', local], stream, env)
    expected = dict(valid=0 if reject else 33, invalid=int(reject), errors=0, skipped=0)
    need(result.returncode == int(reject)
         and json.loads(result.stdout)['summary'] == expected
         and (not reject or 'unrecognizedField' in result.stdout), result.stdout + result.stderr)


def profile(cloud):
    values = yaml.safe_load((ROOT / f'profiles/{cloud}.yaml').read_text())
    prefix = 'us-west-2' if cloud == 'eks' else 'cn-beijing-'
    need(values['cloud'] == cloud and values['region'] == prefix.rstrip('-')
         and values['zones'] == [prefix + zone for zone in 'abc'], 'profile drift')
    return values


def check_matrix(env):
    outputs = {}
    for cloud, version in MATRIX:
        for mode, custom in [('defaults', {}), ('overrides', OVERRIDE)]:
            supplied = SYNTHETIC | custom
            values = yaml.safe_load((ROOT / 'ahadb/values.yaml').read_text()) | profile(cloud)
            values['resources'].update(supplied.get('resources', {}))
            values.update({k: x for k, x in supplied.items() if k != 'resources'})
            helm(env, cloud, version, supplied, lint=True)
            stream = helm(env, cloud, version, supplied)
            conform(env, version, stream)
            docs = list(yaml.safe_load_all(stream))
            validate(docs, values)
            print(f'{cloud} {version} {mode} valid=33 sha256={sha256(stream.encode()).hexdigest()}')
            if custom:
                continue
            outputs[cloud] = (docs, values)
            # An image-only upgrade must leave every resource identity, PVC and selector intact.
            replacement = IMAGE + sha256(b'upgrade').hexdigest()
            upgraded = helm(env, cloud, version, supplied | {'image': replacement}, '--is-upgrade')
            need(upgraded == stream.replace(supplied['image'], replacement), 'upgrade identity drift')
            bad = deepcopy(next(doc for doc in docs if doc['kind'] == 'StatefulSet'))
            bad['spec']['unrecognizedField'] = True
            conform(env, version, json.dumps(bad), reject=True)
    return outputs


def reject_inputs(env):
    cases = [
        ({'image': 'registry.invalid/ahadb/test:latest'}, '/image'),
        ({'image': IMAGE + 'a' * 63}, '/image'),
        ({'image': IMAGE + '0' * 64}, '/image'),
        ({'zones': ['us-west-2a', 'us-west-2b']}, 'minItems'),
        ({'zones': ['us-west-2a', 'us-west-2b', 'us-west-2a']}, 'are equal'),
        ({'zones': ['us-west-2a', 'us-west-2b', 'us-east-2c']}, 'zone does not match region'),
        ({'driver': 'ebs.csi.volcengine.com'}, 'invalid EKS'),
        ({'driver': 'ebs.csi.eks.amazonaws.com'}, '/driver'),
        ({'diskType': 'ESSD_PL0'}, 'invalid EKS'),
        ({'volumeGiB': 8}, '/volumeGiB'),
        ({'resources': {'compute': None}}, "missing property 'compute'"),
        ({'resources': {'log': {'cpuMilli': 0}}}, '/resources/log/cpuMilli'),
        ({'resources': {'gateway': {'memoryMiB': 1}}}, '/resources/gateway/memoryMiB'),
        ({'resources': {'archive': {'scratchMiB': 0}}}, '/resources/archive/scratchMiB'),
        ({'resources': {'manager': {'extra': 1}}}, "additional properties 'extra'"),
        ({'password': 'forbidden'}, "additional properties 'password'"),
        ({'storageClassName': 'shared'}, "additional properties 'storageClassName'"),
        ({'replicas': 1}, "additional properties 'replicas'"),
        ({'identityPrefix': 'Invalid'}, '/identityPrefix'),
        ({'attachmentPrefix': 'member'}, 'separate attachment proof'),
        ({'diskProject': 'project'}, 'diskProject is only for VKE'),
        ({'clients': 'appdb'}, 'distinct namespaces'),
        ({'operators': 'app'}, 'distinct namespaces'),
        ({'storageProxy': 'kube-system'}, 'dedicated application namespaces'),
    ]
    for invalid, error in cases:
        helm(env, 'eks', '1.36.8', SYNTHETIC | invalid, error=error)
    for key in SYNTHETIC:
        missing = {k: x for k, x in SYNTHETIC.items() if k != key}
        helm(env, 'eks', '1.36.8', missing, error=f"missing property '{key}'")
    helm(env, None, '1.36.8', {}, error='missing properties')
    helm(env, 'eks', '1.36.8', {}, '--skip-schema-validation', error='pinned ahadb image is required')
    helm(env, 'vke', '1.36.8', SYNTHETIC | {'driver': 'ebs.csi.aws.com'}, error='invalid VKE')
    helm(env, 'vke', '1.37.4', SYNTHETIC, error='VKE profile requires Kubernetes 1.36')
    for unsupported in ('1.35.0', '1.38.0'):
        helm(env, 'eks', unsupported, SYNTHETIC, error='incompatible with Kubernetes')
    return len(cases) + len(SYNTHETIC) + 6


def reject_mutations(docs, v):
    """Each change must fail the intended independent policy, not another incidental check."""
    by_name = {(d['kind'], d['metadata']['name']): i for i, d in enumerate(docs)}
    first, other, _ = v['zones']
    log = by_name['StatefulSet', 'demo-log-' + first]
    compute = by_name['StatefulSet', 'demo-compute-' + first]
    gateway = by_name['Deployment', 'demo-gateway']
    disk = by_name['StorageClass', f"ahadb-{v['deploymentID']}-{first}"]
    net = by_name['NetworkPolicy', 'demo-gateway']
    pod = ['spec', 'template', 'spec']
    container = pod + ['containers', 0]
    pvc = ['spec', 'volumeClaimTemplates', 0, 'spec']
    cases = [
        (disk, ['reclaimPolicy'], 'Delete', 'disk policy'),
        (disk, ['volumeBindingMode'], 'Immediate', 'disk policy'),
        (disk, ['parameters', 'encrypted'], 'false', 'disk topology'),
        (log, pvc + ['accessModes'], ['ReadWriteOnce' if v['cloud'] == 'eks' else 'ReadWriteOncePod'],
         'exclusive claim'),
        (log, pod + ['volumes', 1, 'secret', 'optional'], True, 'private volumes'),
        (log, container + ['args', -1], '--attachment-proof=none', 'bootstrap identity'),
        (log, container + ['args', -2], '--exclusive-open=off', 'bootstrap identity'),
        (log, pvc + ['storageClassName'], f"ahadb-{v['deploymentID']}-{other}", 'exclusive claim'),
        (log, ['spec', 'persistentVolumeClaimRetentionPolicy', 'whenScaled'], 'Delete', 'claim retention'),
        (log, ['spec', 'updateStrategy', 'type'], 'RollingUpdate', 'manual replacement'),
        (compute, ['spec', 'replicas'], 2, 'manual replacement'),
        (compute, pod + ['volumes', 1], {'name': 'scratch', 'persistentVolumeClaim': {'claimName': 'shared'}},
         'private volumes'),
        (compute, pod + ['affinity', 'podAntiAffinity', REQUIRED], [], 'host separation'),
        (log, pod + ['affinity', 'nodeAffinity', REQUIRED, 'nodeSelectorTerms', 0, 'matchExpressions', 0,
                     'values'], [other], 'zone pinning'),
        (log, pod + ['nodeSelector'], {}, 'capacity pool'),
        (gateway, pod + ['topologySpreadConstraints', 0, 'whenUnsatisfiable'], 'ScheduleAnyway', 'zone spread'),
        (gateway, ['spec', 'strategy', 'rollingUpdate', 'maxUnavailable'], 1, 'stateless rollout'),
        (gateway, pod + ['automountServiceAccountToken'], True, 'pod privileges'),
        (gateway, pod + ['securityContext', 'runAsUser'], 0, 'pod security'),
        (log, container + ['image'], 'floating:latest', 'pinned executable'),
        (log, container + ['args', 7], '--bootstrap=create', 'bootstrap identity'),
        (log, container + ['resources', 'limits'], {}, 'resource bounds'),
        (log, container + ['securityContext', 'privileged'], True, 'container security'),
        (log, container + ['lifecycle', 'preStop'], {'sleep': {'seconds': 1}}, 'controlled drain'),
        (compute, container + ['readinessProbe', 'httpGet', 'path'], '/livez', 'role probes'),
        (compute, container + ['volumeMounts', 0, 'readOnly'], False, 'mount isolation'),
        (net, ['spec', 'ingress', 0, 'from', 0, 'namespaceSelector'], {}, 'allowed edges'),
        (net, ['spec', 'egress'], [], 'allowed edges'),
        (by_name['Service', 'demo-log-peer'], ['spec', 'publishNotReadyAddresses'], False, 'peer discovery'),
        (by_name['Service', 'demo-gateway'], ['spec', 'publishNotReadyAddresses'], True, 'ready-only service'),
        (by_name['PodDisruptionBudget', 'demo-log'], ['spec', 'minAvailable'], 1, 'disruption budget'),
    ]
    for index, path, value, rule in cases:
        bad = docs.copy()
        target = bad[index] = deepcopy(docs[index])
        for key in path[:-1]:
            target = target[key]
        target[path[-1]] = value
        try:
            validate(bad, v)
        except AssertionError as exc:
            need(str(exc) == rule, f'{rule} rejected by wrong guard: {exc}')
        else:
            raise AssertionError(f'accepted {rule} mutation: {path}')
    return len(cases)


def main():
    verify()
    need(yaml.__version__ == '6.0.5', 'install the locked PyYAML wheel')
    with TemporaryDirectory(dir=CACHE) as home:
        env = {'HOME': home, 'KUBECONFIG': os.devnull, 'PATH': '/usr/bin:/bin', 'TMPDIR': home}
        env.update({f'HELM_{key}_HOME': str(Path(home) / key) for key in ('CONFIG', 'DATA', 'CACHE')})
        outputs = check_matrix(env)
        invalid = reject_inputs(env)
        mutations = sum(reject_mutations(*result) for result in outputs.values())
        print(f'T50 static PASS: {len(MATRIX)} image upgrades, {len(MATRIX)} strict schema rejections, '
              f'{invalid} bad inputs and {mutations} policy mutations rejected. Cluster NOT_RUN.')


if __name__ == '__main__':
    main()

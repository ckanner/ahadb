"""Download only public release archives and schemas. Validation never calls fetch()."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import io
import json
from pathlib import Path
import platform
import tarfile
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
CACHE = ROOT / '.test-tools' / 'vendor'
LOCK = json.loads(Path(__file__).with_name('toolchain.json').read_text())
ARCH = {'arm64': 'arm64', 'aarch64': 'arm64', 'x86_64': 'amd64'}[platform.machine()]
PLATFORM = platform.system().lower() + '-' + ARCH


def artifacts():
    for name in ('helm', 'kubeconform'):
        tool = LOCK[name]
        version = tool['version']
        if name == 'helm':
            url = f'https://get.helm.sh/helm-v{version}-{PLATFORM}.tar.gz'
            member = PLATFORM + '/helm'
        else:
            url = (f'https://github.com/yannh/kubeconform/releases/download/v{version}/'
                   f'kubeconform-{PLATFORM}.tar.gz')
            member = 'kubeconform'
        yield CACHE / name, tool['binaries'][PLATFORM], url, (tool['archives'][PLATFORM], member)
    revision = LOCK['schemaRevision']
    for version, files in LOCK['schemas'].items():
        for name, digest in files.items():
            url = (f'https://raw.githubusercontent.com/yannh/kubernetes-json-schema/{revision}/'
                   f'v{version}-standalone-strict/{name}')
            yield CACHE / version / name, digest, url, None


def checked(data, expected, source):
    if sha256(data).hexdigest() != expected:
        raise ValueError(f'integrity mismatch: {source}')
    return data


def verify():
    for path, digest, _, _ in artifacts():
        checked(path.read_bytes(), digest, path)


def fetch(item):
    path, digest, url, archive = item
    if path.exists() and sha256(path.read_bytes()).hexdigest() == digest:
        return
    with urlopen(url, timeout=60) as response:
        data = response.read(64 * 1024 * 1024)
    if archive:
        expected, member = archive
        with tarfile.open(fileobj=io.BytesIO(checked(data, expected, url))) as source:
            entry = source.getmember(member)
            if not entry.isfile() or entry.size > 120 * 1024 * 1024:
                raise ValueError(member)
            data = source.extractfile(entry).read()
    path.parent.mkdir(exist_ok=True, parents=True)
    path.write_bytes(checked(data, digest, url))
    if archive:
        path.chmod(0o755)


if __name__ == '__main__':
    with ThreadPoolExecutor(max_workers=4) as workers:
        list(workers.map(fetch, artifacts()))
    verify()
    print(f"Verified {PLATFORM}, Helm {LOCK['helm']['version']}, "
          f"kubeconform {LOCK['kubeconform']['version']}, schemas {sorted(LOCK['schemas'])}")

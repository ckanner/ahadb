"""Launch only a new kind cluster on a dedicated, disposable Linux VM."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import secrets
import signal
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import resources as k  # noqa: E402

TOOLS = {
    "kind": ("https://kind.sigs.k8s.io/dl/v0.33.0/kind-linux-amd64",
             "aee6151561422756b764a4ae28e7f44cda5af5a9eead3cc9985112b1de8d8e0d"),
    "kubectl": ("https://dl.k8s.io/release/v1.36.8/bin/linux/amd64/kubectl",
                "ce77dd448bc306a1dee7b5913fa805b2dd1d6039340b8032b17be1b1c0c79f4d"),
}
SOCKET = Path("/var/run/docker.sock")


def environment(root):
    # Construct the child environment from scratch. No ambient credential
    # helpers, proxy variables, kuberc, remote Docker or Kubernetes endpoints.
    return {
        "PATH": f"{root}/bin:/usr/bin:/bin:/usr/local/bin", "HOME": str(root),
        "TMPDIR": str(root), "KUBECONFIG": str(root / "kubeconfig"),
        "KUBECTL_KUBERC": "false", "KIND_EXPERIMENTAL_PROVIDER": "docker",
        "DOCKER_HOST": f"unix://{SOCKET}", "DOCKER_CONFIG": str(root / "docker"),
        "LC_ALL": "C.UTF-8",
    }


class CommandFailure(RuntimeError):
    """A short operation name and exit status, without bodies or credentials."""


def run(*args, data=None, timeout=60, label=None):
    proc = subprocess.run(args, input=data, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          timeout=timeout, check=False)
    # In particular, do not log rejected Secrets or kubeconfig --raw.
    if proc.returncode:
        detail = label or " ".join(map(str, args[:2]))
        raise CommandFailure(f"{detail} exited {proc.returncode}")
    return proc.stdout.decode().strip()


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def tools(root):
    for command, (url, expected) in TOOLS.items():
        target = root / "bin" / command
        run("curl", "-qfsSL", "--proto", "=https", "--proto-redir", "=https",
            "--retry", "2", "--max-time", "120", "--output", target, url, timeout=380)
        assert sha(target) == expected
        target.chmod(0o500)
        print(f"PIN {command} sha256={expected}")


def image(root, binary, tag):
    # Never send the repository, home directory, fixture keys or credentials
    # as Docker build context. The executable is the one used for prepare.
    build = root / "context"
    build.mkdir()
    (build / "Dockerfile").write_bytes((HERE / "Dockerfile").read_bytes())
    (build / "ahadb-node").write_bytes(binary.read_bytes())
    run("docker", "build", "--network=none", "--pull", "--tag", tag, build, timeout=240)
    expected = sha(binary)
    observed = run("docker", "run", "--rm", "--network=none", "--read-only",
                   "--cap-drop=ALL", "--security-opt=no-new-privileges",
                   "--entrypoint=/usr/bin/sha256sum", tag, "/usr/local/bin/ahadb-node")
    assert observed.split()[0] == expected
    print(f"PIN node sha256={expected}")


def verify_context(doc, context, address):
    # The official kind binary just created exactly one new embedded identity.
    assert re.fullmatch(r"127\.0\.0\.1:[1-9]\d{0,4}", address)
    assert 0 < int(address.split(":")[1]) < 65536
    assert doc["current-context"] == context
    assert doc["contexts"] == [{"name": context, "context": {"cluster": context, "user": context}}]
    cluster, = doc["clusters"]
    user, = doc["users"]
    assert cluster["name"] == user["name"] == context
    assert set(cluster["cluster"]) == {"certificate-authority-data", "server"}
    assert cluster["cluster"]["server"] == "https://" + address
    assert cluster["cluster"]["certificate-authority-data"]
    assert set(user["user"]) == {"client-certificate-data", "client-key-data"}
    assert all(user["user"].values())


class Lab:
    def __init__(self, root):
        self.root = root
        self.name = f"ahadb-{secrets.token_hex(8)}"
        self.tag = f"localhost/ahadb-node:{self.name}"
        self.context = f"kind-{self.name}"
        self.config = root / "kubeconfig"
        self.workers = {}
        self._trusted = False

    def docker_node(self, node, role):
        assert role in ("control-plane", "worker")
        assert re.fullmatch(self.name + ("-worker[23]?" if role == "worker"
                                         else "-control-plane"), node)
        labels = json.loads(run("docker", "inspect", "--type=container", "--format",
                                "{{json .Config.Labels}}", node))
        assert labels["io.x-k8s.kind.cluster"] == self.name
        assert labels["io.x-k8s.kind.role"] == role

    def authorize(self):
        assert self.config == Path(os.environ["KUBECONFIG"])
        assert self.config.is_file() and not self.config.is_symlink()
        assert self.config.stat().st_mode & 0o077 == 0
        control = self.name + "-control-plane"
        self.docker_node(control, "control-plane")
        bound = run("docker", "port", control, "6443/tcp")
        doc = json.loads(run("kubectl", "--kubeconfig", self.config,
                             "config", "view", "--raw", "-o", "json"))
        verify_context(doc, self.context, bound)
        self._trusted = True
        versions = json.loads(run(*self.command("version", "-o", "json", namespaced=False)))
        assert versions["clientVersion"]["gitVersion"] == "v1.36.8"
        assert versions["serverVersion"]["gitVersion"] == "v1.36.4"

    def command(self, *args, namespaced=True):
        assert self._trusted
        base = ["kubectl", "--kubeconfig", self.config, "--context", self.context]
        if namespaced:
            base.extend(["--namespace", k.NS])
        return [*base, *args]

    def create(self, obj):
        what = obj["kind"] + "/" + obj["metadata"]["name"]
        for extra in [["--dry-run=server"], []]:
            cmd = self.command("create", "--validate=strict", *extra, "-f", "-", "-o", "name",
                               namespaced="namespace" in obj["metadata"])
            action = "dry-run" if extra else "create"
            run(*cmd, data=json.dumps(obj).encode(), label=f"{action} {what}")

    def get(self, name, *, namespaced=True):
        return json.loads(run(*self.command("get", name, "-o", "json", namespaced=namespaced),
                              label=f"get {name}"))

    def cli(self, *args, timeout=60):
        return run(*self.command(*args), timeout=timeout, label=" ".join(args[:2]))

    def data_present(self, i):
        return bool(run("docker", "exec", self.workers[i], "find", f"{k.DATA}/ahadb",
                        "-mindepth", "1", "-maxdepth", "1", "-print", "-quit"))

    def running(self, i, container):
        actual = run("docker", "exec", self.workers[i], "crictl", "ps",
                     "--id", container, "--state", "running", "--quiet")
        assert not actual or container == actual
        return bool(actual)

    def prepare_workers(self):
        run(*self.command("wait", "--for=condition=Ready", "--timeout=150s",
                          "nodes", "--all", namespaced=False), timeout=170)
        nodes = self.get("nodes", namespaced=False)["items"]
        assert len(nodes) == 4
        for i in k.VOTERS:
            node, = [item["metadata"]["name"] for item in nodes
                     if k.worker(i).items() <= item["metadata"]["labels"].items()]
            self.docker_node(node, "worker")
            # Volumes live inside newly created workers. No hostPath from the
            # runner, no privileged Pod and no dependency on a cloud CSI.
            volume = [k.DATA, f"{k.DATA}/ahadb"]
            run("docker", "exec", node, "mkdir", "-m", "0700", *volume)
            run("docker", "exec", node, "chown", f"{k.UID}:{k.UID}", *volume)
            self.workers[i] = node
        assert len(set(self.workers.values())) == 3

    @contextmanager
    def start(self, binary):
        assert not self.config.exists()
        # A dedicated machine is mandatory. Never join an earlier kind network.
        assert not run("docker", "ps", "--all", "--quiet")
        assert not run("docker", "network", "ls", "--filter", "name=^kind$", "--quiet")
        assert not run("docker", "image", "ls", "--quiet", self.tag)
        print("PLATFORM Docker", run("docker", "version", "--format", "{{.Server.Version}}"))
        tools(self.root)
        config = self.root / "kind.yaml"
        config.write_text(json.dumps(k.kind()))
        cluster = ["cluster", "--name", self.name, "--kubeconfig", self.config]
        try:
            image(self.root, binary, self.tag)
            try:
                run("kind", "create", *cluster, "--config", config, "--wait", "150s", timeout=420)
                self.authorize()
                self.prepare_workers()
                run("kind", "load", "docker-image", "--name", self.name, self.tag, timeout=200)
                yield self
            finally:
                self._trusted = False
                run("kind", "delete", *cluster, timeout=150)
                assert not run("docker", "ps", "--all", "--quiet",
                               "--filter", f"label=io.x-k8s.kind.cluster={self.name}")
                network = run("docker", "network", "ls", "--filter", "name=^kind$", "--quiet")
                if network:
                    run("docker", "network", "rm", network)
        finally:
            if run("docker", "image", "ls", "--quiet", self.tag):
                run("docker", "image", "rm", self.tag)
            assert not run("docker", "image", "ls", "--quiet", self.tag)


def main():
    if not __debug__ or not sys.flags.isolated or not sys.dont_write_bytecode:
        raise SystemExit("use python3 -I -B, with assertions enabled")
    if len(sys.argv) != 3 or sys.argv[1] != "--disposable-linux-vm":
        raise SystemExit("expected --disposable-linux-vm <locked-linux-ahadb-node>")
    if (sys.platform != "linux" or platform.machine() != "x86_64"
            or SOCKET.is_symlink() or not SOCKET.is_socket()):
        raise SystemExit("a disposable Linux amd64 VM with a local Docker daemon is required")
    binary = Path(sys.argv[2]).resolve(strict=True)
    os.umask(0o077)
    os.environ.clear()
    with tempfile.TemporaryDirectory(prefix="ahadb-kind-", dir="/tmp") as tmp:
        root = Path(tmp)
        (root / "bin").mkdir()
        (root / "docker").mkdir()
        os.environ.update(environment(root))
        os.chdir(root)
        signal.signal(signal.SIGTERM, signal.default_int_handler)
        from exercise import exercise
        with Lab(root).start(binary) as lab:
            exercise(lab, binary)
    print("KIND_CLEAN cluster=deleted image=removed temporary=removed")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Show source locations and safe operation names, never request/response bodies.
        frame = exc.__traceback__
        while frame:
            print(Path(frame.tb_frame.f_code.co_filename).name, frame.tb_lineno, file=sys.stderr)
            frame = frame.tb_next
        detail = str(exc) if type(exc) is CommandFailure else type(exc).__name__
        raise SystemExit(f"KIND_FAILED {detail}") from None

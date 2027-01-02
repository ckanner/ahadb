"""Offline checks. No daemon, cluster, ambient kubeconfig or external endpoint."""
import asyncio
from base64 import b64decode
from copy import deepcopy
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import ephemeral  # noqa: E402
import exercise  # noqa: E402
import resources as k  # noqa: E402
import cluster_fixture as f  # noqa: E402

IPS = {2: "10.96.1.2", 3: "10.96.1.3"}


class Contract(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.lab = ephemeral.Lab(self.root)

    def test_scoped_process_environment_and_commands(self):
        env = ephemeral.environment(self.root)
        self.assertEqual(env["HOME"], str(self.root))
        self.assertEqual(env["DOCKER_CONFIG"], str(self.root / "docker"))
        self.assertEqual(env["DOCKER_HOST"], "unix:///var/run/docker.sock")
        self.assertEqual(env["KUBECONFIG"], str(self.lab.config))
        self.assertEqual(set(env), {"HOME", "TMPDIR", "PATH", "KUBECONFIG", "KUBECTL_KUBERC",
                                    "DOCKER_CONFIG", "DOCKER_HOST", "KIND_EXPERIMENTAL_PROVIDER",
                                    "LC_ALL"})
        with self.assertRaises(AssertionError):
            self.lab.command("get", "pods")
        self.lab._trusted = True
        args = self.lab.command("get", "pods")
        self.assertEqual(args, ["kubectl", "--kubeconfig", self.lab.config, "--context",
                                self.lab.context, "--namespace", k.NS, "get", "pods"])

    def test_verify_embedded_identity_before_any_kubernetes_api_request(self):
        self.lab.config.write_text("fixture")
        self.lab.config.chmod(0o600)
        control = self.lab.name + "-control-plane"
        name = self.lab.context
        addr = "127.0.0.1:35432"
        config = {
            "current-context": name,
            "contexts": [{"name": name, "context": {"cluster": name, "user": name}}],
            "clusters": [{"name": name, "cluster": {
                "certificate-authority-data": "test", "server": "https://" + addr}}],
            "users": [{"name": name, "user": {
                "client-certificate-data": "test", "client-key-data": "test"}}],
        }
        labels = {"io.x-k8s.kind.cluster": self.lab.name, "io.x-k8s.kind.role": "control-plane"}
        versions = {"clientVersion": {"gitVersion": "v1.36.8"},
                    "serverVersion": {"gitVersion": "v1.36.4"}}
        with patch.dict(ephemeral.os.environ, {"KUBECONFIG": str(self.lab.config)}):
            with patch.object(ephemeral, "run", side_effect=[
                    json.dumps(labels), "127.0.0.1:1", json.dumps(config)]) as run:
                with self.assertRaises(AssertionError):
                    self.lab.authorize()
                self.assertFalse(self.lab._trusted)
                self.assertEqual(run.call_count, 3)
                self.assertEqual(run.call_args.args[:4],
                                 ("kubectl", "--kubeconfig", self.lab.config, "config"))
            with patch.object(ephemeral, "run", side_effect=[
                    json.dumps(labels), addr, json.dumps(config), json.dumps(versions)]) as run:
                self.lab.authorize()
                self.assertTrue(self.lab._trusted)
                self.assertEqual(run.call_args_list[1].args,
                                 ("docker", "port", control, "6443/tcp"))
                self.assertEqual(run.call_args.args, tuple(
                    self.lab.command("version", "-o", "json", namespaced=False)))

    def test_worker_checks_require_exact_containerd_identity_and_physical_directory(self):
        node = self.lab.name + "-worker"
        self.lab.workers[1] = node
        cid = "ab" * 32
        self.assertEqual(exercise.container_id("containerd://" + cid), cid)
        for wrong in ("cri-o://" + cid, cid, "containerd://" + cid[:12], "containerd://" + cid + " "):
            with self.assertRaises(AssertionError):
                exercise.container_id(wrong)
        with patch.object(ephemeral, "run", side_effect=[
                cid, "", cid[:12], cid + "\n" + cid, "", "active"]) as run:
            self.assertTrue(self.lab.running(1, cid))
            self.assertEqual(run.call_args.args, ("docker", "exec", node, "crictl", "ps",
                                                 "--id", cid, "--state", "running", "--quiet"))
            self.assertFalse(self.lab.running(1, cid))
            for _ in range(2):
                with self.assertRaises(AssertionError):
                    self.lab.running(1, cid)
            self.assertFalse(self.lab.data_present(1))
            self.assertTrue(self.lab.data_present(1))
            self.assertIn(k.DATA + "/ahadb", run.call_args.args)

    def test_worker_label_and_zone_must_select_a_single_distinct_node_each(self):
        self.lab._trusted = True
        nodes = [{"metadata": {"name": self.lab.name + "-control-plane", "labels": {}}}]
        for i in k.VOTERS:
            suffix = "" if i == 1 else str(i)
            nodes.append({"metadata": {"name": self.lab.name + "-worker" + suffix,
                                       "labels": k.worker(i)}})
        with (patch.object(ephemeral, "run") as run,
              patch.object(self.lab, "docker_node") as check,
              patch.object(self.lab, "get", return_value={"items": nodes})):
            self.lab.prepare_workers()
            self.assertEqual(len(set(self.lab.workers.values())), 3)
            self.assertEqual(check.call_count, 3)
            self.assertEqual(run.call_count, 7)
            self.assertEqual(run.call_args.args[3:],
                             ("chown", f"{k.UID}:{k.UID}", k.DATA, k.DATA + "/ahadb"))
            nodes[-1]["metadata"]["labels"] = k.worker(1)
            with self.assertRaises(ValueError):
                self.lab.prepare_workers()

    def test_every_write_uses_strict_preflight_with_exact_same_bytes_and_scope(self):
        self.lab._trusted = True
        for obj in [k.namespace(), k.storage(1)[0], k.storage(1)[1], k.service(3)]:
            with patch.object(ephemeral, "run") as run:
                self.lab.create(obj)
                dry, write = run.call_args_list
                self.assertIn("--dry-run=server", dry.args)
                self.assertEqual(write.args, tuple(x for x in dry.args if x != "--dry-run=server"))
                self.assertIn("--validate=strict", write.args)
                self.assertEqual("--namespace" in write.args, "namespace" in obj["metadata"])
                self.assertEqual(dry.kwargs["data"], write.kwargs["data"])
                self.assertEqual(json.loads(write.kwargs["data"]), obj)
        with patch.object(ephemeral, "run", side_effect=ephemeral.CommandFailure("rejected")) as run:
            with self.assertRaises(ephemeral.CommandFailure):
                self.lab.create(k.namespace())
            self.assertEqual(run.call_count, 1)

    def test_only_one_new_embedded_loopback_context(self):
        name = self.lab.context
        addr = "127.0.0.1:34443"
        doc = {
            "current-context": name,
            "contexts": [{"name": name, "context": {"cluster": name, "user": name}}],
            "clusters": [{"name": name, "cluster": {
                "certificate-authority-data": "test", "server": "https://" + addr}}],
            "users": [{"name": name, "user": {
                "client-certificate-data": "test", "client-key-data": "test"}}],
        }
        ephemeral.verify_context(doc, name, addr)
        for bad in [
            lambda d: d.update({"current-context": "other"}),
            lambda d: d["users"].append(d["users"][0]),
            lambda d: d["contexts"][0]["context"].update(user="other"),
            lambda d: d["clusters"][0]["cluster"].update(server="https://127.0.0.1:1"),
            lambda d: d["clusters"][0]["cluster"].update({"proxy-url": "unused"}),
            lambda d: d["clusters"][0]["cluster"].update({"insecure-skip-tls-verify": True}),
            lambda d: d["users"][0]["user"].update({"exec": {}}),
            lambda d: d["users"][0]["user"].update({"client-key": "/unused"}),
        ]:
            changed = deepcopy(doc)
            bad(changed)
            with self.assertRaises((ValueError, AssertionError)):
                ephemeral.verify_context(changed, name, addr)
        for wrong in ["localhost:34443", "192.0.2.1:6443", "127.0.0.1:65536"]:
            with self.assertRaises(AssertionError):
                ephemeral.verify_context(doc, name, wrong)

    def test_refuse_existing_containers_network_and_tag_before_cleanup(self):
        for calls in [["container"], ["", "existing"], ["", "", "same-tag"]]:
            with patch.object(ephemeral, "run", side_effect=calls) as call:
                with self.assertRaises(AssertionError), self.lab.start(None):
                    self.fail("entered a pre-existing environment")
                self.assertEqual(call.call_count, len(calls))
                self.assertEqual({c.args[0] for c in call.call_args_list}, {"docker"})

    def test_failure_still_deletes_only_the_new_named_cluster(self):
        with (patch.object(ephemeral, "run", return_value="") as command, patch("builtins.print"),
              patch.object(ephemeral, "tools"), patch.object(ephemeral, "image"),
              patch.object(self.lab, "authorize"), patch.object(self.lab, "prepare_workers")):
            with self.assertRaisesRegex(ValueError, "sentinel"), self.lab.start(None):
                raise ValueError("sentinel")
        calls = [call.args for call in command.call_args_list if call.args[0] == "kind"]
        self.assertEqual([c[1] for c in calls], ["create", "load", "delete"])
        self.assertTrue(all(c[c.index("--name") + 1] == self.lab.name for c in calls))
        for c in [calls[0], calls[-1]]:
            self.assertEqual(c[c.index("--kubeconfig") + 1], self.lab.config)

    def test_worker_local_volume_and_pod_isolation(self):
        cfg = k.kind()
        self.assertEqual(cfg["networking"]["apiServerAddress"], "127.0.0.1")
        self.assertEqual([n["role"] for n in cfg["nodes"]], ["control-plane"] + ["worker"] * 3)
        self.assertTrue(all(n["image"] == k.NODE for n in cfg["nodes"]))
        self.assertRegex(k.NODE, r"^kindest/node:v1\.36\.4@sha256:[0-9a-f]{64}$")
        for i in k.VOTERS:
            pv, pvc = k.storage(i)
            name = f"voter-{i}"
            self.assertEqual(pv["metadata"]["name"], name)
            self.assertEqual(pv["spec"]["local"], {"path": k.DATA})
            self.assertEqual(pv["spec"]["persistentVolumeReclaimPolicy"], "Retain")
            self.assertEqual(pv["spec"]["claimRef"], {"namespace": k.NS, "name": name})
            self.assertEqual(pvc["spec"]["volumeName"], name)
            self.assertEqual(pvc["spec"]["storageClassName"], "")
            labels = cfg["nodes"][i]["labels"]
            self.assertEqual(labels, {k.VOTER: str(i), k.ZONE: f"local-{i}"})
            affinity = pv["spec"]["nodeAffinity"]["required"]["nodeSelectorTerms"]
            self.assertEqual({m["key"]: m["values"][0] for m in affinity[0]["matchExpressions"]},
                             labels)
            pod = k.pod(i, "test", self.lab.tag)["spec"]
            self.assertEqual(pod["nodeSelector"], labels)
            self.assertEqual(pod["restartPolicy"], "Never")
            self.assertEqual(pod["readinessGates"], [{"conditionType": k.GATE}])
            self.assertFalse(pod["automountServiceAccountToken"] or pod["enableServiceLinks"])
            self.assertFalse({"hostNetwork", "hostPID", "hostIPC"} & pod.keys())
            self.assertTrue(pod["securityContext"]["runAsNonRoot"])
            container, = pod["containers"]
            self.assertEqual(container["imagePullPolicy"], "Never")
            self.assertTrue(container["securityContext"]["readOnlyRootFilesystem"])
            self.assertFalse(container["securityContext"]["allowPrivilegeEscalation"])
            self.assertEqual(container["securityContext"]["capabilities"]["drop"], ["ALL"])
            self.assertEqual(pod["volumes"][1]["persistentVolumeClaim"]["claimName"], name)
            self.assertNotIn("hostPath", json.dumps(pod))

    def test_peer_routes_and_closed_client_ports(self):
        self.assertEqual(f.VOTERS, k.VOTERS)
        for i, peers in {
            1: ["10.96.1.2:8512", "10.96.1.3:8513"],
            2: ["0.0.0.0:8512", "10.96.1.3:8523"],
            3: ["0.0.0.0:8513", "0.0.0.0:8523"],
        }.items():
            cfg = k.boot(i, [1, 1, 1], IPS, "test")
            self.assertEqual(cfg["peers"], peers)
            self.assertEqual(cfg["client"], "127.0.0.1:8422")
            allowed = k.policy(i)["spec"]
            self.assertEqual(len(allowed["ingress"]), i - 1)
            self.assertEqual(len(allowed["egress"]), 3 - i)
            self.assertNotIn("8422", json.dumps(allowed))
            if i > 1:
                svc = k.service(i)["spec"]
                self.assertEqual(svc["type"], "ClusterIP")
                self.assertTrue(svc["publishNotReadyAddresses"])
                self.assertEqual([p["port"] for p in svc["ports"]],
                                 [int(h.split(":")[1]) for h in peers if h.startswith("0.")])
        with self.assertRaises(AssertionError):
            k.boot(1, [1, 1, 1], {2: "192.0.2.1", 3: IPS[3]}, "test")

    def test_fresh_boot_and_local_secret_with_real_sans(self):
        def fixture_bundle(args, timeout):
            self.assertEqual(args[1], "prepare")
            args[3].write_bytes(b"fixture bytes only")
            args[3].chmod(0o600)
            return f"AHADB_BUNDLE {f.digest(args[3].read_bytes())}\n".encode()

        with (patch.object(f.subprocess, "check_output", side_effect=fixture_bundle),
              patch.object(f, "allocate", return_value=({}, {}))):
            fixture = f.Cluster(self.root, sys.executable)
        for i in k.VOTERS:
            name = f"node-{i}"
            cfg = k.boot(i, [1, 1, 1], IPS, fixture.pin)
            expected = [1, 1, 1]
            expected[i - 1] += 1
            newer = k.boot(i, expected, IPS, fixture.pin)
            self.assertEqual((cfg["boot"], cfg["mode"]), (100 + i, "create"))
            self.assertEqual((newer["boot"], newer["mode"]), (200 + i, "fenced"))
            self.assertEqual(newer["launches"], expected)
            self.assertEqual(cfg["launches"], [1, 1, 1])
            obj = k.secret(self.root, name, cfg)
            files = {n: b64decode(data, validate=True) for n, data in obj["data"].items()}
            self.assertTrue(obj["immutable"])
            self.assertEqual(json.loads(files["boot.json"]), cfg)
            self.assertEqual({n for n in files if n.endswith((".key", ".private"))},
                             {"peer.key", "client.key"})
            self.assertEqual(files["peer.key"], (self.root / f"peer-{i}.key").read_bytes())
            self.assertFalse(any(token.encode() in files["grants.json"]
                                 for token in fixture.tokens.values()))
            for key, host in [("client", "localhost"),
                              (f"peer-{i}", f"n{i:032x}.d{1:032x}.ahadb.internal")]:
                cert = subprocess.check_output(["openssl", "x509", "-inform", "DER",
                                                "-noout", "-text"], input=files[f"{key}.der"])
                self.assertIn(f"DNS:{host}".encode(), cert)

    def test_failed_restart_or_changed_claim_cannot_become_a_new_volume(self):
        app = exercise.Deployment.__new__(exercise.Deployment)
        app.c = SimpleNamespace(generation=[1, 1, 1])
        app.pods = {}
        app.volumes = {1: ("claim", "pv")}
        app.lab = Mock()
        for generation, present, uid in [(1, False, "claim"), (0, True, "claim"), (1, True, "new")]:
            app.c.generation[0] = generation
            app.lab.data_present.return_value = present
            app.volume = Mock(return_value=(uid, "pv"))
            with self.assertRaises(AssertionError):
                app.start(1)
            app.lab.create.assert_not_called()

    def test_exact_receipt_compare_rejects_changed_raw_bytes(self):
        (self.root / "request-1").write_bytes(f.record(1, 1))
        for code, value, valid in [
            ("COMMITTED", b"value", True), ("COMMITTED", b"value ", False),
            ("UNKNOWN", b"value", False),
        ]:
            client = SimpleNamespace(lookup=AsyncMock(return_value=SimpleNamespace(code=code,
                                                                                   raw=value)))
            fixture = SimpleNamespace(root=self.root, client=lambda _: client, tokens={2: "test"})
            check = exercise.compare(fixture, 1, [b"value"])
            if valid:
                asyncio.run(check)
            else:
                with self.assertRaises(AssertionError):
                    asyncio.run(check)

    def test_sanitized_failures_and_two_file_image_context(self):
        bad = SimpleNamespace(returncode=1, stdout=b"private", stderr=b"private")
        with patch.object(ephemeral.subprocess, "run", return_value=bad):
            with self.assertRaises(ephemeral.CommandFailure) as error:
                ephemeral.run("kubectl", "--kubeconfig", data=b"private", label="secret creation")
            self.assertNotIn("private", str(error.exception))
        binary = self.root / "synthetic"
        binary.write_bytes(b"synthetic")
        with (patch.object(ephemeral, "run", side_effect=["", ephemeral.sha(binary)]) as invoke,
              patch("builtins.print")):
            ephemeral.image(self.root, binary, self.lab.tag)
        files = {p.name for p in (self.root / "context").iterdir()}
        self.assertEqual(files, {"ahadb-node", "Dockerfile"})
        self.assertIn("--network=none", invoke.call_args_list[0].args)
        self.assertNotIn("push", str(invoke.call_args_list))
        dockerfile = (HERE / "Dockerfile").read_text()
        self.assertRegex(dockerfile, r"FROM docker\.io/library/ubuntu:24\.04@sha256:[0-9a-f]{64}")
        self.assertIn("USER 65532:65532", dockerfile)
        self.assertIn('CMD ["serve", "/config", "/data/ahadb"]', dockerfile)


    def test_unrelated_worker_and_reused_configuration_are_never_accepted(self):
        self.lab.config.write_text("private synthetic placeholder")
        self.lab.config.chmod(0o600)
        false = json.dumps({"io.x-k8s.kind.cluster": "old", "io.x-k8s.kind.role": "control-plane"})
        with patch.object(ephemeral, "run", return_value=false) as command:
            with patch.dict(ephemeral.os.environ, {"KUBECONFIG": str(self.root / "stale")}):
                with self.assertRaises(AssertionError):
                    self.lab.authorize()
            command.assert_not_called()
            with patch.dict(ephemeral.os.environ, {"KUBECONFIG": str(self.lab.config)}):
                with self.assertRaises(AssertionError):
                    self.lab.authorize()
            self.assertEqual(command.call_count, 1)
            self.assertEqual(command.call_args.args[:2], ("docker", "inspect"))
            self.assertFalse(self.lab._trusted)

    def test_simultaneous_and_single_reboot_vectors_and_no_implicit_pod_ready(self):
        app = exercise.Deployment.__new__(exercise.Deployment)
        app.c = SimpleNamespace(generation=[0, 0, 0], check=lambda: None, pin="test",
                                children={}, root=self.root)
        app.pods, app.seen, app.addresses = {}, set(), IPS
        app.lab = Mock()
        app.lab.tag = "synthetic"
        app.lab.workers = {i: f"worker-{i}" for i in k.VOTERS}
        app.lab.running.return_value = True
        app.lab.data_present.return_value = False
        app.volumes = {i: (f"claim-{i}", f"disk-{i}") for i in k.VOTERS}
        app.volume = app.volumes.__getitem__

        def state(path):
            i = int(path.split("-")[1])
            return {"metadata": {"uid": path}, "spec": {"nodeName": app.lab.workers[i]},
                    "status": {"phase": "Running", "conditions": [
                        {"type": "Ready", "status": "False"}], "containerStatuses": [{
                            "restartCount": 0, "state": {"running": {}},
                            "containerID": "containerd://" + str(i) * 64}]}}

        app.lab.get.side_effect = state
        with (patch.object(k, "secret", return_value={}) as secret,
              patch.object(exercise, "port_forward") as forward):
            app.start(*k.VOTERS)
            self.assertEqual(forward.call_count, 3)
            app.c.children[2] = Mock()
            app.lab.running.return_value = False
            app.lab.data_present.return_value = True
            app.lab.cli.return_value = ""
            app.stop(2)
            app.lab.running.return_value = True
            app.start(2)
            boots = [call.args[2] for call in secret.call_args_list]
            self.assertEqual([b["launches"] for b in boots], [[1, 1, 1]] * 3 + [[1, 2, 1]])
            self.assertEqual([b["boot"] for b in boots], [101, 102, 103, 202])
            self.assertEqual(len(app.seen), 4)
            app.c.children[1] = Mock()
            app.lab.running.return_value = False
            app.stop(1)
            app.lab.running.return_value = True
            wrong = state("pod/node-1-boot-2")
            wrong["status"]["conditions"][0]["status"] = "True"
            app.lab.get.side_effect = [wrong]
            with self.assertRaises(AssertionError):
                app.start(1)
            self.assertEqual(forward.call_count, 4)

    def test_ambiguous_write_fails_without_a_second_post(self):
        fixture = SimpleNamespace(client=lambda n: None)
        receipts = []
        uncertain = SimpleNamespace(code="UNKNOWN", raw=b"")
        with (patch.object(exercise, "owner", new=AsyncMock(return_value=2)),
              patch.object(exercise, "issue", new=AsyncMock(return_value=uncertain)) as issue):
            with self.assertRaises(AssertionError):
                asyncio.run(exercise.advance(fixture, receipts))
            issue.assert_awaited_once()
            self.assertFalse(receipts)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("assertions required")
    unittest.main()

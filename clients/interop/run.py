"""Generate one temporary localhost identity, then run the process-level oracle."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
with tempfile.TemporaryDirectory(prefix="ahadb-client-") as directory:
    root = Path(directory)
    config = root / "openssl.cnf"
    config.write_text("""[req]
distinguished_name = dn
prompt = no
x509_extensions = extensions
[dn]
CN = localhost
[extensions]
subjectAltName = DNS:localhost
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature
extendedKeyUsage = serverAuth
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid:always
""")
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-config", str(config), "-keyout", str(root / "key.pem"), "-out", str(root / "cert.pem"),
    ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=15)
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", PYTHONPATH=str(HERE.parent / "python/src"))
    env.pop("NODE_V8_COVERAGE", None)
    env.pop("COVERAGE_PROCESS_START", None)
    subprocess.run(["node", str(HERE / "observe.mjs"), sys.executable, directory],
                   cwd=HERE, env=env, check=True, timeout=50)

"""Real trusted TLS, invalid certificate and clean-wheel product checks."""

import ipaddress
import os
import ssl
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID, ExtendedKeyUsageOID

from test_crawl_policy import OK, ROBOTS, site

pytestmark = pytest.mark.integration


def tls_fixture(tmp_path):
    now = datetime.now(timezone.utc)
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Local fixture CA")])
    ca = (x509.CertificateBuilder().subject_name(ca_name).issuer_name(ca_name)
          .public_key(ca_key.public_key()).serial_number(x509.random_serial_number())
          .not_valid_before(now - timedelta(days=1)).not_valid_after(now + timedelta(days=1))
          .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
          .sign(ca_key, hashes.SHA256()))
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "127.0.0.1")])
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(ca_name)
            .public_key(key.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(days=1)).not_valid_after(now + timedelta(days=1))
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]),
                           critical=False)
            .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
            .sign(ca_key, hashes.SHA256()))
    root = tmp_path / "ca.pem"
    leaf = tmp_path / "server.pem"
    private = tmp_path / "server.key"
    root.write_bytes(ca.public_bytes(serialization.Encoding.PEM))
    leaf.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    private.write_bytes(key.private_bytes(serialization.Encoding.PEM,
                                          serialization.PrivateFormat.PKCS8,
                                          serialization.NoEncryption()))
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(leaf, private)
    return context, root


def cli(url, output, env):
    return subprocess.run(
        [sys.executable, "-c", "from parsingutil.cli import main; main()",
         "-u", url, "--allow-local", "--max-pages", "1",
         "--content-format", "html", "-o", str(output)],
        env=env, capture_output=True, text=True, timeout=40,
    )


def test_trusted_https_and_certificate_hostname_validation(tmp_path):
    context, root = tls_fixture(tmp_path)
    with site({"/robots.txt": ROBOTS, "/": OK}, tls_context=context) as (seed, hits):
        trusted = dict(os.environ, SSL_CERT_FILE=str(root))
        success = cli(seed, tmp_path / "trusted", trusted)
        assert success.returncode == 0, success.stdout + success.stderr
        assert hits["/"] == hits["/robots.txt"] == 1
        untrusted = dict(os.environ)
        untrusted.pop("SSL_CERT_FILE", None)
        rejected = cli(seed, tmp_path / "untrusted", untrusted)
        assert rejected.returncode == 1
        assert hits["/"] == hits["/robots.txt"] == 1
        wrong_host = cli(seed.replace("127.0.0.1", "localhost"), tmp_path / "wrong-host", trusted)
        assert wrong_host.returncode == 1
        assert hits["/"] == hits["/robots.txt"] == 1


def test_installed_wheel_renders_javascript(tmp_path):
    import parsingutil
    if os.environ.get("PARSINGUTIL_VERIFY_WHEEL") == "1":
        assert Path(parsingutil.__file__).is_relative_to(Path(sys.prefix))
    body = b"""<html><body><main>initial</main><script>
    document.querySelector('main').textContent = 'Installed wheel rendered DOM';
    </script></body></html>"""
    with site({"/robots.txt": ROBOTS, "/": (200, {"Content-Type": "text/html"}, body)}) as (seed, hits):
        result = cli(seed, tmp_path / "output", dict(os.environ))
        assert result.returncode == 0, result.stdout + result.stderr
        artifact, = (tmp_path / "output").glob("*/*.html")
        assert "Installed wheel rendered DOM" in artifact.read_text()
        assert hits["/"] == hits["/robots.txt"] == 1

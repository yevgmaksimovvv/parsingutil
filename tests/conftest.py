from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest


@pytest.fixture
def local_site():
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/robots.txt":
                content = b"User-agent: *\nAllow: /\n"
                content_type = "text/plain"
            elif self.path in ("/", "/about"):
                title = "Home" if self.path == "/" else "About"
                links = '<a href="/about">About</a>' if self.path == "/" else ""
                content = f"""<!doctype html><html lang="en"><head><title>{title}</title></head>
                <body><main><h1>{title} documentation</h1><p>This local fixture explains
                reproducible datasets with meaningful content and source attribution.
                It contains enough words for the crawler to extract useful information.</p>
                <p>Пример данных</p>{links}</main></body></html>""".encode("utf-8")
                content_type = "text/html; charset=utf-8"
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/"
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


@pytest.fixture(scope="session")
def isolated_launcher(tmp_path_factory):
    """Provision the approved exact-path sandbox exception only in test CI."""
    import os
    import shlex
    import shutil
    import subprocess
    from pathlib import Path
    from playwright.sync_api import sync_playwright

    if os.environ.get("PARSINGUTIL_CHROMIUM_LAUNCHER"):
        yield os.environ["PARSINGUTIL_CHROMIUM_LAUNCHER"]
        return
    if os.environ.get("PARSINGUTIL_TEST_PROVISION") != "1":
        pytest.fail("Set PARSINGUTIL_CHROMIUM_LAUNCHER to the provisioned launcher")
    assert os.geteuid() != 0
    tools = {name: shutil.which(name) for name in
             ("sudo", "unshare", "setpriv", "apparmor_parser", "install", "rm")}
    assert all(tools.values()), "CI namespace provisioning tools missing"
    directory = tmp_path_factory.mktemp("chromium-launcher")
    with sync_playwright() as pw:
        binary = os.path.realpath(pw.chromium.executable_path)
    assert Path(binary).is_file()
    profile_name = f"parsingutil-integration-{os.getpid()}"
    profile_path = "/etc/apparmor.d/" + profile_name
    installed = loaded = False

    def privileged(*args):
        subprocess.run([tools["sudo"], "-n", *args], check=True,
                       capture_output=True, timeout=15)

    try:
        if Path("/proc/sys/kernel/apparmor_restrict_unprivileged_userns").read_text().strip() == "1":
            source = directory / profile_name
            source.write_text(
                "abi <abi/4.0>,\ninclude <tunables/global>\n\n"
                f"profile {profile_name} {binary} flags=(unconfined) {{\n"
                "    userns,\n}\n",
                encoding="utf-8",
            )
            privileged(tools["install"], "-o", "root", "-g", "root",
                       "-m", "0444", str(source), profile_path)
            installed = True
            privileged(tools["apparmor_parser"], "-r", "-W", profile_path)
            loaded = True
        script = """
uid=$1
gid=$2
binary=$3
setpriv=$4
shift 4
exec 3<&0 4>&1
exec 0</dev/null
exec 1>&2
exec "$setpriv" --reuid="$uid" --regid="$gid" --init-groups -- "$binary" "$@"
"""
        q = shlex.quote
        launcher = directory / "isolated-chromium"
        launcher.write_text(
            "#!/bin/sh\nset -eu\nexec 0<&3 1>&4\n"
            f"exec {q(tools['sudo'])} -n {q(tools['unshare'])} --net -- "
            f"/bin/sh -c {q(script)} parsingutil {os.getuid()} {os.getgid()} "
            f"{q(binary)} {q(tools['setpriv'])} \"$@\"\n",
            encoding="utf-8",
        )
        launcher.chmod(0o700)
        yield str(launcher)
    finally:
        try:
            if loaded:
                privileged(tools["apparmor_parser"], "-R", profile_path)
        finally:
            if installed:
                privileged(tools["rm"], "-f", profile_path)


@pytest.fixture(autouse=True)
def provision_integration_browser(request, monkeypatch):
    if request.node.get_closest_marker("integration"):
        launcher = request.getfixturevalue("isolated_launcher")
        monkeypatch.setenv("PARSINGUTIL_CHROMIUM_LAUNCHER", launcher)

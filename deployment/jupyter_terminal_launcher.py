#!/usr/bin/env python3
"""Launch the observatory supervisor in a Jupyter-managed terminal."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import shlex
import ssl
import urllib.request

import websockets


ROOT = Path(__file__).resolve().parent.parent
RUNTIME_ROOT = ROOT / ".runtime"


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"[start] Jupyter environment variable {name} is missing")
    return value


def _ssl_context() -> ssl.SSLContext:
    context = ssl.create_default_context()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    context.load_cert_chain(
        certfile=_required("JUPYTERHUB_SSL_CERTFILE"),
        keyfile=_required("JUPYTERHUB_SSL_KEYFILE"),
    )
    return context


def _create_terminal(context: ssl.SSLContext) -> str:
    prefix = _required("JUPYTERHUB_SERVICE_PREFIX").strip("/")
    url = f"https://127.0.0.1:8443/{prefix}/api/terminals"
    request = urllib.request.Request(
        url,
        data=b"{}",
        method="POST",
        headers={
            "Authorization": f"token {_required('JUPYTERHUB_API_TOKEN')}",
            "Content-Type": "application/json",
        },
    )
    with urllib.request.urlopen(request, context=context, timeout=10) as response:
        terminal = json.load(response)
    name = terminal.get("name")
    if not isinstance(name, str) or not name:
        raise SystemExit("[start] Jupyter did not return a terminal name")
    return name


async def _run_command(context: ssl.SSLContext, terminal_name: str) -> None:
    prefix = _required("JUPYTERHUB_SERVICE_PREFIX").strip("/")
    url = (
        f"wss://127.0.0.1:8443/{prefix}/terminals/websocket/"
        f"{terminal_name}"
    )
    supervisor = ROOT / "deployment" / "jupyter_supervise.sh"
    command = f"exec {shlex.quote(str(supervisor))}\r"
    async with websockets.connect(
        url,
        ssl=context,
        additional_headers={
            "Authorization": f"token {_required('JUPYTERHUB_API_TOKEN')}",
        },
        origin="https://127.0.0.1:8443",
        proxy=None,
        open_timeout=10,
        close_timeout=2,
    ) as websocket:
        await websocket.send(json.dumps(["stdin", command]))
        await asyncio.sleep(0.5)


def main() -> None:
    context = _ssl_context()
    terminal_name = _create_terminal(context)
    RUNTIME_ROOT.mkdir(mode=0o700, parents=True, exist_ok=True)
    (RUNTIME_ROOT / "jupyter-terminal").write_text(
        f"{terminal_name}\n",
        encoding="utf-8",
    )
    asyncio.run(_run_command(context, terminal_name))


if __name__ == "__main__":
    main()

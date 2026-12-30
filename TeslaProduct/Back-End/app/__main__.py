import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import socket

import uvicorn

from .config import Settings, load_settings
from .main import create_app


class PortalServer(uvicorn.Server):
    def __init__(self, settings: Settings):
        self.settings = settings
        super().__init__(uvicorn.Config(
            create_app(settings), host="127.0.0.1", port=settings.port,
            proxy_headers=False, access_log=False,
        ))

    async def startup(self, sockets=None) -> None:
        await super().startup(sockets=sockets)
        if self.started:
            version = os.getenv("PORTAL_BUILD_VERSION")
            if version:
                print(f"Portal version: {version}", flush=True)
            print(f"Local sign-in: http://localhost:{self.settings.port}/", flush=True)
            status = "listening; access code required" if self.settings.listen_lan else "configured"
            print(f"Server IP sign-in ({status}): {self.settings.server_ip_origin}/", flush=True)
            print(f"Domain sign-in (configured): {self.settings.public_origin}/", flush=True)
            if self.settings.development_mode:
                if self.settings.skip_login:
                    print("Local test sign-in skipped: Product analyst", flush=True)
                if self.settings.development_code_is_fixed:
                    print("Development access code: configured privately", flush=True)
                else:
                    print(f"Development access code: {self.settings.development_code}", flush=True)
                if self.settings.development_session_no_expiry:
                    print("Development sessions have no server-side time limit.", flush=True)


def run_portal(settings: Settings) -> None:
    server = PortalServer(settings)
    if not settings.listen_lan:
        server.run()
        return
    with ExitStack() as stack:
        listeners = []
        for host in ("127.0.0.1", settings.server_ip):
            listener = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_STREAM))
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind((host, settings.port))
            listener.listen()
            listeners.append(listener)
        server.run(sockets=listeners)


def main() -> None:
    parser = argparse.ArgumentParser(description="Start the TeslaProduct FastAPI backend.")
    parser.add_argument("--development", action="store_true", help="Start the local test sign-in on port 18144.")
    parser.add_argument("--live-data", action="store_true", help="Use the protected local ClickHouse connection for testing.")
    parser.add_argument("--skip-login", action="store_true", help="Open the local portal as the test Product analyst.")
    parser.add_argument("--listen-lan", action="store_true", help="Enable access-code sign-in on the configured development LAN IP.")
    parser.add_argument("--env-file", type=Path, help="Load a separate environment file.")
    args = parser.parse_args()
    if args.listen_lan and not args.development:
        parser.error("--listen-lan requires --development")
    if args.live_data and not args.development:
        parser.error("--live-data requires --development")
    if args.skip_login and not args.development:
        parser.error("--skip-login requires --development")
    settings = load_settings(
        development=args.development, live_data=args.live_data, skip_login=args.skip_login,
        listen_lan=args.listen_lan, env_file=args.env_file,
    )
    run_portal(settings)


if __name__ == "__main__":
    main()

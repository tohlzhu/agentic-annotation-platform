"""Run the gateway: python -m aap.gateway --config gateway.yaml"""

import argparse

import uvicorn

from aap import telemetry
from aap.gateway.app import create_app
from aap.gateway.config import load_config


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    telemetry.setup_tracing("aap-model-gateway")
    try:
        uvicorn.run(create_app(load_config(args.config)), host=args.host, port=args.port, log_level="info")
    finally:
        telemetry.shutdown()


if __name__ == "__main__":
    main()

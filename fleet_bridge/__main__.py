import asyncio

from . import bridge, metrics
from .config import Settings
from .logging_setup import configure_logging


def main() -> None:
    settings = Settings()
    configure_logging(settings.log_level)
    metrics.serve_metrics(settings.metrics_port)
    asyncio.run(bridge.run(settings))


if __name__ == "__main__":
    main()

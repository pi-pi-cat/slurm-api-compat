import argparse
import asyncio

from slurm_api_compat.config import load_settings
from slurm_api_compat.worker_runtime import create_worker_runtime


async def async_main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run slurm-api-compat worker")
    parser.add_argument("--once", action="store_true", help="process one worker tick and exit")
    args = parser.parse_args(argv)

    runtime = await create_worker_runtime(load_settings())
    if args.once:
        await runtime.run_once()
    else:
        await runtime.run_forever()
    return 0


def main() -> int:
    return asyncio.run(async_main())


if __name__ == "__main__":
    raise SystemExit(main())

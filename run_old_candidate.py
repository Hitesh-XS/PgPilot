import asyncio
import logging
from dataclasses import replace

from proxy.config import Settings
from proxy.server import ProxyServer
from proxy.router.canary import CanaryScorer
from ml.serve.model import LatencyModel
from ml.serve.reloader import ModelReloader
from ml.serve.scorer import ModelScorer


OLD_PATH = "ml/models/high_concurrency_holdout_20261219.json"
CANDIDATE_PATH = "ml/models/static_high_concurrency_20261220_candidate.json"


async def main():
    logging.basicConfig(
        level="INFO",
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    settings = replace(
        Settings.from_env(),
        listen_port=6435,
        admin_port=9194,
        telemetry_stream="pgp:telemetry:old_candidate_20261220",
        policy_version="old-vs-candidate-20261220",
        model_path="",
        control_plane_url="",
        cache_enabled=False,
    )

    old_model = LatencyModel()
    candidate_model = LatencyModel()

    old_reloader = ModelReloader(old_model, OLD_PATH, 30)
    candidate_reloader = ModelReloader(candidate_model, CANDIDATE_PATH, 30)

    await old_reloader.start()
    await candidate_reloader.start()

    try:
        if not old_model.ready or not candidate_model.ready:
            raise RuntimeError("Both models must load successfully")

        canary = CanaryScorer(
            ModelScorer(old_model, "p50"),
            ModelScorer(candidate_model, "p50"),
            percent=50.0,
        )

        server = ProxyServer(settings, scorer=canary)
        await server.start()

        logging.info(
            "Old-vs-candidate experiment ready: port=6435, admin=9194, split=50/50"
        )

        try:
            await server.serve_forever()
        finally:
            await server.stop()

    finally:
        await candidate_reloader.stop()
        await old_reloader.stop()


if __name__ == "__main__":
    asyncio.run(main())

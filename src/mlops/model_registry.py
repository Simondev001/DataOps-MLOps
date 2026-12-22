"""Model registration and explicit, metric-gated alias promotion."""

import argparse
import math
import os
import uuid
from datetime import datetime, timezone

from mlflow import MlflowClient

MODEL_NAME = os.getenv("MLFLOW_REGISTERED_MODEL_NAME", "air-quality-pm25")


def register_version(client, model_uri, run_id, tags=None):
    """Reuse the version for this training run when registration is retried."""
    import mlflow

    token = None
    while True:
        page = client.search_model_versions(f"name = '{MODEL_NAME}'", page_token=token)
        for version in page:
            if version.run_id == run_id:
                return version
        token = page.token
        if not token:
            break
    return mlflow.register_model(model_uri, MODEL_NAME, tags=tags or {})


def _validate(client, version):
    run = client.get_run(version.run_id)
    rmse = run.data.metrics.get("rmse")
    limit = float(os.getenv("DATA12_MAX_RMSE", "15"))
    if (run.info.status != "FINISHED" or rmse is None or not math.isfinite(rmse)
            or not math.isfinite(limit) or limit < 0 or not 0 <= rmse <= limit):
        raise ValueError("Version requires a finished run and RMSE within DATA12_MAX_RMSE")


def promote(client, version_number, action, reason):
    """Promote to staging/production or restore a previously deployed version."""
    if action not in {"staging", "production", "rollback"} or not reason.strip():
        raise ValueError("Provide a valid action and a reason")
    version = client.get_model_version(MODEL_NAME, str(version_number))
    _validate(client, version)
    if action == "staging":
        client.set_model_version_tag(MODEL_NAME, str(version_number), "validated", "true")
        alias = "staging"
    else:
        if version.tags.get("validated") != "true":
            raise ValueError("Version must be validated in staging first")
        if action == "production":
            staged = client.get_model_version_by_alias(MODEL_NAME, "staging")
            if str(staged.version) != str(version_number):
                raise ValueError("Production requires the current staging version")
        elif version.tags.get("deployed") != "true":
            raise ValueError("Rollback requires a previously deployed version")
        alias = "production"
    client.set_registered_model_alias(MODEL_NAME, alias, str(version_number))
    if alias == "production":
        client.set_model_version_tag(MODEL_NAME, str(version_number), "deployed", "true")
    stamp = datetime.now(timezone.utc).isoformat()
    client.set_model_version_tag(MODEL_NAME, str(version_number),
                                "transition." + uuid.uuid4().hex, f"{stamp} {action}: {reason}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["register-run", "staging", "production", "rollback"])
    parser.add_argument("version", help="Registry version, or MLflow run ID for register-run")
    parser.add_argument("--reason", default="")
    args = parser.parse_args()
    from src.mlops.model_api import TRACKING_URI
    client = MlflowClient(tracking_uri=TRACKING_URI, registry_uri=TRACKING_URI)
    if args.action == "register-run":
        run = client.get_run(args.version)
        if run.info.status != "FINISHED" or "rmse" not in run.data.metrics:
            raise ValueError("Only a finished model run with RMSE can be registered")
        algorithm = run.data.params.get("model_name", run.info.run_name)
        register_version(client, f"runs:/{args.version}/model", args.version,
                         {"algorithm": algorithm, "registered_from_existing_run": "true"})
        return
    if not args.reason:
        parser.error("promotion actions require --reason")
    promote(client, args.version, args.action, args.reason)


if __name__ == "__main__":
    main()

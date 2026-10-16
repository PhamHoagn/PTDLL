"""Create a clearly labeled infrastructure test run and round-trip an artifact."""
import tempfile
import sys
from pathlib import Path

from dotenv import dotenv_values
from mlflow import MlflowClient
import mlflow


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    env = dotenv_values(Path(__file__).resolve().parent / '.env')
    uri = f"http://127.0.0.1:{env.get('MLFLOW_PORT', '5000')}"
    mlflow.set_tracking_uri(uri)
    client = MlflowClient(tracking_uri=uri)
    name = 'environment-smoke-test'
    experiment = client.get_experiment_by_name(name)
    experiment_id = experiment.experiment_id if experiment else client.create_experiment(name)
    run = client.create_run(experiment_id, tags={'purpose': 'infrastructure-test', 'is_synthetic': 'true'})
    run_id = run.info.run_id
    try:
        text = 'Storage persistence and MLflow artifact smoke test. Not training data.'
        client.log_text(run_id, text, 'checks/storage.txt')
        with tempfile.TemporaryDirectory() as destination:
            filename = client.download_artifacts(run_id, 'checks/storage.txt', destination)
            assert Path(filename).read_text(encoding='utf-8') == text
        client.set_terminated(run_id)
        print(f'PASS MLflow artifact upload/download run={run_id}')
    except Exception as error:
        client.set_terminated(run_id, status='FAILED')
        print(f'FAIL MLflow artifacts: {type(error).__name__}')
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())

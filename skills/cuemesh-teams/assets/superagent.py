"""Run a CueMesh studio team plan. Reuse the ID to resume the same plan."""

import argparse
import os

from cuemesh import CueMeshClient, TeamStep, run_team


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("execution_id")
    parser.add_argument("task")
    args = parser.parse_args()
    client = CueMeshClient(
        os.environ.get("CUEMESH_URL", "http://127.0.0.1:7474"),
        token=os.environ.get("CUEMESH_TOKEN"),
    )
    results = run_team(
        client,
        args.execution_id,
        [
            TeamStep("coordinator", "Draft the work brief and acceptance criteria."),
            TeamStep("reviewer", "Review the preceding brief and return your verdict."),
        ],
        args.task,
    )
    print(results[-1].output)


if __name__ == "__main__":
    main()

"""Run the experimental Local L-B0 baseline on an explicit verified database."""
import argparse
from regime.local_lb0 import run_local_lb0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--serving-db', required=True)
    parser.add_argument('--expected-serving-db-sha256', required=True)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--artifact-root', required=True)
    args = parser.parse_args()
    result = run_local_lb0(db_path=args.serving_db, expected_sha256=args.expected_serving_db_sha256,
                           run_id=args.run_id, artifact_root=args.artifact_root)
    print(f"{result['run_id']}: {result['status']}")


if __name__ == '__main__':
    main()

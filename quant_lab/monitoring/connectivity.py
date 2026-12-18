"""Explicit optional metadata/account checks; no orders or market-data retrieval."""

import argparse
from pathlib import Path

from quant_lab.config.settings import Settings
from quant_lab.data.providers.clients import databento_metadata_client
from quant_lab.execution.paper import paper_account_client


def check_alpaca(settings: Settings) -> dict[str, object]:
    account = paper_account_client(settings).get_account()
    return {
        name: getattr(account, name, None)
        for name in (
            "status",
            "trading_blocked",
            "options_approved_level",
            "options_trading_level",
        )
    }


def check_databento(settings: Settings, dataset: str) -> dict[str, object]:
    client = databento_metadata_client(settings)
    # Metadata only. list_datasets alone does not establish account entitlements.
    datasets = client.metadata.list_datasets()
    if dataset not in datasets:
        raise ValueError("Requested dataset is not in the metadata catalog")
    schemas = client.metadata.list_schemas(dataset=dataset)
    return {
        "dataset": dataset,
        "schemas": schemas,
        "entitlements": "Unverified; metadata visibility is not download authorization",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("provider", choices=["alpaca", "databento"])
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--dataset", default="OPRA.PILLAR")
    args = parser.parse_args()
    try:
        settings = Settings.load(args.env_file)
        result = (
            check_alpaca(settings)
            if args.provider == "alpaca"
            else check_databento(settings, args.dataset)
        )
    except Exception:
        # SDK exception strings can include request details. Never echo them.
        parser.exit(1, "Connectivity check failed; verify credentials, permissions and network.\n")
    print(result)


if __name__ == "__main__":
    main()


import re
import unicodedata

from google.cloud import storage

from gustavo_sdk.infrastructure.common.utils import get_logger
from gustavo_sdk.infrastructure.integration.ibge_client import IBGEClient
from gustavo_sdk.infrastructure.integration.gcp.gcp import GCP


logger = get_logger(__name__)


def normalize_field_name(field_name: str) -> str:
    """
    Normalize field names to be compatible with BigQuery.
    """

    if not isinstance(field_name, str):
        raise TypeError("Field names must be strings")

    normalized = unicodedata.normalize(
        "NFKD",
        field_name,
    ).encode("ascii", "ignore").decode("ascii")

    normalized = re.sub(
        r"[^a-zA-Z0-9_]",
        "_",
        normalized,
    )

    normalized = re.sub(
        r"_+",
        "_",
        normalized,
    ).strip("_")

    if not normalized:
        raise ValueError(
            f"Invalid field name: {field_name}"
        )

    if normalized[0].isdigit():
        normalized = f"field_{normalized}"

    if len(normalized) > 300:
        raise ValueError(
            f"Field name exceeds 300 characters: {field_name}"
        )

    return normalized


def normalize_record(record: dict) -> dict:
    """
    Recursively normalize dictionary keys,
    including nested dictionaries and lists.
    """

    normalized_record = {}

    for key, value in record.items():

        normalized_key = normalize_field_name(key)

        if normalized_key in normalized_record:
            raise ValueError(
                f"Field name collision after normalization: "
                f"{key} -> {normalized_key}"
            )

        if isinstance(value, dict):
            normalized_value = normalize_record(value)

        elif isinstance(value, list):
            normalized_value = [
                normalize_record(item)
                if isinstance(item, dict)
                else item
                for item in value
            ]

        else:
            normalized_value = value

        normalized_record[normalized_key] = normalized_value

    return normalized_record


class IBGEToBucketJob:

    def __init__(
        self,
        client: IBGEClient,
        bucket_name: str,
        bucket_prefix: str,
        credentials_json: dict,
    ) -> None:

        if not isinstance(bucket_name, str) or not bucket_name.strip():
            raise ValueError("Bucket name cannot be empty")

        if not isinstance(bucket_prefix, str) or not bucket_prefix.strip():
            raise ValueError("Bucket prefix cannot be empty")

        if not isinstance(credentials_json, dict):
            raise TypeError("Credentials must be a dictionary")

        if not isinstance(client, IBGEClient):
            raise TypeError("Client must be an IBGEClient instance")

        self.client = client
        self.bucket_name = bucket_name
        self.bucket_prefix = bucket_prefix

        self.gcp = GCP(
            service=storage,
            credentials_json=credentials_json,
        )

    def run(self, endpoint: str) -> None:

        if not isinstance(endpoint, str) or not endpoint.strip():
            raise ValueError("Endpoint cannot be empty")

        logger.info(
            f"Starting IBGE ETL job for endpoint: {endpoint}"
        )

        try:
            data = self.client.get(endpoint)

            if not isinstance(data, list):
                raise TypeError(
                    f"Expected a list response from endpoint: {endpoint}"
                )

            if not data:
                raise ValueError(
                    f"No data returned from IBGE endpoint: {endpoint}"
                )

            if not all(isinstance(record, dict) for record in data):
                raise TypeError(
                    f"Invalid record structure returned by endpoint: {endpoint}"
                )

            normalized_data = [
                normalize_record(record)
                for record in data
            ]

            self.gcp.upload_parquet_file(
                bucket_name=self.bucket_name,
                bucket_prefix=self.bucket_prefix,
                data=normalized_data,
            )

            logger.info(
                f"IBGE ETL job finished successfully. "
                f"Endpoint: {endpoint} | "
                f"Total records: {len(normalized_data)}"
            )

        except Exception:
            logger.exception(
                f"IBGE ETL job failed for endpoint: {endpoint}"
            )
            raise

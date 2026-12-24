
from google.cloud import storage

from gustavo_sdk.infrastructure.common.utils import get_logger
from gustavo_sdk.infrastructure.integration.ibge_client import IBGEClient
from gustavo_sdk.infrastructure.integration.gcp.gcp import GCP


logger = get_logger(__name__)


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

            self.gcp.upload_parquet_file(
                bucket_name=self.bucket_name,
                bucket_prefix=self.bucket_prefix,
                data=data,
            )

            logger.info(
                f"IBGE ETL job finished successfully. "
                f"Endpoint: {endpoint} | "
                f"Total records: {len(data)}"
            )

        except Exception:
            logger.exception(
                f"IBGE ETL job failed for endpoint: {endpoint}"
            )
            raise

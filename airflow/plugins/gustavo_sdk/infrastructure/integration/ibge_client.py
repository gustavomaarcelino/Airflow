
from typing import Any

import requests

from gustavo_sdk.infrastructure.common.utils import get_logger

logger = get_logger(__name__)


class IBGEClient:

    BASE_URL = "https://servicodados.ibge.gov.br/api/v1/localidades"

    def __init__(self, timeout: int = 30) -> None:

        if isinstance(timeout, bool) or not isinstance(timeout, int):
            raise TypeError("Timeout must be an integer")

        if timeout <= 0:
            raise ValueError("Timeout must be greater than zero")

        self.base_url = self.BASE_URL
        self.timeout = timeout
        self.session = requests.Session()

        self.session.headers.update({
            "Accept": "application/json"
        })

        logger.info("IBGEClient initialized")

    def get(self, endpoint: str) -> list[dict[str, Any]]:

        if not isinstance(endpoint, str):
            raise TypeError("Endpoint must be a string")

        endpoint = endpoint.strip().strip("/")

        if not endpoint:
            raise ValueError("Endpoint cannot be empty")

        if "?" in endpoint or "#" in endpoint:
            raise ValueError(
                "Endpoint cannot contain query strings or fragments"
            )

        if any(
            part in {"", ".", ".."}
            for part in endpoint.split("/")
        ):
            raise ValueError("Invalid endpoint path")

        url = f"{self.base_url}/{endpoint}"

        logger.info(
            f"Requesting IBGE endpoint: {endpoint}"
        )

        try:
            response = self.session.get(
                url,
                timeout=self.timeout
            )

            response.raise_for_status()

        except requests.exceptions.Timeout:
            logger.exception(
                f"Timeout requesting endpoint: {endpoint}"
            )
            raise

        except requests.exceptions.HTTPError:
            logger.exception(
                f"HTTP error requesting endpoint: {endpoint}"
            )
            raise

        except requests.exceptions.RequestException:
            logger.exception(
                f"Request failed for endpoint: {endpoint}"
            )
            raise

        try:
            data = response.json()

        except requests.exceptions.JSONDecodeError as error:
            logger.exception(
                f"Invalid JSON from endpoint: {endpoint}"
            )

            raise ValueError(
                "IBGE returned an invalid JSON response"
            ) from error

        if not isinstance(data, list):
            raise ValueError(
                f"Expected a list from endpoint: {endpoint}"
            )

        if not all(
            isinstance(record, dict)
            for record in data
        ):
            raise ValueError(
                f"Expected dictionary records from endpoint: {endpoint}"
            )

        logger.info(
            f"Endpoint {endpoint} returned {len(data)} records"
        )

        return data

    def close(self) -> None:

        self.session.close()

        logger.info(
            "IBGE HTTP session closed"
        )

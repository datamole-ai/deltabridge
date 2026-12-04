from __future__ import annotations

from datetime import datetime, timedelta
from functools import partial
from typing import Any

from azure.core import PipelineClient
from azure.core.credentials import AccessToken, TokenCredential
from azure.core.pipeline.policies import BearerTokenCredentialPolicy
from azure.core.rest import HttpRequest
from azure.identity import ChainedTokenCredential, DefaultAzureCredential

from deltabridge.client import DeltaTableClient

# Application ID of Azure Databricks
_DATABRICKS_SCOPE = '2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default'
# Databricks vends 1-hour SAS tokens internally for uc:// tables without
# exposing expiration_time; rebuild 5 minutes before expiry.
_CATALOG_MANAGED_MAX_TABLE_AGE = timedelta(minutes=55)


class AzureDatabricksDeltaClient:
    """Databricks client reads Unity Catalog tables with vended credentials.

    Parameters
    ----------
    workspace_url
        URL of the Azure Databricks workspace.
    credential
        Azure credential which is used to authenticate to Databricks.
        A DefaultAzureCredential is used if no credential is provided.
    """

    def __init__(
        self,
        workspace_url: str,
        credential: TokenCredential | ChainedTokenCredential | None = None,
    ):
        self._workspace_url = workspace_url.rstrip('/')
        self._api_url = f'{self._workspace_url}/api/2.1/unity-catalog'
        self._credential = credential or DefaultAzureCredential()
        self._token_obj: AccessToken | None = None
        self._client = PipelineClient(
            base_url=workspace_url,
            per_retry_policies=[
                BearerTokenCredentialPolicy(
                    self._credential,
                    _DATABRICKS_SCOPE,
                )
            ],
        )
        # Vended credentials per table ID, as they only cover one table
        self._credentials: dict[str, dict[str, Any]] = {}

    def get_table_client(self, table_name: str) -> DeltaTableClient:
        """
        Get a table client for the given Unity Catalog table.

        Parameters
        ----------
        table_name: str
            Full name of the table, i.e. `catalog.schema.table`.

        Returns
        -------
        DeltaTableClient
            A table client for the given table.
        """
        table = self._request('GET', f'tables/{table_name}')
        properties = table.get('properties') or {}
        if properties.get('delta.feature.catalogManaged') == 'supported':
            return DeltaTableClient(
                table_uri=f'uc://{table_name}',
                storage_options_fn=self._get_uc_storage_options,
                max_table_age=_CATALOG_MANAGED_MAX_TABLE_AGE,
            )
        return DeltaTableClient(
            table_uri=table['storage_location'],
            storage_options_fn=partial(
                self._get_storage_options, table['table_id']
            ),
        )

    def _get_token(self) -> AccessToken:
        """Return a cached Databricks token, refreshing near expiry."""
        # 5 minutes before expiry, matching vended credential refresh buffer
        if (
            self._token_obj is None
            or self._token_obj.expires_on - 300 <= datetime.now().timestamp()
        ):
            self._token_obj = self._credential.get_token(_DATABRICKS_SCOPE)
        return self._token_obj

    def _get_uc_storage_options(self) -> dict[str, str]:
        """Get Unity Catalog storage options for catalog-managed tables."""
        return {
            'databricks_host': self._workspace_url,
            'databricks_token': self._get_token().token,
        }

    def _get_credentials(self, table_id: str) -> dict[str, Any]:
        return self._request(
            'POST',
            'temporary-table-credentials',
            json={'table_id': table_id, 'operation': 'READ'},
        )

    def _refresh_credentials(self, table_id: str) -> None:
        """Refresh the credentials if they are expired or close to expiry."""
        credentials = self._credentials.get(table_id)
        # 5 minutes before expiry, so that a long scan started now does not
        # outlive the credentials
        if (
            credentials is None
            or credentials['expiration_time'] / 1000 - 300
            <= datetime.now().timestamp()
        ):
            self._credentials[table_id] = self._get_credentials(table_id)

    def _get_storage_options(self, table_id: str) -> dict[str, str]:
        """Get the storage options for the Delta table."""
        self._refresh_credentials(table_id)
        credentials = self._credentials[table_id]
        sas_token = credentials['azure_user_delegation_sas']['sas_token']
        return {'azure_storage_sas_key': sas_token}

    def _request(
        self, method: str, path: str, **kwargs: Any
    ) -> dict[str, Any]:
        request = HttpRequest(method, f'{self._api_url}/{path}', **kwargs)
        response = self._client.send_request(request)
        response.raise_for_status()
        return response.json()

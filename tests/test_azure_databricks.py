from datetime import datetime, timedelta
from unittest.mock import Mock

import pytest
from azure.core.credentials import AccessToken, TokenCredential

from deltabridge.azure import AzureDatabricksDeltaClient
from deltabridge.azure.databricks import (
    _CATALOG_MANAGED_MAX_TABLE_AGE,
    _DATABRICKS_SCOPE,
)


@pytest.fixture
def credential():
    return Mock(spec=TokenCredential)


@pytest.fixture
def delta_client(credential):
    return AzureDatabricksDeltaClient(
        workspace_url='https://adb-123.azuredatabricks.net/',
        credential=credential,
    )


def test_databricks_client_get_table_client(delta_client, mocker):
    delta_table_client = mocker.patch(
        'deltabridge.azure.databricks.DeltaTableClient'
    )
    request = mocker.patch.object(
        delta_client,
        '_request',
        return_value={'table_id': 'table-id', 'storage_location': 'abfss://t'},
    )

    delta_client.get_table_client('catalog.schema.table')

    request.assert_called_once_with('GET', 'tables/catalog.schema.table')
    assert delta_table_client.call_args.kwargs['table_uri'] == 'abfss://t'
    assert 'max_table_age' not in delta_table_client.call_args.kwargs


def test_databricks_client_get_table_client_catalog_managed(
    delta_client, mocker
):
    delta_table_client = mocker.patch(
        'deltabridge.azure.databricks.DeltaTableClient'
    )
    request = mocker.patch.object(
        delta_client,
        '_request',
        return_value={
            'table_id': 'table-id',
            'storage_location': 'abfss://t',
            'properties': {'delta.feature.catalogManaged': 'supported'},
        },
    )

    delta_client.get_table_client('catalog.schema.table')

    request.assert_called_once_with('GET', 'tables/catalog.schema.table')
    assert delta_table_client.call_args.kwargs == {
        'table_uri': 'uc://catalog.schema.table',
        'storage_options_fn': delta_client._get_uc_storage_options,
        'max_table_age': _CATALOG_MANAGED_MAX_TABLE_AGE,
    }


def test_databricks_client_uc_token_refresh(delta_client, credential):
    credential.get_token.side_effect = [
        AccessToken(
            'old-token',
            int((datetime.now() + timedelta(minutes=4)).timestamp()),
        ),
        AccessToken(
            'new-token',
            int((datetime.now() + timedelta(hours=1)).timestamp()),
        ),
        AssertionError('Token should not be refreshed'),
    ]

    assert delta_client._get_uc_storage_options() == {
        'databricks_host': 'https://adb-123.azuredatabricks.net',
        'databricks_token': 'old-token',
    }
    for _ in range(2):
        assert delta_client._get_uc_storage_options() == {
            'databricks_host': 'https://adb-123.azuredatabricks.net',
            'databricks_token': 'new-token',
        }
    credential.get_token.assert_called_with(_DATABRICKS_SCOPE)
    assert credential.get_token.call_count == 2


def test_databricks_client_credentials_expired(delta_client, mocker):
    request = mocker.patch.object(
        delta_client,
        '_request',
        side_effect=[
            {
                'azure_user_delegation_sas': {'sas_token': 'old-sas'},
                'expiration_time': int(
                    (datetime.now() + timedelta(minutes=4)).timestamp() * 1000
                ),
            },
            {
                'azure_user_delegation_sas': {'sas_token': 'new-sas'},
                'expiration_time': int(
                    (datetime.now() + timedelta(hours=1)).timestamp() * 1000
                ),
            },
            AssertionError('Credentials should not be refreshed'),
        ],
    )

    delta_client._get_storage_options('table-id')
    for _ in range(2):
        assert delta_client._get_storage_options('table-id') == {
            'azure_storage_sas_key': 'new-sas'
        }, 'Credentials should be refreshed'
    request.assert_called_with(
        'POST',
        'temporary-table-credentials',
        json={'table_id': 'table-id', 'operation': 'READ'},
    )

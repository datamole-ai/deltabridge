import tempfile
from datetime import datetime, timedelta
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from deltalake import DeltaTable, convert_to_deltalake
from deltalake.exceptions import DeltaProtocolError
from deltalake.writer import write_deltalake
from polars.testing import assert_frame_equal

from deltabridge import PartitionFilterOperator
from deltabridge.client import DeltaTableClient


@pytest.fixture
def sample_df():
    return pl.DataFrame(
        {
            'id': [1, 2, 2, 3],
            'value': ['a', 'b', 'c', 'c'],
            'datetime': [
                datetime.now(),
                datetime.now(),
                datetime.now(),
                datetime.now(),
            ],
        },
        schema={'id': pl.Int64, 'value': pl.Utf8, 'datetime': pl.Datetime},
    )


@pytest.fixture
def temp_delta_table_uri(sample_df):
    with tempfile.TemporaryDirectory() as tmpdir:
        write_deltalake(tmpdir, sample_df, partition_by=['id', 'value'])
        yield tmpdir


@pytest.fixture
def column_mapping_table_uri(sample_df):
    with tempfile.TemporaryDirectory() as tmpdir:
        write_deltalake(
            tmpdir,
            # deltalake ignores column mapping for tables with timestamp_ntz
            sample_df.drop('datetime'),
            configuration={'delta.columnMapping.mode': 'name'},
        )
        yield tmpdir


def test_load_as_delta(temp_delta_table_uri):
    delta_table_client = DeltaTableClient(
        table_uri=temp_delta_table_uri,
        storage_options_fn=lambda: {},
    )
    loaded_delta_table = delta_table_client.load_as_delta()
    assert isinstance(loaded_delta_table, DeltaTable)
    # delta-rs started prefixing file:// to the table URI in an unknwon version
    # removing the prefix ensures compatibility with both old and new versions
    # samefile() compares by inode, so symlinked temp dirs
    # (e.g. macOS /var -> /private/var) still match instead of needing
    # identical textual paths.
    assert Path(loaded_delta_table.table_uri.replace('file:', '')).samefile(
        temp_delta_table_uri
    )


def test_load_as_polars(temp_delta_table_uri, sample_df):
    delta_table_client = DeltaTableClient(
        table_uri=temp_delta_table_uri,
        storage_options_fn=lambda: {},
    )
    assert_frame_equal(
        # Sort both frames to ensure the order is the same
        delta_table_client.load_as_polars().sort('id', 'value').collect(),
        sample_df,
    )


@pytest.mark.parametrize(
    ('partition_filter', 'expected_filter'),
    [
        (
            [],
            lambda df: df,
        ),
        (
            [
                ('id', PartitionFilterOperator.EQUAL, '2'),
                ('value', '=', 'c'),  # Test with string literal
            ],
            lambda df: df.filter(
                (pl.col('id') == 2) & (pl.col('value') == 'c')
            ),
        ),
        (
            [('id', PartitionFilterOperator.IN, ['2', '3'])],
            lambda df: df.filter(pl.col('id').is_in([2, 3])),
        ),
        (
            [('value', PartitionFilterOperator.NOT_IN, ['b', 'c'])],
            lambda df: df.filter(~pl.col('value').is_in(['b', 'c'])),
        ),
        (
            [('id', PartitionFilterOperator.NOT_EQUAL, '2')],
            lambda df: df.filter(pl.col('id') != 2),
        ),
    ],
    ids=['empty', 'eq', 'in', 'not-in', 'not-eq'],
)
def test_load_as_polars_with_partition_operators(
    temp_delta_table_uri, sample_df, partition_filter, expected_filter
):
    delta_table_client = DeltaTableClient(
        table_uri=temp_delta_table_uri,
        storage_options_fn=lambda: {},
    )
    loaded_df = (
        delta_table_client.load_as_polars(
            partition_filter=partition_filter,
        )
        .sort('id', 'value')
        .collect()
    )
    correct_partition_df = expected_filter(sample_df).sort('id', 'value')
    assert_frame_equal(
        loaded_df,
        correct_partition_df,
    )


def test_load_invalid_partition_filter(temp_delta_table_uri):
    delta_table_client = DeltaTableClient(
        table_uri=temp_delta_table_uri,
        storage_options_fn=lambda: {},
    )
    with pytest.raises(ValueError):
        delta_table_client.load_as_polars(
            partition_filter=[('id', 'invalid', '2')],
        )


def test_load_as_polars_with_column_mapping(column_mapping_table_uri):
    # Without the protocol check, the columns would be read as nulls
    delta_table_client = DeltaTableClient(
        table_uri=column_mapping_table_uri,
        storage_options_fn=lambda: {},
    )
    with pytest.raises(DeltaProtocolError):
        delta_table_client.load_as_polars()


def test_load_as_polars_with_int96_timestamps(tmp_path):
    # Spark writes timestamps as INT96, without the Arrow schema in the file
    timestamps = [
        datetime(1500, 1, 1),
        datetime(2024, 5, 6, 7, 8, 9, 123456),
        datetime(9999, 12, 31, 23, 59, 59),
    ]
    pq.write_table(
        pa.table({'ts': pa.array(timestamps, pa.timestamp('us'))}),
        tmp_path / 'part-0.parquet',
        use_deprecated_int96_timestamps=True,
        store_schema=False,
    )
    convert_to_deltalake(tmp_path)
    delta_table_client = DeltaTableClient(
        table_uri=str(tmp_path),
        storage_options_fn=lambda: {},
    )
    table_df = delta_table_client.load_as_polars().collect()
    assert table_df['ts'].to_list() == timestamps


def test_storage_options_rotation_rebuilds_table(temp_delta_table_uri, mocker):
    options = {'token': 'old'}
    client = DeltaTableClient(
        table_uri=temp_delta_table_uri,
        storage_options_fn=lambda: dict(options),
    )
    new_table = mocker.Mock(spec=DeltaTable)
    delta_table_cls = mocker.patch(
        'deltabridge.client.DeltaTable', return_value=new_table
    )

    options['token'] = 'new'
    result = client.load_as_delta()

    assert result is new_table
    assert client._delta_table is new_table
    assert client._storage_options == {'token': 'new'}
    # The rebuild must use the REFRESHED options, not the stale ones.
    delta_table_cls.assert_called_once_with(
        temp_delta_table_uri, storage_options={'token': 'new'}
    )


def test_storage_options_rotation_failed_rebuild(temp_delta_table_uri, mocker):
    options = {'token': 'old'}
    client = DeltaTableClient(
        table_uri=temp_delta_table_uri,
        storage_options_fn=lambda: dict(options),
    )
    original_table = client._delta_table
    new_table = mocker.Mock(spec=DeltaTable)
    delta_table_cls = mocker.patch(
        'deltabridge.client.DeltaTable',
        side_effect=[ConnectionError('transient'), new_table],
    )

    options['token'] = 'new'

    # First call: rebuild fails -> error propagates, state unchanged
    with pytest.raises(ConnectionError):
        client.load_as_delta()
    assert client._delta_table is original_table
    assert client._storage_options == {'token': 'old'}

    # Second call: rebuild succeeds -> new table committed
    result = client.load_as_delta()
    assert result is new_table
    assert client._storage_options == {'token': 'new'}
    assert delta_table_cls.call_count == 2


@pytest.mark.parametrize(
    'invalid_age',
    [timedelta(0), timedelta(seconds=-1)],
)
def test_max_table_age_rejects_non_positive(temp_delta_table_uri, invalid_age):
    with pytest.raises(ValueError):
        DeltaTableClient(
            table_uri=temp_delta_table_uri,
            storage_options_fn=lambda: {},
            max_table_age=invalid_age,
        )


def test_max_table_age_rebuilds_when_expired(temp_delta_table_uri, mocker):
    now = 100.0
    mocker.patch('deltabridge.client.time.monotonic', side_effect=lambda: now)
    client = DeltaTableClient(
        table_uri=temp_delta_table_uri,
        storage_options_fn=lambda: {'token': 'same'},
        max_table_age=timedelta(seconds=60),
    )
    original_table = client._delta_table
    rebuilt_table = mocker.Mock(spec=DeltaTable)
    delta_table_cls = mocker.patch(
        'deltabridge.client.DeltaTable', return_value=rebuilt_table
    )
    update_spy = mocker.spy(original_table, 'update_incremental')

    # Before max_table_age: incremental update, no rebuild
    now = 159.0
    assert client.load_as_delta() is original_table
    update_spy.assert_called_once()
    delta_table_cls.assert_not_called()

    # At max_table_age: rebuild even with identical storage_options
    now = 160.0
    assert client.load_as_delta() is rebuilt_table
    delta_table_cls.assert_called_once_with(
        temp_delta_table_uri, storage_options={'token': 'same'}
    )

    # After rebuild, age resets from t=160.0
    now = 219.0
    assert client.load_as_delta() is rebuilt_table
    rebuilt_table.update_incremental.assert_called_once()
    assert delta_table_cls.call_count == 1


def test_max_table_age_failed_rebuild_preserves_state(
    temp_delta_table_uri, mocker
):
    now = 100.0
    mocker.patch('deltabridge.client.time.monotonic', side_effect=lambda: now)
    client = DeltaTableClient(
        table_uri=temp_delta_table_uri,
        storage_options_fn=lambda: {'token': 'same'},
        max_table_age=timedelta(seconds=60),
    )
    original_table = client._delta_table
    rebuilt_table = mocker.Mock(spec=DeltaTable)
    delta_table_cls = mocker.patch(
        'deltabridge.client.DeltaTable',
        side_effect=[ConnectionError('transient'), rebuilt_table],
    )

    now = 160.0
    with pytest.raises(ConnectionError):
        client.load_as_delta()
    assert client._delta_table is original_table
    assert client._table_created_at == 100.0

    # Next call still sees the table as expired and retries the rebuild
    now = 161.0
    assert client.load_as_delta() is rebuilt_table
    assert client._table_created_at == 161.0
    assert delta_table_cls.call_count == 2

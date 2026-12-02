from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
import redis.exceptions
from redis.asyncio import BlockingConnectionPool

from falkordb.asyncio import FalkorDB


@pytest.fixture
async def async_client():
    """Fixture to provide an async FalkorDB client with connection pool."""
    pool = BlockingConnectionPool(
        max_connections=16, timeout=None, decode_responses=True, protocol=2
    )
    db = FalkorDB(connection_pool=pool)
    yield db
    await pool.aclose()


@pytest.mark.asyncio
async def test_list_graphs_with_pattern():
    with (
        patch("falkordb.asyncio.falkordb.redis.Redis") as mock_redis,
        patch("falkordb.asyncio.falkordb.Is_Cluster", return_value=False),
    ):
        mock_redis.return_value.execute_command = AsyncMock(
            return_value=["alpha1", "alpha2"]
        )

        db = FalkorDB()
        result = await db.list_graphs("alpha*")

    assert result == ["alpha1", "alpha2"]
    mock_redis.return_value.execute_command.assert_awaited_once_with(
        "GRAPH.LIST", "alpha*"
    )


@pytest.mark.asyncio
async def test_list_graphs_without_pattern():
    with (
        patch("falkordb.asyncio.falkordb.redis.Redis") as mock_redis,
        patch("falkordb.asyncio.falkordb.Is_Cluster", return_value=False),
    ):
        mock_redis.return_value.execute_command = AsyncMock(
            return_value=["alpha1", "beta1"]
        )

        db = FalkorDB()
        result = await db.list_graphs()

    assert result == ["alpha1", "beta1"]
    mock_redis.return_value.execute_command.assert_awaited_once_with("GRAPH.LIST")


@pytest.mark.parametrize(
    ("kwargs", "expected_version"),
    [({}, "package-version"), ({"lib_version": "custom-version"}, "custom-version")],
)
def test_driver_info_version(kwargs, expected_version):
    with (
        patch("falkordb.asyncio.falkordb.redis.Redis") as mock_redis,
        patch("falkordb.asyncio.falkordb.Is_Cluster", return_value=False),
        patch(
            "falkordb.asyncio.falkordb.get_package_version",
            return_value="package-version",
        ) as mock_get_package_version,
    ):
        FalkorDB(**kwargs)

    driver_info = mock_redis.call_args.kwargs["driver_info"]
    assert driver_info.lib_version == expected_version
    if kwargs:
        mock_get_package_version.assert_not_called()
    else:
        mock_get_package_version.assert_called_once_with()


@pytest.mark.asyncio
async def test_config(async_client):
    db = async_client
    config_name = "RESULTSET_SIZE"

    # save old configuration value
    prev_value = int(await db.config_get(config_name))

    # set configuration
    response = await db.config_set(config_name, 3)
    assert response == "OK"

    # make sure config been updated
    new_value = int(await db.config_get(config_name))
    assert new_value == 3

    # restore original value
    response = await db.config_set(config_name, prev_value)
    assert response == "OK"

    # trying to get / set invalid configuration
    with pytest.raises(Exception):
        await db.config_get("none_existing_conf")

    with pytest.raises(Exception):
        await db.config_set("none_existing_conf", 1)

    with pytest.raises(Exception):
        await db.config_set(config_name, "invalid value")


@pytest.mark.asyncio
async def test_connect_via_url(async_client):
    db = async_client

    # make sure we're able to connect via url
    g = db.select_graph("async_db")
    one = (await g.query("RETURN 1")).result_set[0][0]
    assert one == 1


@pytest.mark.asyncio
async def test_from_url():
    """Test that from_url uses the correct host/port from URL"""
    # Test basic connection with just host
    db = FalkorDB.from_url("falkor://localhost")
    g = db.select_graph("async_db")
    one = (await g.query("RETURN 1")).result_set[0][0]
    assert one == 1
    await db.aclose()

    # Test connection with host and port
    db = FalkorDB.from_url("falkor://localhost:6379")
    g = db.select_graph("async_db")
    qr = await g.query("RETURN 1")
    one = qr.result_set[0][0]
    header = qr.header
    assert one == 1
    assert header[0][0] == 1
    assert header[0][1] == "1"
    await db.aclose()

    # Test SSL URL parsing (falkors:// scheme)
    # We can't test actual SSL connection without a proper SSL server,
    # but we can verify the URL is parsed and SSL flag is set
    with pytest.raises(
        (redis.exceptions.ConnectionError, ConnectionRefusedError, OSError)
    ) as exc_info:
        FalkorDB.from_url("falkors://nonexistent-ssl.example.com:6380")
    # Verify it tried to connect to the SSL host (not localhost)
    error_str = str(exc_info.value)
    assert "nonexistent-ssl.example.com" in error_str or "6380" in error_str, (
        f"Error should mention SSL host: {error_str}"
    )

    # Test that from_url fails with correct host when connecting
    # to non-existent host (not localhost)
    with pytest.raises(
        (redis.exceptions.ConnectionError, ConnectionRefusedError, OSError)
    ) as exc_info:
        FalkorDB.from_url("falkor://nonexistent.example.com:1234")
    # The error should mention the correct host, not localhost
    error_str = str(exc_info.value)
    assert "nonexistent.example.com" in error_str or "1234" in error_str, (
        f"Error should mention correct host: {error_str}"
    )
    assert "localhost" not in error_str, (
        f"Error should not mention localhost: {error_str}"
    )


@pytest.mark.asyncio
@patch("falkordb.asyncio.falkordb.Is_Cluster", return_value=False)
async def test_from_url_unix_socket(mock_cluster):
    """Test that from_url correctly parses unix:// socket URLs."""
    db = FalkorDB.from_url("unix:///tmp/falkordb.sock")
    pool = db.connection.connection_pool

    from redis.asyncio.connection import UnixDomainSocketConnection

    assert pool.connection_class is UnixDomainSocketConnection
    assert pool.connection_kwargs.get("path") == "/tmp/falkordb.sock"
    await db.aclose()


@pytest.mark.asyncio
@patch("falkordb.asyncio.falkordb.Is_Cluster", return_value=False)
async def test_from_url_unix_socket_with_password(mock_cluster):
    """Test that from_url handles unix:// URLs with credentials."""
    db = FalkorDB.from_url("unix://myuser:mypass@/tmp/falkordb.sock?db=2")
    pool = db.connection.connection_pool

    from redis.asyncio.connection import UnixDomainSocketConnection

    assert pool.connection_class is UnixDomainSocketConnection
    assert pool.connection_kwargs.get("path") == "/tmp/falkordb.sock"
    assert pool.connection_kwargs.get("username") == "myuser"
    assert pool.connection_kwargs.get("password") == "mypass"
    assert pool.connection_kwargs.get("db") == 2
    await db.aclose()


@pytest.mark.asyncio
async def test_is_cluster_unix_socket_does_not_crash_on_path_kwarg():
    """Is_Cluster must not crash on unix:// connections (#235).

    The async pool stores the socket path under ``path``, but the synchronous
    ``redis.Redis`` probe only accepts ``unix_socket_path``. Is_Cluster
    previously forwarded ``path`` verbatim and crashed with
    ``TypeError: ... unexpected keyword argument 'path'`` before any I/O. After
    the fix it builds the sync client and the only failure is the expected
    connection error against the (absent) socket -- never a ``TypeError``.
    """
    from redis.asyncio import Redis as AsyncRedis
    from redis.asyncio.connection import UnixDomainSocketConnection

    from falkordb.asyncio.cluster import Is_Cluster

    conn = AsyncRedis.from_url(
        "unix:///tmp/falkordb-missing-235.sock?db=0", decode_responses=True
    )
    assert conn.connection_pool.connection_class is UnixDomainSocketConnection

    # the socket does not exist, so the probe must fail at connect time with a
    # connection error, not at construction time with a TypeError on `path`.
    with pytest.raises((redis.exceptions.ConnectionError, OSError)):
        Is_Cluster(conn)
    await conn.aclose()


@pytest.mark.asyncio
async def test_udf_load(async_client):
    """Test loading a UDF library asynchronously"""
    db = async_client

    # Ensure clean state
    await db.udf_flush()

    # Define a simple UDF script with proper registration
    udf_script = """
    function my_add(x, y) {
        return x + y;
    }

    falkor.register('my_add', my_add);
    """

    # Load the UDF
    result = await db.udf_load("testlib", udf_script)
    assert result == "OK"

    # Verify the UDF was loaded
    udfs = await db.udf_list()
    assert len(udfs) == 1
    assert udfs[0][1] == "testlib"

    # Verify the function is registered
    assert udfs[0][3] == ["my_add"]

    # Call the loaded UDF in a query to verify it works
    graph = db.select_graph("test_udf_graph")
    query_result = await graph.query("RETURN testlib.my_add(5, 3) AS result")
    assert query_result.result_set[0][0] == 8

    # Test replacing a UDF
    new_script = """
    function my_multiply(x, y) {
        return x * y;
    }

    falkor.register('my_multiply', my_multiply);
    """
    result = await db.udf_load("testlib", new_script, replace=True)
    assert result == "OK"

    # Verify the replaced UDF works
    query_result = await graph.query("RETURN testlib.my_multiply(5, 3) AS result")
    assert query_result.result_set[0][0] == 15

    # Clean up
    await db.udf_flush()


@pytest.mark.asyncio
async def test_udf_list(async_client):
    """Test listing UDF libraries asynchronously"""
    db = async_client

    # Ensure clean state
    await db.udf_flush()

    # Initially, no UDFs should exist
    udfs = await db.udf_list()
    assert udfs == []

    # Load a UDF
    udf_script = """
    function test_func() {
        return 42;
    }
    """
    await db.udf_load("lib1", udf_script)

    # List all UDFs
    udfs = await db.udf_list()
    assert len(udfs) == 1
    assert udfs[0][1] == "lib1"

    # Load another UDF
    await db.udf_load("lib2", udf_script)
    udfs = await db.udf_list()
    assert len(udfs) == 2

    # List specific UDF
    specific_udf = await db.udf_list("lib1")
    assert len(specific_udf) == 1
    assert specific_udf[0][1] == "lib1"

    # List with code
    udf_with_code = await db.udf_list("lib1", with_code=True)
    assert len(udf_with_code) == 1
    assert udf_with_code[0][1] == "lib1"
    # The response should contain the code
    assert len(udf_with_code[0]) > 2

    # Clean up
    await db.udf_flush()


@pytest.mark.asyncio
async def test_udf_delete(async_client):
    """Test deleting a specific UDF library asynchronously"""
    db = async_client

    # Ensure clean state
    await db.udf_flush()

    # Load two UDFs
    udf_script = """
    function test_func() {
        return 1;
    }
    """
    await db.udf_load("lib1", udf_script)
    await db.udf_load("lib2", udf_script)

    # Verify both are loaded
    udfs = await db.udf_list()
    assert len(udfs) == 2

    # Delete one UDF
    result = await db.udf_delete("lib1")
    assert result == "OK"

    # Verify only one remains
    udfs = await db.udf_list()
    assert len(udfs) == 1
    assert udfs[0][1] == "lib2"

    # Clean up
    await db.udf_flush()


@pytest.mark.asyncio
async def test_udf_flush(async_client):
    """Test flushing all UDF libraries asynchronously"""
    db = async_client

    # Load multiple UDFs
    udf_script = """
    function test_func() {
        return 1;
    }
    """
    await db.udf_load("lib1", udf_script)
    await db.udf_load("lib2", udf_script)
    await db.udf_load("lib3", udf_script)

    # Verify they are loaded
    udfs = await db.udf_list()
    assert len(udfs) == 3

    # Flush all UDFs
    result = await db.udf_flush()
    assert result == "OK"

    # Verify all UDFs are removed
    udfs = await db.udf_list()
    assert udfs == []


def test_is_cluster_filters_unknown_connection_kwargs():
    """``Is_Cluster`` must not forward pool kwargs that ``redis.Redis`` rejects.

    redis-py keeps internal state in ``connection_kwargs`` that is not part of
    the ``Redis.__init__`` signature — 8.1.0 added ``himport_registry`` and
    several ``maint_notifications_*`` entries — and forwarding them raises
    ``TypeError`` before any command is sent. ``Is_Cluster`` runs during
    connection setup, so that breaks every async query.

    The real ``Redis.__init__`` is exercised here (only ``info()`` is stubbed),
    since rejecting the kwargs is precisely what used to fail.
    """
    from redis.asyncio import ConnectionPool

    from falkordb.asyncio.cluster import Is_Cluster

    pool = ConnectionPool(host="localhost", port=6379, decode_responses=True)
    # Pin the behaviour on redis versions that don't inject anything yet.
    pool.connection_kwargs["himport_registry"] = object()

    conn = SimpleNamespace(connection_pool=pool)

    with patch(
        "falkordb.asyncio.cluster.sync_redis.Redis.info",
        return_value={"redis_mode": "standalone"},
    ):
        assert Is_Cluster(conn) is False

    with patch(
        "falkordb.asyncio.cluster.sync_redis.Redis.info",
        return_value={"redis_mode": "cluster"},
    ):
        assert Is_Cluster(conn) is True


# INFO server replies and the mode each one reports. Redis prints redis_mode.
# Valkey prints server_mode, or redis_mode instead when
# extended-redis-compatibility is on.
SERVER_MODE_INFO = [
    pytest.param({"redis_mode": "cluster"}, "cluster", id="redis_mode-cluster"),
    pytest.param({"redis_mode": "sentinel"}, "sentinel", id="redis_mode-sentinel"),
    pytest.param(
        {"redis_mode": "standalone"}, "standalone", id="redis_mode-standalone"
    ),
    pytest.param({"server_mode": "cluster"}, "cluster", id="server_mode-cluster"),
    pytest.param({"server_mode": "sentinel"}, "sentinel", id="server_mode-sentinel"),
    pytest.param(
        {"server_mode": "standalone"}, "standalone", id="server_mode-standalone"
    ),
    pytest.param({}, "standalone", id="neither"),
]


@pytest.mark.parametrize(("info", "mode"), SERVER_MODE_INFO)
def test_is_cluster(info, mode):
    from redis.asyncio import ConnectionPool

    from falkordb.asyncio.cluster import Is_Cluster

    pool = ConnectionPool(host="localhost", port=6379, decode_responses=True)
    conn = SimpleNamespace(connection_pool=pool)

    with patch(
        "falkordb.asyncio.cluster.sync_redis.Redis.info", return_value=info
    ) as mock_info:
        assert Is_Cluster(conn) is (mode == "cluster")
    mock_info.assert_called_once_with(section="server")

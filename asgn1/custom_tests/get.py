from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSTestFixture
from provided_tests.utils.util import Logger


async def get_unknown_key(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        fx.broadcast_view(conductor.get_view())

        r = client.put("key1", "hello")
        assert r.status_code == 200, (
            f"expected put status code to be 200, got {r.status_code}"
        )

        r = client.get("key2")
        assert r.status_code == 404, (
            f"expected get status code to be 404, got {r.status_code}"
        )
        assert r.text == ""

        conductor.dump_all_container_logs(dir)

        # return score/reason
    return True, "ok"


async def get_latest_key(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        fx.broadcast_view(conductor.get_view())

        r = client.put("key1", "bad_value")
        r = client.put("key1", "good_value")

        r = client.get("key1")
        assert r.status_code == 200, (
            f"expected get status code to be 200, got {r.status_code}"
        )
        assert r.text == "good_value"

        conductor.dump_all_container_logs(dir)

        # return score/reason
    return True, "ok"


async def get_multiple_keys(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        fx.broadcast_view(conductor.get_view())

        r = client.put("key1", "value1")
        r = client.put("key2", "value2")

        r = client.get("key2")
        assert r.status_code == 200, (
            f"expected get status code to be 200, got {r.status_code}"
        )
        assert r.text == "value2"
        
        r = client.get("key1")
        assert r.status_code == 200, (
            f"expected get status code to be 200, got {r.status_code}"
        )
        assert r.text == "value1"

        conductor.dump_all_container_logs(dir)

        # return score/reason
    return True, "ok"

from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSClient, KVSTestFixture
from provided_tests.utils.util import Logger


async def successful_ping_response(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        r = client.ping()
        assert r.status_code == 200, (
            f"expected put status code to be 200, got {r.status_code}"
        )
        assert r.text == ""

        conductor.dump_all_container_logs(dir)

        # return score/reason
    return True, "ok"

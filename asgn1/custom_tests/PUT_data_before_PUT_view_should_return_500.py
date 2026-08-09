import requests
from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSTestFixture
from provided_tests.utils.util import Logger


def PUT_data_before_PUT_view_should_return_500(
    conductor: ClusterConductor, dir, log: Logger
):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        r = requests.put(
            f"{fx.clients[0].base_url}/data/apple",
            data="red",
            headers={"Content-Type": "text/plain"},
            allow_redirects=False,
            timeout=5,
        )

        assert r.status_code == 500, (
            f"PUT /data before /view should return 500, got {r.status_code}"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"
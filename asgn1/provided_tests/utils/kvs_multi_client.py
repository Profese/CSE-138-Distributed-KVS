# In contrast to KVSClient, is able to send to multiple replicas while reusing
# a cookie value.
# See bob_smells.py for an example.
from http.cookiejar import CookieJar
from typing import Any, Dict, List

import aiohttp
import requests

from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import DEFAULT_TIMEOUT, REQUEST_TIMEOUT_STATUS_CODE
from provided_tests.utils.util import Logger


class KVSMultiClient:
    def __init__(self, conductor: ClusterConductor):
        urls: List[str] = []
        for i in range(len(conductor.nodes)):
            # set base url without trailing slash
            url = conductor.node_external_endpoint(i)
            self.url = url if not url.endswith("/") else url[:-1]
            urls.append(url)
        self.urls = urls
        self.keys_edited = set()
        self.cookie_jar = CookieJar()

    def ping(self, id: int, timeout: float = DEFAULT_TIMEOUT) -> requests.Response:
        if timeout is not None:
            try:
                return requests.get(f"{self.urls[id]}/ping", timeout=timeout)
            except requests.exceptions.Timeout:
                r = requests.Response()
                r.status_code = REQUEST_TIMEOUT_STATUS_CODE
                return r
        else:
            return requests.get(f"{self.urls[id]}/ping")

    def get(
        self, id: int, key: str, timeout: float = DEFAULT_TIMEOUT
    ) -> requests.Response:
        if not key:
            raise ValueError("key cannot be empty")
        try:
            res = requests.get(
                f"{self.urls[id]}/data/{key}",
                timeout=timeout,
                cookies=self.cookie_jar,
            )
            for cookie in res.cookies:
                self.cookie_jar.set_cookie(cookie)
            return res
        except requests.exceptions.Timeout:
            r = requests.Response()
            r.status_code = REQUEST_TIMEOUT_STATUS_CODE
            return r

    def put(
        self, id: int, key: str, value: str, timeout: float = DEFAULT_TIMEOUT
    ) -> requests.Response:
        if not key:
            raise ValueError("key cannot be empty")

        self.keys_edited.add(key)
        try:
            res = requests.put(
                f"{self.urls[id]}/data/{key}",
                data=value,
                headers={"Content-Type": "text/plain"},
                timeout=timeout,
                cookies=self.cookie_jar,
            )
            for cookie in res.cookies:
                self.cookie_jar.set_cookie(cookie)
            return res
        except requests.exceptions.Timeout:
            r = requests.Response()
            r.status_code = REQUEST_TIMEOUT_STATUS_CODE
            return r

    def send_view(
        self,
        id: int,
        view: Dict[str, List[Dict[str, int | str]]],
        timeout: float = DEFAULT_TIMEOUT,
    ) -> requests.Response:
        self.last_view = view
        return requests.put(f"{self.urls[id]}/view", json=view, timeout=timeout)

    async def async_send_view(
        self,
        id: int,
        view: dict[str, List[Dict[str, Any]]],
        timeout: float | None = None,
    ) -> aiohttp.ClientResponse:
        self.last_view = view
        request_body = {"view": view}

        async with aiohttp.ClientSession() as session:
            async with session.put(
                f"{self.urls[id]}/view",
                json=request_body,
                timeout=aiohttp.ClientTimeout(timeout),
            ) as response:
                return response

    def resend_last_view_with_ips_from_new_view(
        self,
        id: int,
        current_view: Dict[str, List[Dict[str, Any]]],
        log: Logger,
        timeout: float = DEFAULT_TIMEOUT,
    ) -> requests.Response | None:
        if not hasattr(self, "last_view"):
            return
            raise LookupError("Must have sent at least one view before calling resend.")
        flattened_current_view = {}
        for shard_key in current_view:
            for node in current_view[shard_key]:
                flattened_current_view[node["id"]] = node["address"]

        for shard_key in self.last_view:
            for node in self.last_view[shard_key]:
                node["address"] = flattened_current_view[node["id"]]

        request_body = {"view": self.last_view}
        log(f"Sending new view: {self.last_view}")
        return requests.put(f"{self.urls[id]}/view", json=request_body, timeout=timeout)

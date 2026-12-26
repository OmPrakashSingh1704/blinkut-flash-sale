"""CDN traffic for the dashboard.

In a sale most requests are product pages answered by CloudFront; they never reach
the server, so the services' own metrics show only a fraction of the traffic. Once a
minute this reads the distribution's CloudFront metrics from CloudWatch and exposes
them for Prometheus on an internal port.

Needs CDN_DISTRIBUTION_ID and AWS credentials that may call cloudwatch:GetMetricData
(on EC2: an instance role). Without them it logs a warning and exposes nothing.
CloudWatch publishes CloudFront metrics per minute, about two minutes late.
"""

import threading
import time
from datetime import datetime, timedelta, timezone

from prometheus_client import Gauge, start_http_server

from ..common.config import settings
from ..common.log import log
from ..common.singleton import Singleton

SETTLE_S = 120  # the newest minutes are still filling in
QUERIES = {  # id -> (CloudFront metric, statistic)
    "requests": ("Requests", "Sum"),
    "bytes": ("BytesDownloaded", "Sum"),
    "err4xx": ("4xxErrorRate", "Average"),
    "err5xx": ("5xxErrorRate", "Average"),
}


class CdnMetrics(metaclass=Singleton):
    def __init__(self) -> None:
        self.requests = Gauge("cdn_requests_per_second", "Requests answered by the CDN (all traffic), per second")
        self.bytes = Gauge("cdn_bytes_per_second", "Bytes sent by the CDN to clients, per second")
        self.error_ratio = Gauge("cdn_error_ratio", "Share of CDN responses that were errors", ["class"])
        self.minute = Gauge("cdn_metrics_minute_timestamp_seconds", "Start of the minute the CDN values describe")
        self._warned_at = 0.0

    def start(self, port: int) -> None:
        if not settings.cdn_distribution_id:
            log.info("cdn metrics off: CDN_DISTRIBUTION_ID not set")
            return
        start_http_server(port)
        threading.Thread(target=self._run, name="cdn-metrics", daemon=True).start()
        log.info("cdn metrics on", distribution=settings.cdn_distribution_id, port=port)

    def _run(self) -> None:
        import boto3  # only where it is used
        client = boto3.client("cloudwatch", region_name="us-east-1")  # CloudFront metrics live there
        while True:
            try:
                self.poll(client)
            except Exception as err:  # no credentials, throttling, network
                if time.monotonic() - self._warned_at > 600:
                    self._warned_at = time.monotonic()
                    log.warning("cdn metrics unavailable", error=str(err)[:300])
            time.sleep(60)

    def poll(self, client, now: datetime | None = None) -> None:
        now = now or datetime.now(timezone.utc)
        dims = [{"Name": "DistributionId", "Value": settings.cdn_distribution_id},
                {"Name": "Region", "Value": "Global"}]
        r = client.get_metric_data(
            StartTime=now - timedelta(minutes=10), EndTime=now,
            MetricDataQueries=[{"Id": qid, "ReturnData": True, "MetricStat": {
                "Metric": {"Namespace": "AWS/CloudFront", "MetricName": name, "Dimensions": dims},
                "Period": 60, "Stat": stat}} for qid, (name, stat) in QUERIES.items()])
        series = {m["Id"]: dict(zip(m["Timestamps"], m["Values"])) for m in r["MetricDataResults"]}
        settled = [t for t in series.get("requests", {}) if (now - t).total_seconds() >= SETTLE_S]
        if not settled:  # no requests at all in the window
            self.requests.set(0)
            self.bytes.set(0)
            return
        minute = max(settled)
        self.minute.set(minute.timestamp())
        self.requests.set(series["requests"][minute] / 60)
        self.bytes.set(series.get("bytes", {}).get(minute, 0) / 60)
        for cls, qid in (("4xx", "err4xx"), ("5xx", "err5xx")):
            self.error_ratio.labels(cls).set(series.get(qid, {}).get(minute, 0) / 100)


cdn_metrics = CdnMetrics()

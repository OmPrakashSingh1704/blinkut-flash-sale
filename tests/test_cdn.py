"""CDN metrics: the newest settled minute from CloudWatch becomes per-second gauges."""

import unittest
from datetime import datetime, timedelta, timezone

from blinkut.common.config import settings
from blinkut.ops.cdn import cdn_metrics

NOW = datetime(2026, 12, 26, 15, 0, 30, tzinfo=timezone.utc)


def minute(ago: int) -> datetime:
    return (NOW - timedelta(minutes=ago)).replace(second=0)


class FakeCloudWatch:
    def __init__(self, series: dict[str, dict[datetime, float]]):
        self.series, self.calls = series, []

    def get_metric_data(self, **kwargs):
        self.calls.append(kwargs)
        return {"MetricDataResults": [{"Id": q["Id"], "Timestamps": list(self.series.get(q["Id"], {})),
                                       "Values": list(self.series.get(q["Id"], {}).values())}
                                      for q in kwargs["MetricDataQueries"]]}


class CdnMetricsPoll(unittest.TestCase):
    def setUp(self):
        settings.cdn_distribution_id = "EXAMPLE123"

    def test_uses_newest_settled_minute(self):
        fake = FakeCloudWatch({
            "requests": {minute(1): 999_999, minute(3): 1_079_100, minute(4): 600_000},  # minute(1) still filling
            "bytes": {minute(3): 6_000_000},
            "err5xx": {minute(3): 1.6}, "err4xx": {minute(3): 0.5},
        })
        cdn_metrics.poll(fake, now=NOW)
        self.assertAlmostEqual(cdn_metrics.requests._value.get(), 17_985)
        self.assertAlmostEqual(cdn_metrics.bytes._value.get(), 100_000)
        self.assertAlmostEqual(cdn_metrics.error_ratio.labels("5xx")._value.get(), 0.016)
        self.assertEqual(cdn_metrics.minute._value.get(), minute(3).timestamp())
        dims = fake.calls[0]["MetricDataQueries"][0]["MetricStat"]["Metric"]["Dimensions"]
        self.assertIn({"Name": "DistributionId", "Value": "EXAMPLE123"}, dims)

    def test_no_traffic_reads_zero(self):
        cdn_metrics.poll(FakeCloudWatch({}), now=NOW)
        self.assertEqual(cdn_metrics.requests._value.get(), 0)

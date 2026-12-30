#!/usr/bin/env python3
"""
Unit tests for the Grid Status binary sensor (MQTT discovery + state mapping).

Run:  python -m unittest test_grid_status -v
"""
import json
import unittest
from types import SimpleNamespace

from config import Config
from mqtt_publisher import MQTTPublisher

SITE_ID = "313371337"


class FakeClient:
    def __init__(self):
        self.messages = []

    def publish(self, topic, payload, retain=False):
        self.messages.append((topic, payload, retain))
        return SimpleNamespace(rc=0)


def _publisher():
    pub = MQTTPublisher(config=Config)
    pub.client = FakeClient()
    pub._connected = True
    return pub


class GridStatusPublishTest(unittest.TestCase):
    def test_active_publishes_on(self):
        pub = _publisher()
        pub.publish_grid_status(SITE_ID, {"grid_status": "Active"})
        self.assertEqual(pub.client.messages, [
            (f"{Config.MQTT_TOPIC_PREFIX}/{SITE_ID}/grid_status", "ON", True),
        ])

    def test_inactive_publishes_off(self):
        pub = _publisher()
        pub.publish_grid_status(SITE_ID, {"grid_status": "Inactive"})
        self.assertEqual(pub.client.messages, [
            (f"{Config.MQTT_TOPIC_PREFIX}/{SITE_ID}/grid_status", "OFF", True),
        ])

    def test_case_and_whitespace_tolerated(self):
        pub = _publisher()
        pub.publish_grid_status(SITE_ID, {"grid_status": " active "})
        self.assertEqual(pub.client.messages[0][1], "ON")

    def test_unknown_or_missing_value_is_skipped(self):
        pub = _publisher()
        for data in ({"grid_status": "Unknown"}, {"grid_status": ""}, {}, {"grid_status": None}):
            pub.publish_grid_status(SITE_ID, data)
        self.assertEqual(pub.client.messages, [])

    def test_discovery_publishes_binary_sensor_config(self):
        pub = _publisher()
        pub.publish_ha_discovery(SITE_ID)
        topic = (
            f"{Config.MQTT_DISCOVERY_PREFIX}/binary_sensor/"
            f"tesla_solar_{SITE_ID}/grid_status/config"
        )
        hits = [p for t, p, r in pub.client.messages if t == topic]
        self.assertEqual(len(hits), 1, "grid_status binary_sensor discovery must be published")
        cfg = json.loads(hits[0])
        self.assertEqual(cfg["state_topic"], f"{Config.MQTT_TOPIC_PREFIX}/{SITE_ID}/grid_status")
        self.assertEqual(cfg["payload_on"], "ON")
        self.assertEqual(cfg["payload_off"], "OFF")
        self.assertEqual(cfg["device_class"], "power")
        self.assertEqual(cfg["unique_id"], f"tesla_solar_{SITE_ID}_grid_status")
        # Existing sensor discovery still present
        sensor_topics = [
            t for t, _, _ in pub.client.messages
            if t.startswith(f"{Config.MQTT_DISCOVERY_PREFIX}/sensor/")
        ]
        self.assertGreater(len(sensor_topics), 10)


if __name__ == "__main__":
    unittest.main(verbosity=2)

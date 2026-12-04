import json
import unittest

from src.ingestion.sensor_api import event_stream


class TestSensorApi(unittest.IsolatedAsyncioTestCase):
    async def test_event_stream_emits_a_valid_sse_measurement(self):
        stream = event_stream(
            sensor_count=1,
            interval_seconds=1,
            anomaly_probability=0,
            missing_probability=0,
        )
        try:
            message = await anext(stream)
        finally:
            await stream.aclose()

        self.assertTrue(message.startswith("id: 0\nevent: measurement\ndata: "))
        payload = message.split("data: ", 1)[1].strip()
        event = json.loads(payload)
        self.assertEqual(event["status"], "active")
        self.assertEqual(set(event["measurements"]), {
            "pm2_5", "pm10", "no2", "o3", "temperature", "humidity"
        })


if __name__ == "__main__":
    unittest.main()

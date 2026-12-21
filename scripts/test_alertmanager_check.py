import unittest

from alertmanager_check import check_repeat


class RepeatTiming(unittest.TestCase):
    def test_delayed_first_read_does_not_shorten_rust_interval(self):
        check_repeat(
            "database",
            (0.250, {"createdAt": "2026-01-01T00:00:00.150Z"}),
            (0.951, {"createdAt": "2026-01-01T00:00:00.950Z"}),
            upstream=False,
        )

    def test_delayed_second_read_does_not_hide_early_rust_repeat(self):
        with self.assertRaisesRegex(RuntimeError, "database repeated.*799.0 ms"):
            check_repeat(
                "database",
                (0.151, {"createdAt": "2026-01-01T00:00:00.150Z"}),
                (1.050, {"createdAt": "2026-01-01T00:00:00.949Z"}),
                upstream=False,
            )

    def test_upstream_uses_observed_webhook_times(self):
        check_repeat("default", (0.25, {}), (1.0, {}), upstream=True)
        with self.assertRaisesRegex(RuntimeError, "default repeated"):
            check_repeat("default", (0.25, {}), (0.99, {}), upstream=True)


if __name__ == "__main__":
    unittest.main()

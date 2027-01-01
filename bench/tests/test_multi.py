import contextlib
import io
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import run_multi as rm  # noqa: E402


class RunMultiSpecAndArgsTest(unittest.TestCase):
    def test_resolve_system_spec_four_way(self):
        self.assertEqual(rm.resolve_system_spec("nomak", 4), {
            "name": "nomak", "service": "nomak", "bootstrap": "nomak:9092", "shards": 1,
        })
        self.assertEqual(rm.resolve_system_spec("nomak-single", 4), {
            "name": "nomak-single", "service": "nomak", "bootstrap": "nomak:9092", "shards": 1,
        })
        self.assertEqual(rm.resolve_system_spec("nomak-multi", 8), {
            "name": "nomak-multi", "service": "nomak", "bootstrap": "nomak:9092", "shards": 8,
        })
        self.assertEqual(rm.resolve_system_spec("jocko", 4)["service"], "jocko")
        self.assertEqual(rm.resolve_system_spec("kafka", 4)["service"], "kafka")
        with self.assertRaises(ValueError):
            rm.resolve_system_spec("unknown", 4)

    def test_split_mode_arg_validation(self):
        ap = rm.build_arg_parser()
        with contextlib.redirect_stderr(io.StringIO()):
            # Mutually exclusive --broker-only and --client-only
            with self.assertRaises(SystemExit):
                rm.validate_args(ap, ap.parse_args(["--broker-only", "--client-only", "--bootstrap", "1.2.3.4:9092"]))
            # --client-only requires --bootstrap
            with self.assertRaises(SystemExit):
                rm.validate_args(ap, ap.parse_args(["--client-only"]))
            # --broker-only requires a single system
            with self.assertRaises(SystemExit):
                rm.validate_args(ap, ap.parse_args(["--broker-only", "--systems", "nomak-multi,jocko"]))
        # Valid --broker-only
        args_b = ap.parse_args([
            "--broker-only", "--systems", "nomak-multi", "--nomak-shards", "4",
            "--advertised-host", "192.168.4.106", "--broker-port", "9092",
        ])
        self.assertEqual(rm.validate_args(ap, args_b), ["nomak-multi"])
        # Valid --client-only
        args_c = ap.parse_args([
            "--client-only", "--bootstrap", "192.168.4.106:9092",
            "--system-label", "nomak-multi", "--no-pin", "--smoke",
        ])
        rm.validate_args(ap, args_c)
        self.assertEqual(args_c.records, {100: 300_000, 1024: 100_000})
        self.assertEqual(args_c.repeats, 1)

    def test_broker_cpus_restricts_broker_and_keeps_loadgen_separate(self):
        ccds = rm.detect_ccds()
        if len(ccds) < 2:
            self.skipTest("needs two CCDs")
        ap = rm.build_arg_parser()
        one_core = f"{ccds[0][0]},{ccds[0][0] + 16}" if ccds[0][0] + 16 in ccds[0] else str(ccds[0][0])
        b = rm.Bench(ap.parse_args(["--broker-cpus", one_core]))
        self.assertEqual(b.broker_cpus, sorted(rm.parse_cpu_list(one_core)))
        self.assertEqual(b.client_cpus, [c for g in ccds[1:] for c in g])
        self.assertFalse(set(b.broker_cpus) & set(b.client_cpus))
        # Default is unchanged: the whole first CCD.
        self.assertEqual(rm.Bench(ap.parse_args([])).broker_cpus, ccds[0])
        with self.assertRaises(SystemExit):
            rm.Bench(ap.parse_args(["--broker-cpus", str(ccds[1][0])]))  # overlaps loadgen CCD
        with self.assertRaises(SystemExit):
            rm.Bench(ap.parse_args(["--broker-cpus", "9999"]))
        with self.assertRaises(SystemExit):
            rm.Bench(ap.parse_args(["--broker-cpus", one_core, "--no-pin"]))

    def test_client_cpus_rest_and_explicit(self):
        ccds = rm.detect_ccds()
        if len(ccds) < 2:
            self.skipTest("needs two CCDs")
        online = sorted(c for g in ccds for c in g)
        ap = rm.build_arg_parser()
        one_core = f"{ccds[0][0]},{ccds[0][0] + 16}" if ccds[0][0] + 16 in ccds[0] else str(ccds[0][0])
        b = rm.Bench(ap.parse_args(["--broker-cpus", one_core, "--client-cpus", "rest"]))
        self.assertEqual(b.broker_cpus, sorted(rm.parse_cpu_list(one_core)))
        self.assertEqual(b.client_cpus, sorted(set(online) - set(b.broker_cpus)))
        self.assertFalse(set(b.broker_cpus) & set(b.client_cpus))
        # Explicit disjoint client CPUs
        b2 = rm.Bench(ap.parse_args(["--broker-cpus", str(ccds[0][0]), "--client-cpus", str(ccds[0][1])]))
        self.assertEqual(b2.broker_cpus, [ccds[0][0]])
        self.assertEqual(b2.client_cpus, [ccds[0][1]])
        # Overlap rejected
        with self.assertRaises(SystemExit):
            rm.Bench(ap.parse_args(["--broker-cpus", one_core, "--client-cpus", one_core]))
        # Invalid CPU rejected
        with self.assertRaises(SystemExit):
            rm.Bench(ap.parse_args(["--client-cpus", "9999"]))
        # --no-pin rejected
        with self.assertRaises(SystemExit):
            rm.Bench(ap.parse_args(["--client-cpus", "rest", "--no-pin"]))

    def test_summarize_and_write_md_four_way_and_client_only(self):
        results = [
            {
                "phase": "produce", "record_size_bytes": 1024, "acks": "1", "n": 8,
                "system": "nomak-single", "sum_rps": 1_500_000.0, "wall_rps": 1_300_000.0,
                "broker_cpu_pct": 60.0, "client_cpu_pct": 1350.0,
            },
            {
                "phase": "produce", "record_size_bytes": 1024, "acks": "1", "n": 8,
                "system": "nomak-multi", "sum_rps": 1_800_000.0, "wall_rps": 1_550_000.0,
                "broker_cpu_pct": 110.0, "client_cpu_pct": 1390.0,
            },
            {
                "phase": "produce", "record_size_bytes": 1024, "acks": "1", "n": 8,
                "system": "remote-nomak", "sum_rps": 110_000.0, "wall_rps": 105_000.0,
                "client_cpu_pct": 210.0,
            },
        ]
        rows = rm.summarize(results)
        self.assertEqual([r["system"] for r in rows], ["nomak-multi", "nomak-single", "remote-nomak"])
        self.assertNotIn("broker_cpu_pct", rows[2])

        meta = {
            "date": "2026-12-31",
            "mode": "local",
            "nomak_commit": "deadbeef",
            "nomak_shards": 4,
            "broker_cpus": "0-7,16-23",
            "client_cpus": "8-15,24-31",
            "records": {"1024": 2000000},
            "repeats": 1,
            "load_start": [1.0, 1.0, 1.0],
        }
        with tempfile.TemporaryDirectory() as tmp:
            md_path = os.path.join(tmp, "results.md")
            rm.write_md(rows, md_path, meta)
            with open(md_path) as fh:
                content = fh.read()
        self.assertIn("| produce | 1024 | 1 | 8 | nomak-multi | 1,800,000 | 1,550,000 | 110 | 1390 | - |", content)
        self.assertIn("| produce | 1024 | 1 | 8 | remote-nomak | 110,000 | 105,000 | - | 210 | - |", content)

    def test_peak_cpu_pct_sliding_window(self):
        # 1s idle startup, then 1s at 150% (1.5e6 usec over 1s), then 1s at 50%
        samples = [
            (0.0, 0, 0),
            (0.5, 0, 500_000),
            (1.0, 0, 1_000_000),
            (1.5, 750_000, 1_500_000),
            (2.0, 1_500_000, 2_000_000),
            (2.5, 1_750_000, 2_250_000),
            (3.0, 2_000_000, 2_500_000),
        ]
        self.assertAlmostEqual(rm.peak_cpu_pct(samples, 1, window_s=1.0), 150.0, places=3)
        self.assertAlmostEqual(rm.peak_cpu_pct(samples, 2, window_s=1.0), 100.0, places=3)
        self.assertIsNone(rm.peak_cpu_pct([(0.0, None, 0), (1.0, None, 100)], 1))

    def test_parse_cpu_list_and_client_outputs(self):
        self.assertEqual(rm.parse_cpu_list("0-3,8,10-11"), {0, 1, 2, 3, 8, 10, 11})
        raw = "== 0 0 100.0 101.5\nline a\n== 1 0 100.1 101.8\nline b\n"
        parsed = rm.parse_client_outputs(raw)
        self.assertEqual(len(parsed), 2)
        self.assertEqual(parsed[0]["output"], "line a")
        self.assertEqual(parsed[1]["end"], 101.8)

    def test_compose_split_overlay_exists_and_exposes_ports(self):
        self.assertTrue(os.path.isfile(rm.SPLIT_COMPOSE))
        with open(rm.SPLIT_COMPOSE) as fh:
            txt = fh.read()
        self.assertIn("internal: false", txt)
        self.assertIn("${NOMAK_SHARDS:-1}", txt)
        self.assertIn("${BROKER_ADVERTISED_HOST:-127.0.0.1}", txt)


if __name__ == "__main__":
    unittest.main()

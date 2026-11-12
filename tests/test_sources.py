"""Synthetic fixtures only: no real taxi data or network service is required."""

from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

import duckdb
import pytest

from streamcast.config import load_config, storage_path
from streamcast.ingestion import download_file
from streamcast.inspection import inspect_month


LOOKUP = 'LocationID,Borough,Zone,service_zone\n1,Manhattan,Synthetic zone,Yellow Zone\n264,Unknown,NV,N/A\n265,Unknown,NA,N/A\n'


@pytest.fixture
def source_server(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "lookup.csv").write_text(LOOKUP)
    (source / "invalid.csv").write_text('<html>not a CSV lookup</html>')

    class Handler(SimpleHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            if self.path == "/truncated.csv":
                self.send_response(200)
                self.send_header("Content-Length", str(len(LOOKUP.encode()) + 1))
                self.end_headers()
                self.wfile.write(LOOKUP.encode())
                self.close_connection = True
            else:
                super().do_GET()

        def do_HEAD(self):
            if self.path == "/truncated.csv":
                self.send_response(200)
                self.send_header("Content-Length", str(len(LOOKUP.encode()) + 1))
                self.end_headers()
            else:
                super().do_HEAD()

    server = ThreadingHTTPServer(("127.0.0.1", 0), partial(Handler, directory=str(source)))
    worker = Thread(target=server.serve_forever, daemon=True)
    worker.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", source
    finally:
        server.shutdown()
        server.server_close()
        worker.join()


def test_repeat_download_preserves_provenance_without_network(source_server, tmp_path):
    url, _ = source_server
    destination = tmp_path / "raw/lookup.csv"
    first, reused = download_file(url + "/lookup.csv", destination, "lookup")
    assert not reused
    acquired = first["acquisition_completed_utc"]
    # Server is unnecessary for reuse; verify through a monkeypatch below.
    from unittest.mock import patch
    with patch("streamcast.ingestion._curl", side_effect=AssertionError("Reuse contacted network")):
        second, reused = download_file(url + "/lookup.csv", destination, "lookup")
    assert reused and second["acquisition_completed_utc"] == acquired
    with pytest.raises(ValueError, match="refusing to overwrite"):
        download_file(url + "/different.csv", destination, "lookup")
    # Same byte length: checksum validation must catch this, not just a size check.
    destination.write_text(LOOKUP.replace('Synthetic zone', 'Synthetic zonf'))
    with pytest.raises(ValueError, match="refusing to overwrite"):
        download_file(url + "/lookup.csv", destination, "lookup")
    assert 'Synthetic zonf' in destination.read_text()


def test_unmanifested_existing_file_is_preserved(tmp_path):
    destination = tmp_path / "lookup.csv"
    destination.write_text(LOOKUP)
    with pytest.raises(ValueError, match="no manifest"):
        download_file("https://example.invalid/lookup.csv", destination, "lookup")
    assert destination.read_text() == LOOKUP


@pytest.mark.parametrize("filename", ["invalid.csv", "truncated.csv", "missing.csv"])
def test_failed_download_never_promotes_raw_file(source_server, tmp_path, filename):
    url, _ = source_server
    destination = tmp_path / "raw/lookup.csv"
    with pytest.raises(ValueError):
        download_file(url + "/" + filename, destination, "lookup")
    assert not destination.exists()
    assert not destination.with_name(destination.name + ".manifest.json").exists()
    # Any failed partial is overwritten from byte zero by the next successful request.
    download_file(url + "/lookup.csv", destination, "lookup")
    assert destination.read_text() == LOOKUP


def test_inspection_counts_anomalies_without_filtering(tmp_path):
    lookup = tmp_path / "lookup.csv"
    lookup.write_text(LOOKUP)
    trips = tmp_path / "synthetic.parquet"
    with duckdb.connect() as con:
        con.execute("""
            CREATE TABLE synthetic AS SELECT * FROM (VALUES
              (TIMESTAMP '2024-12-31 23:59:00', TIMESTAMP '2025-01-01 00:05:00', 1, 1, 1.0),
              (TIMESTAMP '2025-01-01 00:00:00', TIMESTAMP '2024-12-31 23:59:00', 999, 264, NULL),
              (TIMESTAMP '2025-01-01 00:30:00', TIMESTAMP '2025-01-01 00:30:00', 265, 1, 2.0),
              (TIMESTAMP '2025-02-01 00:00:00', TIMESTAMP '2025-02-01 00:01:00', NULL, 999, 0.0)
            ) AS t(tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, trip_distance)
        """)
        con.sql("SELECT * FROM synthetic").write_parquet(str(trips))
    report = inspect_month(trips, lookup, "2025-01")
    assert report["row_count"] == 4
    assert report["timestamp_checks"] == {
        "pickups_before_month": 1, "pickups_after_or_at_month_end": 1,
        "pickups_in_month": 2, "distinct_observed_pickup_hours_in_month": 1,
        "dropoff_before_pickup": 1, "dropoff_equals_pickup": 1,
    }
    assert report["zones"]["PULocationID"]["absent_from_lookup_ids"] == [{"id": 999, "rows": 1}]
    assert report["zones"]["PULocationID"]["null_rows"] == 1
    assert report["zones"]["PULocationID"]["special_lookup_entries"] == [{"id": 265, "rows": 1}]
    assert next(c for c in report["columns"] if c["name"] == "trip_distance")["null_count"] == 1


def test_config_paths_and_invalid_months(tmp_path):
    config_path = tmp_path / "configs/pilot.toml"
    config_path.parent.mkdir()
    config_path.write_text('[data]\nmonths=["2025-01"]\n[storage]\nraw="../data/raw"\n')
    config = load_config(config_path)
    assert storage_path(config_path, config, "raw") == tmp_path / "data/raw"
    config_path.write_text('[data]\nmonths=["2025-13"]\n')
    with pytest.raises(ValueError):
        load_config(config_path)

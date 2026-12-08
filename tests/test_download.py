"""scripts/download_data.py sync: only new or changed months are downloaded and reported.
The ANAC website is replaced by a fake (no network in tests)."""

import importlib.util
from datetime import date
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location(
    "download_data", Path(__file__).parents[1] / "scripts" / "download_data.py"
)
download_data = importlib.util.module_from_spec(spec)
spec.loader.exec_module(download_data)


class FakeAnac:
    """Two published files; each has content and a Last-Modified header that tests can change."""

    def __init__(self):
        self.files = {
            download_data.URL.format(year=2026, month=1): [b"january v1", "Mon, 01 Jun 2026"],
            download_data.URL.format(year=2026, month=2): [b"february v1", "Mon, 01 Jun 2026"],
        }
        self.downloads = 0

    def remote_info(self, url):
        if url not in self.files:
            return None  # not published
        content, last_modified = self.files[url]
        return {"last_modified": last_modified, "bytes": str(len(content))}

    def fetch(self, url):
        self.downloads += 1
        return self.files[url][0]


@pytest.fixture
def anac(monkeypatch):
    fake = FakeAnac()
    monkeypatch.setattr(download_data, "remote_info", fake.remote_info)
    monkeypatch.setattr(download_data, "fetch", fake.fetch)
    return fake


def test_first_sync_downloads_everything_published(anac, tmp_path):
    assert download_data.sync(tmp_path, [2026]) == ["2026-01", "2026-02"]
    assert (tmp_path / "raw" / "vra" / "VRA_2026_01.csv").read_bytes() == b"january v1"


def test_nothing_republished_means_no_download(anac, tmp_path):
    download_data.sync(tmp_path, [2026])
    anac.downloads = 0
    assert download_data.sync(tmp_path, [2026]) == []
    assert anac.downloads == 0  # HEAD requests only


def test_reupload_with_same_content_is_not_a_change(anac, tmp_path):
    download_data.sync(tmp_path, [2026])
    anac.files[download_data.URL.format(year=2026, month=1)][1] = "Fri, 27 Nov 2026"  # new date, same bytes
    assert download_data.sync(tmp_path, [2026]) == []
    assert anac.downloads == 3  # it was downloaded to compare, but not reported


def test_corrected_month_is_reported(anac, tmp_path):
    download_data.sync(tmp_path, [2026])
    anac.files[download_data.URL.format(year=2026, month=2)] = [b"february v2", "Fri, 27 Nov 2026"]
    assert download_data.sync(tmp_path, [2026]) == ["2026-02"]
    assert (tmp_path / "raw" / "vra" / "VRA_2026_02.csv").read_bytes() == b"february v2"


def test_existing_file_without_manifest_is_compared_by_content(anac, tmp_path):
    """Files uploaded by hand (no manifest yet) are not reported again if their content is the same."""
    folder = tmp_path / "raw" / "vra"
    folder.mkdir(parents=True)
    (folder / "VRA_2026_01.csv").write_bytes(b"january v1")
    assert download_data.sync(tmp_path, [2026]) == ["2026-02"]


def test_deferred_manifest_reports_changes_until_committed(anac, tmp_path):
    """Scheduled job: if the pipeline fails after the sync, the next sync must report the months again."""
    assert download_data.sync(tmp_path, [2026], defer_manifest=True) == ["2026-01", "2026-02"]
    assert not download_data.manifest_file(tmp_path).exists()  # nothing confirmed yet
    # the pipeline failed: no commit. The next run still sees both months as changed
    assert download_data.sync(tmp_path, [2026], defer_manifest=True) == ["2026-01", "2026-02"]
    # ANAC corrects March meanwhile: reported together with the months still pending
    anac.files[download_data.URL.format(year=2026, month=3)] = [b"march v1", "Fri, 27 Nov 2026"]
    assert download_data.sync(tmp_path, [2026], defer_manifest=True) == ["2026-01", "2026-02", "2026-03"]
    assert download_data.commit_pending_manifest(tmp_path)  # pipeline succeeded
    assert download_data.sync(tmp_path, [2026], defer_manifest=True) == []


def test_sync_years_crosses_new_year():
    assert download_data.sync_years(date(2027, 1, 5)) == [2026, 2027]

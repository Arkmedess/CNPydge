"""A RFB repete os nomes a cada mês: o checkpoint não pode confundir as bases."""

import zipfile
from pathlib import Path
from unittest.mock import MagicMock

import duckdb
import pytest
from cnpydge.network import RemoteFileMetadata
from cnpydge.pipeline import RfbPipelineOrchestrator
from cnpydge.sinks import DuckDbSink

ROW = '"{0}";"EMPRESA";"2062";"49";"1,00";"03";""\n'


class FakeRfb:
    """Servidor falso: um período publicado por vez, com os mesmos nomes."""

    def __init__(self, root: Path) -> None:
        self.output = root / "out"
        self.work = root / "work"
        self.downloads: list[str] = []
        self.publish("2026-11", rows=2)

    def publish(self, period: str, rows: int, modified: str = "dia 1") -> None:
        self.period, self.rows, self.modified = period, rows, modified

    def _download(self, url: str, dest: Path) -> Path:
        self.downloads.append(url)
        content = "".join(ROW.format(f"{i:08}") for i in range(self.rows))
        with zipfile.ZipFile(dest, "w") as zf:
            zf.writestr("dados.csv", content)
        return dest

    def run(self, **limits: int) -> None:
        crawler = MagicMock()
        crawler.catalog.return_value = [
            RemoteFileMetadata(
                name=name,
                url=f"https://mock/{self.period}/{name}",
                size_bytes=self.rows,
                last_modified=self.modified,
            )
            for name in ("Empresas0.zip", "Empresas1.zip")
        ]
        self.downloads.clear()
        RfbPipelineOrchestrator(
            output_directory=self.output,
            working_directory=self.work,
            downloader_fn=self._download,
            crawler=crawler,
            sink=DuckDbSink(),
        ).run_pipeline(**limits)

    def count(self) -> int:
        with duckdb.connect(str(self.output / "cnpj.duckdb"), read_only=True) as conn:
            return conn.execute("SELECT COUNT(*) FROM empresas").fetchone()[0]


def test_unchanged_snapshot_is_not_downloaded_again(tmp_path: Path) -> None:
    rfb = FakeRfb(tmp_path)
    rfb.run()
    rfb.run()

    assert rfb.downloads == []


@pytest.mark.parametrize(
    "period, modified", [("2026-12", "dia 1"), ("2026-11", "dia 2")]
)
def test_new_or_republished_snapshot_is_processed(
    tmp_path: Path, period: str, modified: str
) -> None:
    rfb = FakeRfb(tmp_path)
    rfb.run()

    rfb.publish(period, rows=3 if modified == "dia 1" else 2, modified=modified)
    rfb.run()

    assert len(rfb.downloads) == 2


def test_partial_run_of_new_month_never_mixes_months(tmp_path: Path) -> None:
    rfb = FakeRfb(tmp_path)
    rfb.run()

    rfb.publish("2026-12", rows=3)
    rfb.run(max_partitions=1)

    assert rfb.count() == 3


def test_partial_download_from_previous_month_is_not_resumed(tmp_path: Path) -> None:
    rfb = FakeRfb(tmp_path)
    leftovers: list[bool] = []
    original = rfb._download

    def interrupted(url: str, dest: Path) -> Path:
        dest.with_name(f"{dest.name}.part").write_bytes(b"meio arquivo")
        raise OSError("conexao caiu")

    rfb._download = interrupted
    with pytest.raises(OSError):
        rfb.run()

    def observing(url: str, dest: Path) -> Path:
        leftovers.append(dest.with_name(f"{dest.name}.part").exists())
        return original(url, dest)

    rfb._download = observing
    rfb.publish("2026-12", rows=3)
    rfb.run()

    assert leftovers == [False, False]

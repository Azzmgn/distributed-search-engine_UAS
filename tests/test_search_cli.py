"""Tests for the Master terminal search command output."""

from unittest.mock import MagicMock

from master.cli import MasterCLI
from master.config import MasterConfig


def test_search_cli_prints_summary_ranked_documents_and_snippet(capsys):
    search_coordinator = MagicMock()
    search_coordinator.execute_search.return_value = {
        "query": "distributed search",
        "workers_responded": 2,
        "workers_targeted": 2,
        "total_matches": 1,
        "elapsed_time_sec": 0.125,
        "unavailable_workers": [],
        "workers_without_index": [],
        "worker_errors": {},
        "ranking_scope": "worker-local BM25",
        "results": [
            {
                "doc_id": "DOC001",
                "filename": "DOC001.txt",
                "score": 1.25,
                "snippet": "A distributed search example.",
            }
        ],
    }
    cli = MasterCLI(
        config=MasterConfig(),
        worker_manager=MagicMock(),
        search_coordinator=search_coordinator,
    )

    cli.search("distributed search")

    output = capsys.readouterr().out
    assert "Worker merespons    : 2/2" in output
    assert "Dokumen cocok       : 1" in output
    assert "DOC001.txt" in output
    assert "A distributed search example." in output
    search_coordinator.execute_search.assert_called_once_with(
        "distributed search",
        top_k=10,
    )

"""Unit tests for local tokenized BM25 search."""

from pathlib import Path

import pytest

from worker.config import WorkerConfig
from worker.indexer import LocalIndexer
from worker.search_engine import LocalSearchEngine


@pytest.fixture
def search_engine(tmp_path):
    config = WorkerConfig(
        WORKER_ID="TEST_WORKER",
        LOCAL_INDEX_PATH=str(tmp_path / "indexes"),
    )
    indexer = LocalIndexer(config=config)
    indexer.add_documents_batch(
        [
            {
                "doc_id": "DOC_SHORT",
                "filename": "short.txt",
                "tokens_count": 10,
                "term_frequencies": {"apple": 1, "banana": 1},
                "snippet": "Short document about apple and banana.",
            },
            {
                "doc_id": "DOC_LONG",
                "filename": "long.txt",
                "tokens_count": 100,
                "term_frequencies": {"apple": 1},
                "snippet": "Longer document about apple.",
            },
            {
                "doc_id": "DOC_OTHER",
                "filename": "other.txt",
                "tokens_count": 5,
                "term_frequencies": {"orange": 2},
                "snippet": "An orange document.",
            },
        ]
    )
    return LocalSearchEngine(indexer=indexer)


def test_search_engine_initialization(search_engine):
    assert search_engine.indexer.get_total_documents() == 3


def test_single_word_search_is_case_insensitive_and_returns_metadata(search_engine):
    results = search_engine.search_query("APPLE")

    assert {result["doc_id"] for result in results} == {"DOC_SHORT", "DOC_LONG"}
    assert all(result["filename"].endswith(".txt") for result in results)
    assert all(result["snippet"] for result in results)


def test_multi_word_query_uses_same_stopword_tokenization(search_engine):
    results = search_engine.search_query("the apple banana")
    without_stopword = search_engine.search_query("apple banana")

    assert [result["doc_id"] for result in results] == [
        result["doc_id"] for result in without_stopword
    ]


def test_no_matching_documents_returns_empty_list(search_engine):
    assert search_engine.search_query("volcano") == []


def test_bm25_prefers_shorter_document_when_term_frequency_matches(search_engine):
    results = search_engine.search_query("apple")

    assert results[0]["doc_id"] == "DOC_SHORT"
    assert results[0]["score"] > results[1]["score"]


def test_search_returns_worker_local_collection_statistics(search_engine):
    result = search_engine.search_with_stats("apple", top_k=None)

    assert result["total_documents"] == 3
    assert result["average_document_length"] == pytest.approx((10 + 100 + 5) / 3)
    assert len(result["results"]) == 2


def test_search_reads_excerpt_from_local_dataset_for_legacy_index(tmp_path):
    config = WorkerConfig(
        WORKER_ID="SEARCH_WORKER",
        LOCAL_INDEX_PATH=str(tmp_path / "indexes"),
        LOCAL_DATASET_PATH=str(tmp_path / "documents"),
    )
    dataset_dir = Path(config.LOCAL_DATASET_PATH)
    dataset_dir.mkdir(parents=True)
    (dataset_dir / "legacy.txt").write_text(
        "Legacy local file with searchable content.", encoding="utf-8"
    )
    indexer = LocalIndexer(config)
    indexer.add_documents_batch(
        [
            {
                "doc_id": "LEGACY",
                "filename": "legacy.txt",
                "tokens_count": 5,
                "term_frequencies": {"searchable": 1},
            }
        ]
    )

    results = LocalSearchEngine(indexer).search_query("searchable")

    assert results[0]["snippet"] == "Legacy local file with searchable content."

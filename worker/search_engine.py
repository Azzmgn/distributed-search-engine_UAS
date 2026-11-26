"""Local BM25 search over a Worker-owned inverted index."""

import math
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Union

from worker.document_processor import DocumentProcessor
from worker.indexer import LocalIndexer


class LocalSearchEngine:
    """Search and rank documents in one Worker's local index."""

    def __init__(
        self,
        indexer: LocalIndexer,
        k1: float = 1.5,
        b: float = 0.75,
    ):
        if k1 <= 0:
            raise ValueError("BM25 k1 must be greater than zero.")
        if not 0 <= b <= 1:
            raise ValueError("BM25 b must be between zero and one.")
        self.indexer = indexer
        self.k1 = k1
        self.b = b
        self.processor = DocumentProcessor()

    def tokenize_query(self, query: str) -> List[str]:
        """Normalize and tokenize query text using the document indexing rules."""
        return self.processor.clean_and_tokenize(query)

    def search(
        self,
        query_terms: Union[str, Sequence[str]],
        top_k: Optional[int] = 20,
    ) -> List[Dict[str, Any]]:
        """Return BM25-ranked local matches for raw query text or token terms."""
        if top_k is not None and top_k < 1:
            raise ValueError("top_k must be a positive integer or None.")

        if isinstance(query_terms, str):
            terms = self.tokenize_query(query_terms)
        else:
            terms = self.tokenize_query(" ".join(query_terms))
        return self.search_with_stats(terms, top_k=top_k)["results"]

    def search_query(
        self,
        query_text: str,
        top_k: Optional[int] = 20,
    ) -> List[Dict[str, Any]]:
        """Search raw query text with the indexing tokenizer and stopword list."""
        return self.search(query_text, top_k=top_k)

    def search_with_stats(
        self,
        query: Union[str, Sequence[str]],
        top_k: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Search locally and return the collection statistics used by BM25."""
        if top_k is not None and top_k < 1:
            raise ValueError("top_k must be a positive integer or None.")
        if isinstance(query, str):
            terms = self.tokenize_query(query)
        else:
            terms = self.tokenize_query(" ".join(query))

        snapshot = self.indexer.get_index_snapshot()
        index = snapshot["index"]
        documents = snapshot["documents"]
        document_count = len(documents)

        document_lengths: Dict[str, int] = {}
        missing_lengths = set()
        for doc_id, metadata in documents.items():
            tokens_count = metadata.get("tokens_count")
            if tokens_count is None:
                missing_lengths.add(doc_id)
                document_lengths[doc_id] = 0
            else:
                document_lengths[doc_id] = int(tokens_count or 0)
        fallback_lengths: Dict[str, int] = {}
        for term_postings in index.values():
            for doc_id, frequency in term_postings.items():
                if doc_id in missing_lengths:
                    fallback_lengths[doc_id] = (
                        fallback_lengths.get(doc_id, 0) + int(frequency)
                    )
        for doc_id in missing_lengths:
            document_lengths[doc_id] = fallback_lengths.get(doc_id, 0)

        average_length = (
            sum(document_lengths.values()) / document_count if document_count else 0.0
        )
        if not terms or not document_count:
            return {
                "query_terms": terms,
                "results": [],
                "total_documents": document_count,
                "average_document_length": average_length,
            }

        postings_by_term = {
            term: index.get(term, {})
            for term in set(terms)
        }
        candidate_ids = {
            doc_id
            for postings in postings_by_term.values()
            for doc_id in postings
        }
        results: List[Dict[str, Any]] = []

        for doc_id in candidate_ids:
            doc_length = document_lengths.get(doc_id, 0)
            length_norm = (
                self.k1 * (1 - self.b + self.b * doc_length / average_length)
                if average_length > 0
                else self.k1
            )
            score = 0.0
            for term in terms:
                postings = postings_by_term[term]
                frequency = postings.get(doc_id, 0)
                if not frequency:
                    continue
                document_frequency = len(postings)
                inverse_document_frequency = math.log(
                    1 + (document_count - document_frequency + 0.5)
                    / (document_frequency + 0.5)
                )
                score += (
                    inverse_document_frequency
                    * frequency
                    * (self.k1 + 1)
                    / (frequency + length_norm)
                )

            if score <= 0:
                continue
            metadata = documents.get(doc_id, {})
            snippet = metadata.get("snippet", "") or self._read_local_snippet(
                doc_id,
                metadata.get("filename"),
            )
            results.append(
                {
                    "doc_id": doc_id,
                    "filename": metadata.get("filename") or f"{doc_id}.txt",
                    "score": score,
                    "snippet": snippet,
                    "document_length": doc_length,
                }
            )

        results.sort(key=lambda result: (-result["score"], result["doc_id"]))
        if top_k is not None:
            results = results[:top_k]
        return {
            "query_terms": terms,
            "results": results,
            "total_documents": document_count,
            "average_document_length": average_length,
        }

    def _read_local_snippet(self, doc_id: str, filename: Optional[str]) -> str:
        """Read a short excerpt from the Worker's own dataset when old indexes lack one."""
        if not self.indexer.config:
            return ""
        dataset_dir = Path(self.indexer.config.LOCAL_DATASET_PATH).resolve()
        document_path = (dataset_dir / (filename or f"{doc_id}.txt")).resolve()
        try:
            document_path.relative_to(dataset_dir)
        except ValueError:
            return ""
        if not document_path.is_file():
            return ""
        with document_path.open("rb") as document_file:
            content = document_file.read(1200)
        try:
            decoded = content.decode("utf-8")
        except UnicodeDecodeError:
            decoded = content.decode("latin-1")
        return " ".join(decoded.split())[:240]

    def compute_tfidf_score(self, term: str, doc_id: str, tf: int) -> float:
        """Retain the legacy TF-IDF helper for callers outside BM25 search."""
        snapshot = self.indexer.get_index_snapshot()
        document_count = len(snapshot["documents"])
        postings = snapshot["index"].get(term.lower().strip(), {})
        document_frequency = len(postings)
        if (
            not document_count
            or not document_frequency
            or doc_id not in postings
            or tf <= 0
        ):
            return 0.0
        return tf * math.log((document_count + 1) / (document_frequency + 1))

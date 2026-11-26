"""Struktur dan factory helper untuk pembuatan pesan JSON standar.

Format pesan konsisten:
{
    "type": "<MESSAGE_TYPE>",
    "worker_id": "<WORKER_ID>",
    "payload": { ... },
    "timestamp": 1732338000.123
}
"""

import time
from typing import Any, Dict, List, Optional
from shared.constants import MessageType, PROTOCOL_VERSION


class MessageFactory:
    """Factory helper untuk membuat dictionary pesan sesuai spesifikasi protokol."""

    @staticmethod
    def create_message(
        msg_type: str,
        worker_id: Optional[str] = None,
        payload: Optional[Dict[str, Any]] = None,
        timestamp: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Membuat struktur dasar pesan protokol yang konsisten."""
        return {
            "version": PROTOCOL_VERSION,
            "type": msg_type,
            "worker_id": worker_id,
            "payload": payload if payload is not None else {},
            "timestamp": timestamp if timestamp is not None else time.time(),
        }

    @classmethod
    def create_register(cls, worker_id: str, specs: Dict[str, Any]) -> Dict[str, Any]:
        """Pesan registrasi awal dari Worker ke Master."""
        return cls.create_message(
            msg_type=MessageType.REGISTER,
            worker_id=worker_id,
            payload={"specs": specs},
        )

    @classmethod
    def create_register_ack(
        cls,
        status: str = "OK",
        message: str = "Registrasi berhasil",
        config: Optional[Dict[str, Any]] = None,
        generation_id: Optional[str] = None,
        capabilities: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Konfirmasi penerimaan registrasi dari Master ke Worker."""
        payload = {
            "status": status,
            "message": message,
            "config": config or {},
        }
        if generation_id is not None:
            payload["generation_id"] = generation_id
        if capabilities is not None:
            payload["protocol_capabilities"] = list(capabilities)
        return cls.create_message(
            msg_type=MessageType.REGISTER_ACK,
            worker_id="MASTER",
            payload=payload,
        )

    @classmethod
    def create_heartbeat(
        cls,
        worker_id: str,
        metrics: Dict[str, Any],
        status: str = "ONLINE",
    ) -> Dict[str, Any]:
        """Pesan detak jantung periodik dari Worker ke Master."""
        return cls.create_message(
            msg_type=MessageType.HEARTBEAT,
            worker_id=worker_id,
            payload={
                "status": status,
                "metrics": metrics,
            },
        )

    @classmethod
    def create_heartbeat_ack(cls, status: str = "OK") -> Dict[str, Any]:
        """Konfirmasi heartbeat dari Master ke Worker."""
        return cls.create_message(
            msg_type=MessageType.HEARTBEAT_ACK,
            worker_id="MASTER",
            payload={"status": status},
        )

    @classmethod
    def create_status_request(cls) -> Dict[str, Any]:
        """Permintaan status dari Master ke Worker."""
        return cls.create_message(
            msg_type=MessageType.STATUS_REQUEST,
            worker_id="MASTER",
            payload={},
        )

    @classmethod
    def create_status_response(cls, worker_id: str, status_info: Dict[str, Any]) -> Dict[str, Any]:
        """Tanggapan status dari Worker ke Master."""
        return cls.create_message(
            msg_type=MessageType.STATUS_RESPONSE,
            worker_id=worker_id,
            payload=status_info,
        )

    @classmethod
    def create_error(
        cls,
        worker_id: Optional[str],
        error_code: str,
        error_message: str,
    ) -> Dict[str, Any]:
        """Pesan kesalahan sistem."""
        return cls.create_message(
            msg_type=MessageType.ERROR,
            worker_id=worker_id,
            payload={
                "code": error_code,
                "message": error_message,
            },
        )

    @classmethod
    def create_index_task(
        cls,
        task_id: str,
        documents: list,
        master_id: str = "MASTER",
        generation_id: Optional[str] = None,
        attempt_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Tugas pengindeksan dokumen dari Master ke Worker."""
        payload = {
            "task_id": task_id,
            "documents": documents,
        }
        if generation_id is not None:
            payload["generation_id"] = generation_id
        if attempt_id is not None:
            payload["attempt_id"] = attempt_id
        return cls.create_message(
            msg_type=MessageType.INDEX_TASK,
            worker_id=master_id,
            payload=payload,
        )

    @classmethod
    def create_index_progress(
        cls,
        worker_id: str,
        task_id: str,
        progress_percent: float,
        message: str = "",
        generation_id: Optional[str] = None,
        attempt_id: Optional[str] = None,
        processed_documents: Optional[int] = None,
        total_documents: Optional[int] = None,
        progress_percentage: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Laporan progres pengerjaan task dari Worker ke Master."""
        payload = {
            "task_id": task_id,
            "worker_id": worker_id,
            "progress_percent": progress_percent,
            "progress_percentage": (
                progress_percent
                if progress_percentage is None
                else progress_percentage
            ),
            "message": message,
        }
        if processed_documents is not None:
            payload["processed_documents"] = processed_documents
        if total_documents is not None:
            payload["total_documents"] = total_documents
        if generation_id is not None:
            payload["generation_id"] = generation_id
        if attempt_id is not None:
            payload["attempt_id"] = attempt_id
        return cls.create_message(
            msg_type=MessageType.INDEX_PROGRESS,
            worker_id=worker_id,
            payload=payload,
        )

    @classmethod
    def create_index_result(
        cls,
        worker_id: str,
        task_id: str,
        docs_count: int,
        unique_terms: int,
        duration_sec: float,
        status: str = "COMPLETED",
        index_file: Optional[str] = None,
        generation_id: Optional[str] = None,
        attempt_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Hasil pengerjaan pengindeksan dokumen dari Worker ke Master."""
        payload = {
            "task_id": task_id,
            "docs_count": docs_count,
            "unique_terms": unique_terms,
            "duration_sec": round(duration_sec, 4),
            "status": status,
            "index_file": index_file,
        }
        if generation_id is not None:
            payload["generation_id"] = generation_id
        if attempt_id is not None:
            payload["attempt_id"] = attempt_id
        return cls.create_message(
            msg_type=MessageType.INDEX_RESULT,
            worker_id=worker_id,
            payload=payload,
        )

    @classmethod
    def create_task_error(
        cls,
        worker_id: str,
        task_id: str,
        error_message: str,
        generation_id: Optional[str] = None,
        attempt_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Laporan kegagalan pengerjaan task dari Worker ke Master."""
        payload = {
            "task_id": task_id,
            "error": error_message,
        }
        if generation_id is not None:
            payload["generation_id"] = generation_id
        if attempt_id is not None:
            payload["attempt_id"] = attempt_id
        return cls.create_message(
            msg_type=MessageType.TASK_ERROR,
            worker_id=worker_id,
            payload=payload,
        )

    @classmethod
    def create_task_cancel(
        cls,
        task_id: str,
        attempt_id: str,
        generation_id: str,
        master_id: str = "MASTER",
    ) -> Dict[str, Any]:
        """Cancel one specific active task attempt on a Worker."""
        return cls.create_message(
            msg_type=MessageType.TASK_CANCEL,
            worker_id=master_id,
            payload={
                "task_id": task_id,
                "attempt_id": attempt_id,
                "generation_id": generation_id,
            },
        )

    @classmethod
    def create_search_task(
        cls,
        query_id: str,
        query: str,
        master_id: str = "MASTER",
    ) -> Dict[str, Any]:
        """Tugas pencarian dari Master ke Worker."""
        return cls.create_message(
            msg_type=MessageType.SEARCH_TASK,
            worker_id=master_id,
            payload={"query_id": query_id, "query": query},
        )

    @classmethod
    def create_search_result(
        cls,
        worker_id: str,
        query_id: str,
        results: list,
        total_documents: int,
        average_document_length: float,
    ) -> Dict[str, Any]:
        """Hasil pencarian lokal dari Worker."""
        return cls.create_message(
            msg_type=MessageType.SEARCH_RESULT,
            worker_id=worker_id,
            payload={
                "query_id": query_id,
                "worker_id": worker_id,
                "results": results,
                "total_documents": total_documents,
                "average_document_length": average_document_length,
                "ranking_scope": "worker-local BM25",
            },
        )

    @classmethod
    def create_search_error(
        cls,
        worker_id: str,
        query_id: str,
        error_message: str,
    ) -> Dict[str, Any]:
        """Laporan kegagalan pencarian lokal dari Worker."""
        return cls.create_message(
            msg_type=MessageType.SEARCH_ERROR,
            worker_id=worker_id,
            payload={
                "query_id": query_id,
                "worker_id": worker_id,
                "error": error_message,
            },
        )

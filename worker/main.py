"""Entry point utama untuk menjalankan aplikasi Worker pada PC 2 s.d. 10.

Tanggung Jawab:
- Membaca argumen terminal (--worker-id, --master-host, --port, --heartbeat-interval, --processes).
- Membuka koneksi TCP ke Master.
- Mendaftarkan Worker dan spesifikasi hardware.
- Menjalankan HeartbeatSender periodik non-blocking.
- Menerima dan mengeksekusi pesan INDEX_TASK menggunakan Multiprocessing.
- Membangun dan menyimpan Inverted Index ke disk lokal.
- Mengirimkan laporan INDEX_RESULT kembali ke Master.
- Mengelola auto-reconnect tanpa henti saat koneksi terputus.
"""

import argparse
import os
import sys
import threading
import time
from pathlib import Path
from typing import Any, Dict, Optional

# Pastikan root direktori proyek ada di sys.path agar import shared berfungsi
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from shared.constants import (
    DEFAULT_HEARTBEAT_INTERVAL,
    DEFAULT_MASTER_PORT,
    DEFAULT_RECONNECT_DELAY,
    MessageType,
)
from shared.exceptions import ConnectionClosedError
from shared.logger import setup_logger
from shared.message import MessageFactory
from worker.config import WorkerConfig
from worker.heartbeat import HeartbeatSender
from worker.indexer import LocalIndexer
from worker.network_client import NetworkClient
from worker.parallel_processor import ParallelProcessor, ProcessingCancelledError
from worker.search_engine import LocalSearchEngine
from worker.worker_cli import WorkerCLI
from worker.worker_registration import WorkerRegistration

logger = setup_logger("WorkerMain")


def parse_arguments(argv=None) -> WorkerConfig:
    """Membaca parameter dari argumen terminal CLI."""
    parser = argparse.ArgumentParser(
        description="Distributed Search Engine - Worker Node (PC 2-10)"
    )
    parser.add_argument(
        "--worker-id",
        type=str,
        default=os.getenv("WORKER_ID"),
        required=not bool(os.getenv("WORKER_ID")),
        help="ID unik Worker (wajib diisi, misal: WORKER_01, WORKER_02)",
    )
    parser.add_argument(
        "--master-host",
        type=str,
        default=os.getenv("MASTER_HOST"),
        help="Alamat IP komputer Master (contoh: 192.168.137.1)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=os.getenv("MASTER_PORT", DEFAULT_MASTER_PORT),
        help="Port TCP Master (default: 5000)",
    )
    parser.add_argument(
        "--heartbeat-interval",
        type=float,
        default=os.getenv("HEARTBEAT_INTERVAL", DEFAULT_HEARTBEAT_INTERVAL),
        help="Interval pengiriman heartbeat ke Master (default: 3.0s)",
    )
    parser.add_argument(
        "--reconnect-delay",
        type=float,
        default=os.getenv("RECONNECT_DELAY", DEFAULT_RECONNECT_DELAY),
        help="Jeda waktu sebelum mencoba reconnect saat terputus (default: 3.0s)",
    )
    parser.add_argument(
        "--processes",
        type=int,
        default=os.getenv("MAX_PROCESSES", 0),
        help="Jumlah worker process multiprocessing (0 = otomatis sesuai CPU Cores)",
    )

    args = parser.parse_args(argv)
    if not args.worker_id or not args.worker_id.strip():
        parser.error("--worker-id wajib diisi melalui argumen atau WORKER_ID.")
    if not args.master_host or not args.master_host.strip():
        parser.error("--master-host wajib diisi melalui argumen atau MASTER_HOST.")

    return WorkerConfig(
        WORKER_ID=args.worker_id,
        MASTER_HOST=args.master_host,
        MASTER_PORT=args.port,
        HEARTBEAT_INTERVAL=args.heartbeat_interval,
        RECONNECT_DELAY=args.reconnect_delay,
        MAX_PROCESSES=args.processes,
    )


def handle_index_task(
    task_payload: Dict[str, Any],
    config: WorkerConfig,
    client: NetworkClient,
    indexer: LocalIndexer,
    processor: ParallelProcessor,
    cancel_event: Optional[threading.Event] = None,
):
    """Menangani eksekusi INDEX_TASK pada thread terpisah agar tidak memblokir listener TCP & heartbeat."""
    task_id = task_payload.get("task_id")
    attempt_id = task_payload.get("attempt_id")
    documents = task_payload.get("documents")
    generation_id = task_payload.get("generation_id")

    # Validasi input task
    if (
        not isinstance(task_id, str)
        or not task_id
        or not isinstance(attempt_id, str)
        or not attempt_id
        or not isinstance(generation_id, str)
        or not generation_id
        or generation_id != client.generation_id
        or documents is None
        or not isinstance(documents, list)
    ):
        logger.error(
            f"[TASK_ERROR] Payload INDEX_TASK tidak valid: task_id={task_id}, "
            f"attempt_id={attempt_id}, docs={type(documents)}"
        )
        error_msg = MessageFactory.create_task_error(
            worker_id=config.WORKER_ID,
            task_id=task_id or "INVALID_TASK",
            error_message="Format payload task tidak valid atau dokumen bukan list.",
            generation_id=generation_id,
            attempt_id=attempt_id,
        )
        client.send_message(error_msg)
        return

    logger.info(
        f"[INDEX_TASK] Menerima tugas '{task_id}' berisi {len(documents)} dokumen. Memulai pemrosesan paralel..."
    )

    def report_progress(processed_documents: int, total_documents: int) -> bool:
        if cancel_event and cancel_event.is_set():
            return False
        percentage = (
            100.0 * processed_documents / total_documents
            if total_documents
            else 0.0
        )
        return client.send_message(
            MessageFactory.create_index_progress(
                worker_id=config.WORKER_ID,
                task_id=task_id,
                progress_percent=percentage,
                message="Pemrosesan dokumen berlangsung.",
                generation_id=generation_id,
                attempt_id=attempt_id,
                processed_documents=processed_documents,
                total_documents=total_documents,
                progress_percentage=percentage,
            )
        )

    try:
        if cancel_event and cancel_event.is_set():
            return
        client.send_message(
            MessageFactory.create_index_progress(
                worker_id=config.WORKER_ID,
                task_id=task_id,
                progress_percent=0.0,
                message="Memulai pemrosesan batch dokumen...",
                generation_id=generation_id,
                attempt_id=attempt_id,
                processed_documents=0,
                total_documents=len(documents),
                progress_percentage=0.0,
            )
        )

        # 1. Simpan dokumen secara lokal di folder LOCAL_DATASET_PATH jika konten disertakan
        local_docs_dir = Path(config.LOCAL_DATASET_PATH)
        local_docs_dir.mkdir(parents=True, exist_ok=True)

        for doc in documents:
            doc_id = doc.get("doc_id", "UNKNOWN")
            filename = doc.get("filename") or f"{doc_id}.txt"
            content = doc.get("content", "")
            if content:
                file_path = local_docs_dir / filename
                with open(file_path, "w", encoding="utf-8") as f:
                    f.write(content)

        if cancel_event and cancel_event.is_set():
            return

        # 2. Proses dokumen menggunakan Multiprocessing
        processed_docs, duration = processor.process_documents(
            documents,
            mode="parallel",
            progress_callback=report_progress,
        )
        if cancel_event and cancel_event.is_set():
            return
        document_contents = {
            document.get("doc_id"): document.get("content", "")
            for document in documents
        }
        for processed_doc in processed_docs:
            content = document_contents.get(processed_doc.get("doc_id"), "")
            processed_doc["snippet"] = " ".join(content.split())[:240]

        # 3. Masukkan ke Inverted Index lokal
        if cancel_event and cancel_event.is_set():
            return
        indexer.add_documents_batch(processed_docs)

        # 4. Simpan indeks lokal ke disk (folder indexes/)
        if cancel_event and cancel_event.is_set():
            return
        saved_index_path = indexer.save_to_disk()

        # 5. Kirim INDEX_RESULT ke Master
        if cancel_event and cancel_event.is_set():
            return
        result_msg = MessageFactory.create_index_result(
            worker_id=config.WORKER_ID,
            task_id=task_id,
            docs_count=len(processed_docs),
            unique_terms=indexer.get_unique_terms_count(),
            duration_sec=duration,
            status="COMPLETED",
            index_file=str(saved_index_path),
            generation_id=generation_id,
            attempt_id=attempt_id,
        )

        client.send_message(result_msg)
        logger.info(
            f"[INDEX_RESULT] Tugas '{task_id}' selesai dalam {duration:.4f} detik. "
            f"Total Dokumen: {indexer.get_total_documents()} | Term Unik: {indexer.get_unique_terms_count()}"
        )

    except ProcessingCancelledError:
        logger.info(
            f"[TASK_CANCELLED] Attempt '{attempt_id}' task '{task_id}' dihentikan."
        )
    except Exception as err:
        if cancel_event and cancel_event.is_set():
            return
        logger.error(f"[TASK_ERROR] Gagal memproses task '{task_id}': {err}")
        error_msg = MessageFactory.create_task_error(
            worker_id=config.WORKER_ID,
            task_id=task_id,
            error_message=str(err),
            generation_id=generation_id,
            attempt_id=attempt_id,
        )
        client.send_message(error_msg)


def handle_search_task(
    task_payload: Dict[str, Any],
    config: WorkerConfig,
    client: NetworkClient,
    search_engine: LocalSearchEngine,
):
    """Search the local Worker index without blocking its socket listener."""
    query_id = task_payload.get("query_id")
    query = task_payload.get("query")
    if not isinstance(query_id, str) or not query_id or not isinstance(query, str):
        error_msg = MessageFactory.create_search_error(
            worker_id=config.WORKER_ID,
            query_id=query_id if isinstance(query_id, str) and query_id else "INVALID_QUERY",
            error_message="Payload SEARCH_TASK harus berisi query_id dan query.",
        )
        client.send_message(error_msg)
        return

    try:
        local_result = search_engine.search_with_stats(query, top_k=None)
        result_msg = MessageFactory.create_search_result(
            worker_id=config.WORKER_ID,
            query_id=query_id,
            results=local_result["results"],
            total_documents=local_result["total_documents"],
            average_document_length=local_result["average_document_length"],
        )
        client.send_message(result_msg)
    except Exception as err:
        logger.error(f"[SEARCH_ERROR] Query '{query_id}' gagal diproses: {err}")
        error_msg = MessageFactory.create_search_error(
            worker_id=config.WORKER_ID,
            query_id=query_id,
            error_message=str(err),
        )
        client.send_message(error_msg)


def run_worker_lifecycle(config: WorkerConfig):
    """Menjalankan siklus hidup koneksi Worker dengan mekanisme auto-reconnect dan task processing."""
    cli = WorkerCLI(config=config)
    cli.display_banner()

    client = NetworkClient(config=config)
    indexer = LocalIndexer(config=config)
    processor = ParallelProcessor(config=config)
    search_engine = LocalSearchEngine(indexer=indexer)
    registration = WorkerRegistration(
        config=config,
        network_client=client,
        indexer=indexer,
    )

    while True:
        logger.info(
            f"Mencoba menghubungkan {config.WORKER_ID} ke Master ({config.MASTER_HOST}:{config.MASTER_PORT})..."
        )

        connected = client.connect()
        if connected:
            # 1. Registrasi ke Master
            registered = registration.register()
            if registered:
                # 2. Jalankan HeartbeatSender (background thread)
                connection_alive = [True]
                active_task_events: Dict[tuple, threading.Event] = {}
                active_task_lock = threading.Lock()

                def on_disconnect():
                    connection_alive[0] = False

                heartbeat_sender = HeartbeatSender(
                    config=config,
                    network_client=client,
                    on_connection_lost=on_disconnect,
                )
                heartbeat_sender.start()

                logger.info(
                    f"Worker {config.WORKER_ID} aktif & siap menerima task. (Multiprocessing workers: {processor.num_workers})"
                )

                # 3. Loop Listener Menerima Pesan dari Master
                try:
                    while connection_alive[0] and client.is_connected:
                        msg = client.receive_message()
                        msg_type = msg.get("type")

                        if msg_type == MessageType.HEARTBEAT_ACK:
                            heartbeat_sender.record_ack()

                        elif msg_type == MessageType.INDEX_TASK:
                            payload = msg.get("payload", {})
                            task_id = payload.get("task_id")
                            attempt_id = payload.get("attempt_id")
                            task_generation = payload.get("generation_id")
                            if not all(
                                isinstance(value, str) and value
                                for value in (task_id, attempt_id, task_generation)
                            ):
                                task_thread = threading.Thread(
                                    target=handle_index_task,
                                    args=(payload, config, client, indexer, processor),
                                    daemon=True,
                                )
                                task_thread.start()
                                continue
                            cancel_event = threading.Event()
                            task_key = (task_id, attempt_id, task_generation)
                            with active_task_lock:
                                if task_key in active_task_events:
                                    logger.warning(
                                        f"Attempt task duplikat '{attempt_id}' diabaikan."
                                    )
                                    continue
                                active_task_events[task_key] = cancel_event

                            def run_index_task(task_payload, key, task_cancel_event):
                                try:
                                    handle_index_task(
                                        task_payload,
                                        config,
                                        client,
                                        indexer,
                                        processor,
                                        task_cancel_event,
                                    )
                                finally:
                                    with active_task_lock:
                                        if active_task_events.get(key) is task_cancel_event:
                                            active_task_events.pop(key, None)

                            task_thread = threading.Thread(
                                target=run_index_task,
                                args=(payload, task_key, cancel_event),
                                daemon=True,
                            )
                            task_thread.start()

                        elif msg_type == MessageType.TASK_CANCEL:
                            payload = msg.get("payload", {})
                            task_id = payload.get("task_id")
                            attempt_id = payload.get("attempt_id")
                            task_generation = payload.get("generation_id")
                            if (
                                msg.get("worker_id") != "MASTER"
                                or not all(
                                    isinstance(value, str) and value
                                    for value in (task_id, attempt_id, task_generation)
                                )
                            ):
                                logger.warning("TASK_CANCEL dengan identitas tidak valid diabaikan.")
                                continue
                            if (
                                task_generation != client.generation_id
                                or (
                                    msg.get("generation_id") is not None
                                    and msg.get("generation_id") != client.generation_id
                                )
                            ):
                                logger.warning("TASK_CANCEL dari generation lama diabaikan.")
                                continue
                            task_key = (task_id, attempt_id, task_generation)
                            with active_task_lock:
                                cancel_event = active_task_events.get(task_key)
                            if cancel_event:
                                cancel_event.set()

                        elif msg_type == MessageType.SEARCH_TASK:
                            payload = msg.get("payload", {})
                            search_thread = threading.Thread(
                                target=handle_search_task,
                                args=(payload, config, client, search_engine),
                                daemon=True,
                            )
                            search_thread.start()

                        elif msg_type == MessageType.STATUS_REQUEST:
                            status_resp = MessageFactory.create_status_response(
                                worker_id=config.WORKER_ID,
                                status_info={
                                    "total_documents": indexer.get_total_documents(),
                                    "unique_terms": indexer.get_unique_terms_count(),
                                },
                            )
                            client.send_message(status_resp)

                        elif msg_type == MessageType.ERROR:
                            logger.error(f"Menerima error dari Master: {msg.get('payload')}")

                        else:
                            logger.warning(f"Tipe pesan tidak dikenali dari Master: {msg_type}")

                except ConnectionClosedError:
                    logger.warning("Koneksi socket ditutup oleh remote Master.")
                except Exception as err:
                    logger.error(f"Kesalahan pada listener Worker: {err}")

                # Bersihkan sesi saat koneksi putus
                with active_task_lock:
                    for task_cancel_event in active_task_events.values():
                        task_cancel_event.set()
                heartbeat_sender.stop()
                client.disconnect()
                logger.warning(
                    f"Koneksi ke Master terputus. Menunggu {config.RECONNECT_DELAY} detik sebelum reconnect..."
                )
            else:
                logger.warning("Registrasi ditolak atau gagal. Menutup koneksi.")
                client.disconnect()
        else:
            logger.warning(
                f"Master belum dapat dijangkau. Mencoba kembali dalam {config.RECONNECT_DELAY} detik..."
            )

        try:
            time.sleep(config.RECONNECT_DELAY)
        except KeyboardInterrupt:
            logger.info("Program dihentikan oleh pengguna.")
            sys.exit(0)


def main():
    """Fungsi utama peluncur Worker Node."""
    try:
        config = parse_arguments()
        run_worker_lifecycle(config=config)
    except KeyboardInterrupt:
        logger.info("Worker dimatikan.")
        sys.exit(0)


if __name__ == "__main__":
    main()

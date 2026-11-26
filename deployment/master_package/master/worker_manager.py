"""Pengelola koneksi, registrasi, dan komunikasi TCP Worker pada Master.

Tanggung Jawab:
- Mengikat socket server TCP ke 0.0.0.0:5000 (dapat dikonfigurasi).
- Menerima koneksi baru dari Worker dan menangani setiap Worker pada thread terpisah.
- Memproses pesan registrasi (REGISTER), menyimpan profil hardware (Core, RAM, Hostname).
- Memproses pesan detak jantung (HEARTBEAT) dan membalas dengan HEARTBEAT_ACK.
- Menangani penerimaan hasil pengindeksan (INDEX_RESULT, INDEX_PROGRESS, TASK_ERROR).
- Melacak daftar tugas aktif (active_tasks) per Worker.
- Meneruskan event ke callback IndexCoordinator dan FaultTolerance.
- Menandai Worker yang terputus sebagai OFFLINE dan mengizinkan reconnect.
"""

import socket
import threading
import time
import uuid
from typing import Any, Callable, Dict, List, Optional

from shared.constants import (
    ATTEMPT_ID_CAPABILITY,
    GENERATION_ID_CAPABILITY,
    MessageType,
    TASK_PROGRESS_TIMEOUT_CAPABILITY,
    WorkerStatus,
)
from shared.exceptions import ConnectionClosedError, ProtocolError
from shared.logger import setup_logger
from shared.message import MessageFactory
from shared.protocol import NetworkProtocol
from master.config import MasterConfig

logger = setup_logger("WorkerManager")


class WorkerSession:
    """Representasi satu sesi koneksi Worker di Master."""

    def __init__(
        self,
        worker_id: str,
        client_socket: socket.socket,
        address: tuple,
        specs: Dict[str, Any],
    ):
        self.worker_id = worker_id
        self.socket = client_socket
        self.address = address
        self.specs = specs
        self.generation_id = uuid.uuid4().hex
        self.status = WorkerStatus.ONLINE
        self.has_index = bool(specs.get("index_available", False))
        self.connected_at = time.time()
        self.last_heartbeat_time = time.time()
        self.latest_metrics: Dict[str, Any] = {
            "cpu_percent": specs.get("cpu_percent", 0.0),
            "ram_percent": specs.get("ram_percent", 0.0),
        }
        self.active_tasks: List[str] = []
        self.active_attempts: Dict[str, str] = {}
        self.lock = threading.Lock()

    def update_heartbeat(self, metrics: Dict[str, Any], status: str = WorkerStatus.ONLINE):
        """Memperbarui waktu heartbeat terakhir dan metrik hardware."""
        self.last_heartbeat_time = time.time()
        self.latest_metrics = metrics
        self.status = status

    def add_active_task(self, task_id: str, attempt_id: Optional[str] = None):
        """Menambahkan task ID ke daftar tugas aktif pada worker ini."""
        with self.lock:
            if task_id not in self.active_tasks:
                self.active_tasks.append(task_id)
            if attempt_id:
                self.active_attempts[task_id] = attempt_id

    def remove_active_task(
        self,
        task_id: str,
        attempt_id: Optional[str] = None,
    ) -> bool:
        """Menghapus task ID dari daftar tugas aktif."""
        with self.lock:
            if task_id not in self.active_tasks:
                return False
            current_attempt = self.active_attempts.get(task_id)
            if attempt_id is not None and current_attempt != attempt_id:
                return False
            self.active_tasks.remove(task_id)
            self.active_attempts.pop(task_id, None)
            return True

    def send_message(self, message: Dict[str, Any]) -> bool:
        """Mengirim pesan terenkapsulasi ke Worker secara thread-safe."""
        with self.lock:
            if not self.socket:
                return False
            try:
                NetworkProtocol.send_message(self.socket, message)
                return True
            except ConnectionClosedError:
                self.status = WorkerStatus.OFFLINE
                return False

    def close(self):
        """Menutup socket sesi Worker dengan aman."""
        with self.lock:
            if self.socket:
                try:
                    self.socket.close()
                except OSError:
                    pass
                self.socket = None
            self.status = WorkerStatus.OFFLINE


class WorkerManager:
    """Server TCP Master pengelola seluruh Worker Node."""

    def __init__(self, config: MasterConfig):
        self.config = config
        self.server_socket: Optional[socket.socket] = None
        self.workers: Dict[str, WorkerSession] = {}
        self.workers_lock = threading.Lock()
        self.is_running = False
        self._accept_thread: Optional[threading.Thread] = None

        # Callbacks untuk event integrasi
        self.on_task_result_callback: Optional[
            Callable[[str, Dict[str, Any], str], bool]
        ] = None
        self.on_task_progress_callback: Optional[
            Callable[[str, Dict[str, Any], str], bool]
        ] = None
        self.on_task_error_callback: Optional[
            Callable[[str, Dict[str, Any], str], bool]
        ] = None
        self.on_worker_offline_callback: Optional[Callable[[str, str], None]] = None
        self.on_search_result_callback: Optional[Callable[[str, Dict[str, Any]], None]] = None
        self.on_search_error_callback: Optional[Callable[[str, Dict[str, Any]], None]] = None

    def start_server(self):
        """Memulai listener TCP server pada background thread."""
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        try:
            self.server_socket.bind((self.config.MASTER_HOST, self.config.MASTER_PORT))
            self.server_socket.listen(128)
            self.is_running = True
            logger.info(
                f"Master TCP Server aktif pada {self.config.MASTER_HOST}:{self.config.MASTER_PORT}"
            )
        except OSError as err:
            logger.error(f"Gagal melakukan bind TCP server: {err}")
            raise

        self._accept_thread = threading.Thread(
            target=self._accept_loop,
            name="MasterAcceptThread",
            daemon=True,
        )
        self._accept_thread.start()

    def _accept_loop(self):
        """Loop menerima koneksi masuk dari Worker."""
        logger.info("Menunggu koneksi dari Worker Nodes...")
        while self.is_running:
            try:
                client_sock, client_addr = self.server_socket.accept()
                logger.info(f"Koneksi baru masuk dari {client_addr[0]}:{client_addr[1]}")
                handler_thread = threading.Thread(
                    target=self._handle_client_connection,
                    args=(client_sock, client_addr),
                    daemon=True,
                )
                handler_thread.start()
            except OSError:
                break

    def _handle_client_connection(self, client_sock: socket.socket, client_addr: tuple):
        """Menangani siklus hidup koneksi Worker individual."""
        worker_id: Optional[str] = None
        session: Optional[WorkerSession] = None
        try:
            # 1. Langkah Pertama: Worker Wajib Mengirim Pesan REGISTER
            first_msg = NetworkProtocol.unpack_message(client_sock)
            if first_msg.get("type") != MessageType.REGISTER:
                logger.warning(
                    f"Pesan awal dari {client_addr} bukan REGISTER: {first_msg.get('type')}. Menolak koneksi."
                )
                error_msg = MessageFactory.create_error(
                    worker_id=None,
                    error_code="REGISTRATION_REQUIRED",
                    error_message="Pesan pertama harus bertipe REGISTER",
                )
                NetworkProtocol.send_message(client_sock, error_msg)
                client_sock.close()
                return

            worker_id = first_msg.get("worker_id")
            if not worker_id:
                logger.warning(f"Koneksi dari {client_addr} tidak menyertakan worker_id.")
                client_sock.close()
                return

            specs = first_msg.get("payload", {}).get("specs", {})
            capabilities = specs.get("protocol_capabilities", [])
            if (
                not isinstance(capabilities, list)
                or GENERATION_ID_CAPABILITY not in capabilities
            ):
                error_msg = MessageFactory.create_error(
                    worker_id="MASTER",
                    error_code="GENERATION_ID_REQUIRED",
                    error_message=(
                        "Worker harus mendukung kapabilitas session_generation_v1."
                    ),
                )
                NetworkProtocol.send_message(client_sock, error_msg)
                client_sock.close()
                logger.warning(
                    f"Worker '{worker_id}' ditolak karena tidak mengiklankan "
                    f"{GENERATION_ID_CAPABILITY}."
                )
                return

            if ATTEMPT_ID_CAPABILITY not in capabilities:
                error_msg = MessageFactory.create_error(
                    worker_id="MASTER",
                    error_code="ATTEMPT_ID_REQUIRED",
                    error_message=(
                        "Worker harus mendukung kapabilitas task_attempt_v1."
                    ),
                )
                NetworkProtocol.send_message(client_sock, error_msg)
                client_sock.close()
                logger.warning(
                    f"Worker '{worker_id}' ditolak karena tidak mengiklankan "
                    f"{ATTEMPT_ID_CAPABILITY}."
                )
                return

            if TASK_PROGRESS_TIMEOUT_CAPABILITY not in capabilities:
                error_msg = MessageFactory.create_error(
                    worker_id="MASTER",
                    error_code="TASK_PROGRESS_REQUIRED",
                    error_message=(
                        "Worker harus mendukung kapabilitas task_progress_timeout_v1."
                    ),
                )
                NetworkProtocol.send_message(client_sock, error_msg)
                client_sock.close()
                logger.warning(
                    f"Worker '{worker_id}' ditolak karena tidak mengiklankan "
                    f"{TASK_PROGRESS_TIMEOUT_CAPABILITY}."
                )
                return

            replaced_session: Optional[WorkerSession] = None
            with self.workers_lock:
                if worker_id in self.workers:
                    # Worker melakukan RECONNECT
                    logger.info(f"Worker {worker_id} melakukan RECONNECT dari {client_addr[0]}:{client_addr[1]}")
                    replaced_session = self.workers[worker_id]
                    replaced_session.close()

                # Daftarkan / Perbarui Sesi Worker
                session = WorkerSession(
                    worker_id=worker_id,
                    client_socket=client_sock,
                    address=client_addr,
                    specs=specs,
                )
                self.workers[worker_id] = session

            if replaced_session and self.on_worker_offline_callback:
                self._notify_worker_offline(
                    worker_id,
                    replaced_session.generation_id,
                )

            # Kirim REGISTER_ACK
            ack_msg = MessageFactory.create_register_ack(
                status="OK",
                message=f"Registrasi Worker {worker_id} berhasil diterima Master",
                config={
                    "heartbeat_interval": self.config.HEARTBEAT_INTERVAL,
                    "heartbeat_timeout": self.config.HEARTBEAT_TIMEOUT,
                },
                generation_id=session.generation_id,
                capabilities=[
                    GENERATION_ID_CAPABILITY,
                    ATTEMPT_ID_CAPABILITY,
                    TASK_PROGRESS_TIMEOUT_CAPABILITY,
                ],
            )
            session.send_message(ack_msg)
            logger.info(
                f"[REGISTERED] Worker: {worker_id} | Host: {specs.get('hostname', client_addr[0])} "
                f"| Cores: {specs.get('cpu_cores_logical', '?')} | RAM: {specs.get('ram_total_mb', '?')} MB"
            )

            # 2. Loop Menerima Pesan Rutin (HEARTBEAT, INDEX_RESULT, dsb)
            while self.is_running:
                msg = NetworkProtocol.unpack_message(client_sock)
                if not self._is_current_session(worker_id, session):
                    logger.warning(
                        f"Pesan dari sesi lama Worker '{worker_id}' diabaikan."
                    )
                    break
                if msg.get("generation_id") != session.generation_id:
                    logger.warning(
                        f"Pesan dari Worker '{worker_id}' tanpa generation aktif "
                        "diabaikan."
                    )
                    continue
                msg_type = msg.get("type")

                if msg_type == MessageType.HEARTBEAT:
                    payload = msg.get("payload", {})
                    metrics = payload.get("metrics", {})
                    worker_status = payload.get("status", WorkerStatus.ONLINE)

                    session.update_heartbeat(metrics=metrics, status=worker_status)

                    # Balas HEARTBEAT_ACK
                    ack = MessageFactory.create_heartbeat_ack(status="OK")
                    session.send_message(ack)

                elif msg_type == MessageType.INDEX_RESULT:
                    payload = msg.get("payload", {})
                    if not self._has_valid_task_identity(worker_id, msg, session):
                        continue
                    task_id = payload.get("task_id", "")
                    accepted = False
                    if self.on_task_result_callback:
                        try:
                            accepted = self.on_task_result_callback(
                                worker_id,
                                payload,
                                session.generation_id,
                            ) is True
                        except Exception as cb_err:
                            logger.error(f"Error pada callback on_task_result: {cb_err}")
                    if accepted:
                        session.remove_active_task(task_id, payload.get("attempt_id"))
                        logger.info(
                            f"[INDEX_RESULT] Diterima dari {worker_id} | Task: {task_id} "
                            f"| Dokumen: {payload.get('docs_count')} | Terms: {payload.get('unique_terms')} "
                            f"| Durasi: {payload.get('duration_sec')}s | Status: {payload.get('status')}"
                        )

                elif msg_type == MessageType.INDEX_PROGRESS:
                    payload = msg.get("payload", {})
                    if not self._has_valid_task_identity(worker_id, msg, session):
                        continue
                    logger.debug(
                        f"[INDEX_PROGRESS] {worker_id} Task {payload.get('task_id')}: {payload.get('progress_percent')}%"
                    )
                    if self.on_task_progress_callback:
                        try:
                            self.on_task_progress_callback(
                                worker_id,
                                payload,
                                session.generation_id,
                            )
                        except Exception as cb_err:
                            logger.error(f"Error pada callback on_task_progress: {cb_err}")

                elif msg_type == MessageType.TASK_ERROR:
                    payload = msg.get("payload", {})
                    if not self._has_valid_task_identity(worker_id, msg, session):
                        continue
                    task_id = payload.get("task_id", "")
                    accepted = False
                    if self.on_task_error_callback:
                        try:
                            accepted = self.on_task_error_callback(
                                worker_id,
                                payload,
                                session.generation_id,
                            ) is True
                        except Exception as cb_err:
                            logger.error(f"Error pada callback on_task_error: {cb_err}")
                    if accepted:
                        session.remove_active_task(task_id, payload.get("attempt_id"))
                        logger.error(
                            f"[TASK_ERROR] Worker {worker_id} gagal mengeksekusi task {task_id}: {payload.get('error')}"
                        )

                elif msg_type in (MessageType.SEARCH_RESULT, MessageType.SEARCH_ERROR):
                    payload = msg.get("payload", {})
                    if msg.get("worker_id") != worker_id:
                        logger.warning(
                            f"Pesan {msg_type} mengaku berasal dari Worker lain; diabaikan."
                        )
                        continue
                    callback = (
                        self.on_search_result_callback
                        if msg_type == MessageType.SEARCH_RESULT
                        else self.on_search_error_callback
                    )
                    if callback:
                        try:
                            callback(worker_id, payload)
                        except Exception as cb_err:
                            logger.error(f"Error pada callback {msg_type}: {cb_err}")

                elif msg_type == MessageType.STATUS_RESPONSE:
                    logger.debug(f"Menerima STATUS_RESPONSE dari {worker_id}: {msg.get('payload')}")

                elif msg_type == MessageType.ERROR:
                    logger.error(f"Worker {worker_id} melaporkan ERROR: {msg.get('payload')}")

                else:
                    logger.warning(f"Tipe pesan tidak dikenali dari {worker_id}: {msg_type}")

        except ConnectionClosedError:
            if worker_id:
                logger.warning(f"Koneksi Worker {worker_id} terputus (Socket Closed).")
        except ProtocolError as err:
            logger.error(f"Kesalahan protokol dari {client_addr}: {err}")
        except Exception as err:
            logger.error(f"Error tidak terduga pada sesi {worker_id or client_addr}: {err}")
        finally:
            if worker_id and session:
                self.mark_worker_offline(worker_id, expected_session=session)

    def mark_worker_offline(
        self,
        worker_id: str,
        expected_session: Optional[WorkerSession] = None,
        expected_generation_id: Optional[str] = None,
    ) -> bool:
        """Menandai worker menjadi status OFFLINE dan memanggil callback."""
        with self.workers_lock:
            session = self.workers.get(worker_id)
            if (
                not session
                or (expected_session is not None and session is not expected_session)
                or (
                    expected_generation_id is not None
                    and session.generation_id != expected_generation_id
                )
                or session.status == WorkerStatus.OFFLINE
            ):
                return False
            session.status = WorkerStatus.OFFLINE

        return self._notify_worker_offline(worker_id, session.generation_id)

    def _notify_worker_offline(self, worker_id: str, generation_id: str) -> bool:
        if self.on_worker_offline_callback:
            try:
                self.on_worker_offline_callback(worker_id, generation_id)
            except Exception as err:
                logger.error(f"Error pada callback on_worker_offline: {err}")
        return True

    def _is_current_session(
        self,
        worker_id: str,
        expected_session: WorkerSession,
    ) -> bool:
        with self.workers_lock:
            return (
                self.workers.get(worker_id) is expected_session
                and expected_session.status == WorkerStatus.ONLINE
            )

    @staticmethod
    def _has_valid_task_identity(
        worker_id: str,
        message: Dict[str, Any],
        session: WorkerSession,
    ) -> bool:
        payload = message.get("payload", {})
        if message.get("worker_id") != worker_id:
            logger.warning(
                f"Pesan task dari koneksi '{worker_id}' mengaku berasal dari "
                f"'{message.get('worker_id')}'; diabaikan."
            )
            return False
        if payload.get("worker_id") not in (None, worker_id):
            logger.warning(
                f"Payload task dari Worker '{worker_id}' mengaku berasal dari "
                f"'{payload.get('worker_id')}'; diabaikan."
            )
            return False
        if payload.get("generation_id") != session.generation_id:
            logger.warning(
                f"Pesan task dari Worker '{worker_id}' memiliki generation payload "
                "yang tidak cocok; diabaikan."
            )
            return False
        if not isinstance(payload.get("task_id"), str) or not payload["task_id"]:
            logger.warning(f"Pesan task dari Worker '{worker_id}' tanpa task_id diabaikan.")
            return False
        if not isinstance(payload.get("attempt_id"), str) or not payload["attempt_id"]:
            logger.warning(
                f"Pesan task dari Worker '{worker_id}' tanpa attempt_id diabaikan."
            )
            return False
        return True

    def mark_worker_has_index(
        self,
        worker_id: str,
        generation_id: Optional[str],
    ) -> bool:
        """Mark index availability only for the session that completed the task."""
        with self.workers_lock:
            session = self.workers.get(worker_id)
            if (
                not session
                or session.status == WorkerStatus.OFFLINE
                or session.generation_id != generation_id
            ):
                return False
            session.has_index = True
            return True

    def send_to_worker(
        self,
        worker_id: str,
        message: Dict[str, Any],
        expected_generation_id: Optional[str] = None,
    ) -> bool:
        """Mengirimkan pesan ke Worker tertentu secara thread-safe."""
        with self.workers_lock:
            session = self.workers.get(worker_id)
            if not session or session.status != WorkerStatus.ONLINE:
                logger.warning(f"Gagal mengirim pesan: Worker '{worker_id}' tidak ONLINE.")
                return False
            if (
                expected_generation_id is not None
                and session.generation_id != expected_generation_id
            ):
                logger.warning(
                    f"Gagal mengirim pesan: generation Worker '{worker_id}' sudah berubah."
                )
                return False

            # Jika mengirim INDEX_TASK, catat ke active_tasks
            if message.get("type") == MessageType.INDEX_TASK:
                payload = message.get("payload", {})
                if payload.get("generation_id") != session.generation_id:
                    logger.warning(
                        f"Gagal mengirim INDEX_TASK ke generation Worker '{worker_id}' "
                        "yang tidak cocok."
                    )
                    return False
                if not isinstance(payload.get("attempt_id"), str) or not payload["attempt_id"]:
                    logger.warning(
                        f"Gagal mengirim INDEX_TASK ke Worker '{worker_id}' tanpa attempt ID."
                    )
                    return False
                task_id = payload.get("task_id")
                if task_id:
                    session.add_active_task(task_id, payload.get("attempt_id"))

            sent = session.send_message(message)
            if not sent and message.get("type") == MessageType.INDEX_TASK:
                task_id = message.get("payload", {}).get("task_id")
                if task_id:
                    session.remove_active_task(
                        task_id,
                        message.get("payload", {}).get("attempt_id"),
                    )
            return sent

    def cancel_task(
        self,
        worker_id: str,
        task_id: str,
        attempt_id: str,
        generation_id: str,
    ) -> bool:
        """Cancel a timed-out attempt without affecting a replacement assignment."""
        with self.workers_lock:
            session = self.workers.get(worker_id)
            if not session or session.generation_id != generation_id:
                return False

            sent = False
            if session.status != WorkerStatus.OFFLINE:
                cancel_message = MessageFactory.create_task_cancel(
                    task_id=task_id,
                    attempt_id=attempt_id,
                    generation_id=generation_id,
                )
                sent = session.send_message(cancel_message)
            session.remove_active_task(task_id, attempt_id)
            return sent

    def get_all_workers(self) -> Dict[str, Dict[str, Any]]:
        """Mengembalikan data snapshot status seluruh worker untuk monitoring CLI dan Load Balancer."""
        with self.workers_lock:
            snapshot = {}
            for w_id, session in self.workers.items():
                with session.lock:
                    active_tasks = list(session.active_tasks)
                snapshot[w_id] = {
                    "worker_id": session.worker_id,
                    "generation_id": session.generation_id,
                    "address": f"{session.address[0]}:{session.address[1]}",
                    "status": session.status,
                    "has_index": session.has_index,
                    "specs": session.specs,
                    "metrics": session.latest_metrics,
                    "last_heartbeat_time": session.last_heartbeat_time,
                    "connected_at": session.connected_at,
                    "active_tasks": active_tasks,
                    "active_tasks_count": len(active_tasks),
                }
            return snapshot

    def get_online_workers_count(self) -> int:
        """Menghitung jumlah worker yang berstatus ONLINE."""
        with self.workers_lock:
            return sum(1 for w in self.workers.values() if w.status == WorkerStatus.ONLINE)

    def stop_server(self):
        """Menghentikan TCP server dan membersihkan semua koneksi."""
        self.is_running = False
        if self.server_socket:
            try:
                self.server_socket.close()
            except OSError:
                pass
        with self.workers_lock:
            for session in self.workers.values():
                session.close()
        logger.info("Master TCP Server telah dihentikan.")

"""Modul framing dan enkapsulasi protokol jaringan TCP.

Tanggung Jawab:
- Mencegah TCP stream fragmentation dan sticky packets.
- Menggunakan 4-byte length-prefix framing (Big-Endian).
- Melakukan serialisasi dan deserialisasi payload JSON (UTF-8).
- Menangani penerimaan data parsial (partial receive) dan pesan berukuran besar.
"""

import json
import socket
import struct
from typing import Any, Dict

from shared.constants import HEADER_SIZE
from shared.exceptions import ConnectionClosedError, ProtocolError


class NetworkProtocol:
    """Helper untuk encode, decode, kirim, dan terima pesan TCP ber-framing."""

    @staticmethod
    def pack_message(data: Dict[str, Any]) -> bytes:
        """Mengemas dictionary menjadi byte payload dengan 4-byte length prefix.

        Format:
        [ 4-Byte Payload Length (Big-Endian) ] [ JSON UTF-8 Encoded Bytes ]
        """
        try:
            payload_bytes = json.dumps(data, ensure_ascii=False).encode("utf-8")
        except (TypeError, ValueError) as err:
            raise ProtocolError(f"Gagal melakukan serialisasi JSON: {err}")

        payload_length = len(payload_bytes)
        header = struct.pack(">I", payload_length)
        return header + payload_bytes

    @classmethod
    def send_message(cls, sock: socket.socket, data: Dict[str, Any]) -> None:
        """Mengemas data dan mengirimkannya seluruhnya melalui socket."""
        packed = cls.pack_message(data)
        try:
            sock.sendall(packed)
        except (socket.error, OSError) as err:
            raise ConnectionClosedError(f"Gagal mengirim pesan melalui socket: {err}")

    @staticmethod
    def read_exact(sock: socket.socket, num_bytes: int) -> bytes:
        """Membaca tepat sejumlah byte dari socket secara bertahap (handle partial receive)."""
        buffer = bytearray()
        while len(buffer) < num_bytes:
            try:
                packet = sock.recv(num_bytes - len(buffer))
            except socket.timeout:
                raise ConnectionClosedError("Batas waktu penerimaan data socket tercapai (timeout).")
            except (socket.error, OSError) as err:
                raise ConnectionClosedError(f"Koneksi terputus saat membaca data: {err}")

            if not packet:
                raise ConnectionClosedError("Koneksi socket ditutup oleh remote peer.")
            buffer.extend(packet)
        return bytes(buffer)

    @classmethod
    def unpack_message(cls, sock: socket.socket) -> Dict[str, Any]:
        """Membaca 1 frame pesan lengkap dari socket."""
        # 1. Baca header 4-byte untuk mengetahui panjang payload
        header_bytes = cls.read_exact(sock, HEADER_SIZE)
        payload_length = struct.unpack(">I", header_bytes)[0]

        # 2. Baca seluruh payload sesuai panjang yang tertera di header
        payload_bytes = cls.read_exact(sock, payload_length)

        # 3. Decode JSON payload
        try:
            return json.loads(payload_bytes.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as err:
            raise ProtocolError(f"Gagal melakukan decode payload JSON: {err}")

"""Unit test untuk modul NetworkProtocol dan MessageFactory."""

import json
import socket
import struct
import threading
import unittest

from shared.constants import HEADER_SIZE, MessageType
from shared.exceptions import ConnectionClosedError, ProtocolError
from shared.message import MessageFactory
from shared.protocol import NetworkProtocol


class TestProtocolAndMessage(unittest.TestCase):
    """Pengujian framing TCP, handling pesan besar, dan validasi format pesan."""

    def test_pack_message_format(self):
        """Memverifikasi bahwa pack_message menghasilkan 4-byte header diikuti payload JSON."""
        sample_data = {
            "type": MessageType.REGISTER,
            "worker_id": "WORKER_TEST",
            "payload": {"cores": 4},
        }
        packed = NetworkProtocol.pack_message(sample_data)

        self.assertGreater(len(packed), HEADER_SIZE)

        header = packed[:HEADER_SIZE]
        payload_len = struct.unpack(">I", header)[0]
        payload_bytes = packed[HEADER_SIZE:]

        self.assertEqual(len(payload_bytes), payload_len)

        decoded = json.loads(payload_bytes.decode("utf-8"))
        self.assertEqual(decoded["type"], MessageType.REGISTER)
        self.assertEqual(decoded["worker_id"], "WORKER_TEST")

    def test_send_and_unpack_large_message_threaded(self):
        """Menguji transmisi pesan berukuran besar (> 500 KB) dengan pengirim di thread terpisah."""
        server_sock, client_sock = socket.socketpair()

        try:
            large_text = "Distributed computing with Python socket " * 15000
            large_msg = MessageFactory.create_message(
                msg_type="LARGE_TEST",
                worker_id="WORKER_LARGE",
                payload={"data": large_text},
            )

            # Kirim pada thread terpisah agar sendall tidak deadlock saat buffer TCP penuh
            sender_thread = threading.Thread(
                target=NetworkProtocol.send_message,
                args=(client_sock, large_msg),
            )
            sender_thread.start()

            received = NetworkProtocol.unpack_message(server_sock)
            sender_thread.join()

            self.assertEqual(received["type"], "LARGE_TEST")
            self.assertEqual(received["worker_id"], "WORKER_LARGE")
            self.assertEqual(len(received["payload"]["data"]), len(large_text))
        finally:
            server_sock.close()
            client_sock.close()

    def test_partial_receive_handling(self):
        """Menguji bahwa NetworkProtocol.read_exact dapat membaca byte yang dikirim bertahap."""
        server_sock, client_sock = socket.socketpair()

        try:
            sample_msg = MessageFactory.create_register(
                worker_id="WORKER_PARTIAL",
                specs={"cores": 8},
            )
            packed = NetworkProtocol.pack_message(sample_msg)

            # Kirim potongan pertama (separuh byte)
            mid = len(packed) // 2
            client_sock.sendall(packed[:mid])

            # Kirim potongan kedua sisanya
            client_sock.sendall(packed[mid:])

            received = NetworkProtocol.unpack_message(server_sock)
            self.assertEqual(received["type"], MessageType.REGISTER)
            self.assertEqual(received["worker_id"], "WORKER_PARTIAL")
        finally:
            server_sock.close()
            client_sock.close()

    def test_connection_closed_raises_error(self):
        """Memverifikasi bahwa penutupan socket tak terduga memunculkan ConnectionClosedError."""
        server_sock, client_sock = socket.socketpair()
        client_sock.close()

        with self.assertRaises(ConnectionClosedError):
            NetworkProtocol.unpack_message(server_sock)

        server_sock.close()


if __name__ == "__main__":
    unittest.main()

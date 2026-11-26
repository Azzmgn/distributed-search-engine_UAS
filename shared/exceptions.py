"""Definisi Custom Exceptions untuk sistem terdistribusi."""

class DistributedSearchEngineException(Exception):
    """Base exception untuk seluruh error sistem."""
    pass

class NetworkError(DistributedSearchEngineException):
    """Terjadi kesalahan saat pengiriman atau penerimaan data melalui socket."""
    pass

class ProtocolError(DistributedSearchEngineException):
    """Format frame atau serialisasi pesan tidak sesuai spesifikasi protokol."""
    pass

class ConnectionClosedError(NetworkError):
    """Koneksi TCP ditutup oleh remote peer secara tiba-tiba atau normal."""
    pass

class WorkerTimeoutError(DistributedSearchEngineException):
    """Worker tidak merespons dalam batas waktu timeout yang ditentukan."""
    pass

class WorkerRegistrationError(DistributedSearchEngineException):
    """Registrasi Worker gagal atau ditolak oleh Master."""
    pass

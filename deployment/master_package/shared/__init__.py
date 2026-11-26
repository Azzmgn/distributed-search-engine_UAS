"""Package Shared: Komponen komunikasi dan utilitas bersama untuk Master dan Worker.

Modul ini bersifat self-contained sehingga dapat dipaketkan secara mandiri ke
dalam paket Master maupun paket Worker tanpa saling bergantung pada runtime.
"""

__all__ = [
    "protocol",
    "message",
    "constants",
    "exceptions",
    "logger",
]

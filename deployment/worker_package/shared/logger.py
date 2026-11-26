"""Konfigurasi logging terstandar untuk terminal Master dan Worker."""

import logging
import sys


def setup_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    """Membuat dan mengonfigurasi logger terstandar dengan format waktu."""
    logger = logging.getLogger(name)
    logger.setLevel(level)

    # Hindari duplikasi handler jika logger dipanggil berulang
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setLevel(level)
        formatter = logging.Formatter(
            fmt="[%(asctime)s] [%(levelname)s] [%(name)s]: %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)

    return logger

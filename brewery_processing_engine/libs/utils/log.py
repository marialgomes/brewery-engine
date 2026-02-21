"""
Logging utilities for the brewery processing engine.

Provides a standardized logger configuration for consistent logging
across all modules.
"""
import logging
from typing import Union


def set_logger(name: str = __name__, log_level: Union[str, int] = 'INFO') -> logging.Logger:
    """
    Create and configure a logger instance.

    Args:
        name: Logger name (typically __name__ of the calling module)
        log_level: Logging level ('DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL')
                  or logging constant (logging.INFO, etc.)

    Returns:
        logging.Logger: Configured logger instance with console handler

    Example:
        >>> logger = set_logger(__name__, 'INFO')
        >>> logger.info('Processing started')
    """
    logger = logging.getLogger(f'brewery.processing.{name}')

    if logger.handlers:
        return logger

    ch = logging.StreamHandler()
    formatter = logging.Formatter(
        '%(asctime)s %(levelname)s %(name)s: %(message)s',
        datefmt='%y/%m/%d %H:%M:%S'
    )
    ch.setFormatter(formatter)

    if isinstance(log_level, str):
        logger.setLevel(logging.getLevelName(log_level))
    else:
        logger.setLevel(log_level)

    logger.addHandler(ch)
    return logger

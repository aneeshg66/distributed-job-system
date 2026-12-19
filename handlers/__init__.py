"""Job handlers: the application code that workers run on uploaded files.

Each handler module exposes:
    run(payload: bytes) -> dict      process one file
    split(payload) -> list[bytes]    break a file into independent units
    join(units) -> bytes             rebuild a file from units
    REFINE_UNITS: bool               whether a unit can be shrunk byte by byte

split/join let the minimizer delete parts of a crashing file while keeping it
well formed. logs, archive and telemetry contain realistic, deliberately
unguarded bugs; images is unmodified idiomatic Pillow code with a real
memory blow-up in the library's defaults.
"""
import importlib

REGISTRY = {
    "logs.parse": "handlers.logs",
    "archive.scan": "handlers.archive",
    "telemetry.decode": "handlers.telemetry",
    "images.thumbnail": "handlers.images",
}


def load(name: str):
    try:
        return importlib.import_module(REGISTRY[name])
    except KeyError:
        raise ValueError(f"unknown handler: {name}") from None

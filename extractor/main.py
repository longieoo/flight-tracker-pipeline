"""Backward-compatible CLI entrypoint delegating to flight_extractor."""

import sys

from flight_extractor import cli_main

if __name__ == "__main__":
    task = sys.argv[1] if len(sys.argv) > 1 else "states"
    cli_main([task])

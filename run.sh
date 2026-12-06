#!/bin/bash

set -e

if [ "$#" -ge 1 ]; then
    python3 -m src.main < "$1"
else
    python3 -m src.main
fi
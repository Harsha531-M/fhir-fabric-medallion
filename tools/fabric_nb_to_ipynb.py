"""
Convert Fabric Git-format notebooks (workspace/*.Notebook/notebook-content.py) into .ipynb
files for manual import (Fabric > Import notebook) or viewing on GitHub.

    python tools/fabric_nb_to_ipynb.py            # writes notebooks_ipynb/<NAME>.ipynb
"""
import glob
import json
import os
import re

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
MARKER = re.compile(r"^# (MARKDOWN|CELL|PARAMETERS CELL|METADATA) \*+\s*$")


def convert(path: str) -> dict:
    lines = open(path, encoding="utf-8").read().splitlines()
    cells, kind, buf = [], None, []

    def flush():
        if kind in ("MARKDOWN", "CELL", "PARAMETERS CELL"):
            body = "\n".join(buf).strip("\n")
            if kind == "MARKDOWN":
                body = "\n".join(re.sub(r"^# ?", "", ln) for ln in body.splitlines())
                cells.append({"cell_type": "markdown", "metadata": {}, "source": body.splitlines(True)})
            else:
                meta = {"tags": ["parameters"]} if kind == "PARAMETERS CELL" else {}
                cells.append({"cell_type": "code", "metadata": meta, "execution_count": None,
                              "outputs": [], "source": body.splitlines(True)})

    for ln in lines[1:]:  # skip "# Fabric notebook source"
        m = MARKER.match(ln)
        if m:
            flush()
            kind, buf = m.group(1), []
        else:
            buf.append(ln)
    flush()
    return {
        "cells": cells,
        "metadata": {"kernel_info": {"name": "synapse_pyspark"},
                     "kernelspec": {"name": "synapse_pyspark", "display_name": "Synapse PySpark"},
                     "language_info": {"name": "python"}},
        "nbformat": 4, "nbformat_minor": 5,
    }


if __name__ == "__main__":
    out_dir = os.path.join(ROOT, "notebooks_ipynb")
    os.makedirs(out_dir, exist_ok=True)
    for nb in sorted(glob.glob(os.path.join(ROOT, "workspace", "*.Notebook", "notebook-content.py"))):
        name = os.path.basename(os.path.dirname(nb)).replace(".Notebook", "")
        with open(os.path.join(out_dir, f"{name}.ipynb"), "w", encoding="utf-8") as fh:
            json.dump(convert(nb), fh, indent=1)
        print("wrote", name)

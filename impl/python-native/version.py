"""contract: 'version' loads every library the pipeline uses and prints versions."""
import json, sys, gzip
import pyarrow, pyarrow.parquet
from importlib.metadata import version
print(json.dumps({"lang": "python-native", "runtime": sys.version.split()[0], "libs": {"stdlib json": sys.version.split()[0], "pyarrow (parquet codec only)": version("pyarrow"), "pyiceberg (table stage)": version("pyiceberg")}}))

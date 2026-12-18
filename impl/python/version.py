"""contract: 'version' loads every library the pipeline uses and prints versions (startup benchmark target)."""
import json, sys
import numpy, polars, pyarrow, simdjson, scipy, sklearn.linear_model, sklearn.cluster, sklearn.preprocessing, sklearn.metrics, threadpoolctl
import pyiceberg.catalog.sql
from importlib.metadata import version
print(json.dumps({"lang": "python", "runtime": sys.version.split()[0], "libs": {k: version(k) for k in ["polars", "pyarrow", "pysimdjson", "numpy", "scipy", "scikit-learn", "pyiceberg"]}}))

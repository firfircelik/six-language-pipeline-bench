"""Frozen k-means initial centers (standardized space): rows i*m//5 + m//10 of the standardized repo matrix, i=0..4.
Computed once from the canonical gold; the result file is part of the frozen inputs (data/canonical/aux/kmeans_init.csv)."""
import sys, os, numpy as np, polars as pl
gold, out = sys.argv[1], sys.argv[2]
ra = pl.read_parquet(os.path.join(gold, "repo_activity.parquet")).filter(pl.col("total") >= 20)
X = np.log1p(ra.select(["push", "pr", "issues", "comment", "watch", "fork"]).to_numpy().astype(float))
Z = (X - X.mean(0)) / X.std(0)  # population std
m = len(Z)
init = Z[[i * m // 5 + m // 10 for i in range(5)]]
os.makedirs(os.path.dirname(out), exist_ok=True)
np.savetxt(out, init, delimiter=",", fmt="%.17g")
print(m, "repos;", out)

# -*- coding: utf-8 -*-
"""
Test lancé par GitHub Actions (et lançable sur le PC) : fabrique un petit lac Parquet partitionné par saison,
au même format que donnees/lac/2_propre/activations, puis vérifie que pandas, PyArrow et Polars
trouvent exactement les mêmes comptes par saison et fédération, et la même part de filles.
Aucune donnée réelle n'est nécessaire : l'échantillon est tiré au hasard avec une graine fixe.
  python outils/ci/verifier_echantillon.py
"""
import sys
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

rng = np.random.default_rng(42)
N = 200_000
ech = pd.DataFrame({
    "saison": rng.choice(["2022-2023", "2023-2024", "2024-2025"], N),
    "code_fede": rng.choice(["111", "115", "123", "136", None], N, p=[0.4, 0.2, 0.2, 0.15, 0.05]),
    "sexe": rng.choice(["F", "M"], N, p=[0.39, 0.61]),
    "age": rng.integers(6, 31, N),
})

with tempfile.TemporaryDirectory() as d:
    lac = Path(d) / "activations"
    ds.write_dataset(pa.Table.from_pandas(ech, preserve_index=False), lac, format="parquet",
                     partitioning=ds.partitioning(pa.schema([("saison", pa.string())]), flavor="hive"))

    # pandas (lecture confiée à PyArrow)
    a = pd.read_parquet(lac)
    a["saison"] = a.saison.astype(str)
    p_pd = a.groupby(["saison", "code_fede"], dropna=False).size().rename("n").reset_index()
    filles_pd = round(100 * a.sexe.eq("F").mean(), 3)

    # PyArrow seul
    t = ds.dataset(lac, partitioning="hive").to_table()
    t = t.set_column(t.schema.get_field_index("saison"), "saison", t.column("saison").cast(pa.string()))
    p_pa = t.group_by(["saison", "code_fede"]).aggregate([("sexe", "count", pc.CountOptions(mode="all"))]).to_pandas()
    p_pa = p_pa.rename(columns={"sexe_count": "n"})

    # Polars
    import polars as pl
    b = pl.scan_parquet(str(lac / "**" / "*.parquet"), hive_partitioning=True).with_columns(pl.col("saison").cast(pl.Utf8))
    p_pl = b.group_by(["saison", "code_fede"]).len().rename({"len": "n"}).collect().to_pandas()
    filles_pl = round(100 * b.select((pl.col("sexe") == "F").mean()).collect().item(), 3)


def norm(df):
    df = df[["saison", "code_fede", "n"]].copy()
    df["code_fede"] = df.code_fede.fillna("(aucune)").astype(str)
    df["saison"] = df.saison.astype(str)
    return df.sort_values(["saison", "code_fede"]).reset_index(drop=True).astype({"n": "int64"})


ok = norm(p_pd).equals(norm(p_pa)) and norm(p_pd).equals(norm(p_pl)) and filles_pd == filles_pl and int(p_pd.n.sum()) == N
print(f"Lignes : {N} ; groupes : {len(p_pd)} ; part des filles : pandas {filles_pd} %, Polars {filles_pl} %")
print("pandas, PyArrow et Polars : MÊMES CHIFFRES" if ok else "ÉCART entre les outils")
sys.exit(0 if ok else 1)

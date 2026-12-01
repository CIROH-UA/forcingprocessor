"""
Unit tests for boundary inflow tools.
"""

import sqlite3
import numpy as np
import pandas as pd
import geopandas as gpd
import xarray as xr
from shapely.geometry import box

from forcingprocessor.boundary_inflow_tools import extract_boundary_inflow, find_inlets


def make_gpkg(path):
    # one divide covering lon -1..0, lat 0..1; flowpath wb-1 maps to NWM links 10 and 11
    gpd.GeoDataFrame({"divide_id": ["cat-1"]}, geometry=[box(-1, 0, 0, 1)], crs="EPSG:4326").to_file(
        path, layer="divides"
    )
    with sqlite3.connect(path) as conn:
        pd.DataFrame({"id": ["wb-1", "wb-1"], "hf_id": [10.0, 11.0]}).to_sql("network", conn, index=False)
        pd.DataFrame({"id": ["wb-1"], "toid": ["nex-2"]}).to_sql("flowpaths", conn, index=False)


routelink = xr.Dataset(
    {
        # 20 flows in from outside, 21 is unmapped but inside the divide, 22 drains elsewhere
        "link": ("feature_id", [10, 11, 20, 21, 22]),
        "to": ("feature_id", [11, 0, 10, 10, 99]),
        "order": ("feature_id", [3, 3, 9, 1, 2]),
        "lat": ("feature_id", [0.5, 0.5, 0.5, 0.5, 0.5]),
        "lon": ("feature_id", [-0.5, -0.5, 1.5, -0.5, 1.5]),
    }
)


def test_find_inlets_keeps_only_outside_links(tmp_path):
    gpkg = tmp_path / "vpu.gpkg"
    make_gpkg(gpkg)
    inlets = find_inlets(str(gpkg), routelink)
    assert inlets["nwm_link"].tolist() == [20]
    assert inlets.loc[0, "wb_id"] == "wb-1"
    assert inlets.loc[0, "nex_id"] == "nex-2"


def test_extract_boundary_inflow_sums_per_nexus(tmp_path):
    files = []
    for h, base in enumerate([100.0, 200.0]):
        ds = xr.Dataset(
            {"streamflow": ("feature_id", [base, base + 1, 5.0])},
            coords={"feature_id": [20, 30, 40], "time": [np.datetime64(f"2026-11-24T1{h + 2}:00")]},
        )
        f = tmp_path / f"chrt_{h}.nc"
        ds.to_netcdf(f, engine="h5netcdf")
        files.append(str(f))
    inlets = pd.DataFrame({"nwm_link": [20, 30, 50], "wb_id": "wb-1", "nex_id": ["nex-2", "nex-2", "nex-3"], "order": 9})
    out = extract_boundary_inflow(files, inlets)
    nex2 = out[out["nex_id"] == "nex-2"]["q"].tolist()
    assert nex2 == [201.0, 401.0]
    # link missing from CHRTOUT contributes zero instead of NaN
    assert out[out["nex_id"] == "nex-3"]["q"].tolist() == [0.0, 0.0]


def test_extract_boundary_inflow_keeps_vpu(tmp_path):
    ds = xr.Dataset(
        {"streamflow": ("feature_id", [1.0, 2.0])},
        coords={"feature_id": [20, 30], "time": [np.datetime64("2026-11-24T12:00")]},
    )
    f = tmp_path / "chrt.nc"
    ds.to_netcdf(f, engine="h5netcdf")
    inlets = pd.DataFrame({"nwm_link": [20, 30], "wb_id": "wb-1", "nex_id": ["nex-2", "nex-9"], "order": 9, "vpu": ["08", "07"]})
    out = extract_boundary_inflow([str(f)], inlets)
    assert dict(zip(out["vpu"], out["q"])) == {"08": 1.0, "07": 2.0}

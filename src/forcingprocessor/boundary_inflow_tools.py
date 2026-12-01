"""
Tools to find NWM links that flow into a VPU from outside it (another VPU or Canada) and
extract their NWM streamflow as boundary inflow for t-route.
"""

import sqlite3
from pathlib import Path

import fsspec
import geopandas as gpd
import numpy as np
import pandas as pd
import xarray as xr

INLET_COLUMNS = ["nwm_link", "wb_id", "nex_id", "order"]


def _open(path: str):
    # public NWM buckets need anonymous access
    opts = {"anon": True} if str(path).startswith("s3://") else {}
    return fsspec.open(str(path), "rb", **opts)


def find_inlets(gpkg_path: str, routelink_ds: xr.Dataset) -> pd.DataFrame:
    """
    Find NWM links outside a VPU geopackage that drain into one of its flowpaths.

    Parameters:
    - gpkg_path: path to a NextGen VPU geopackage
    - routelink_ds: NWM RouteLink (xr.Dataset) with link, to, order, lat, lon

    Returns:
    - inlets: DataFrame with columns nwm_link, wb_id, nex_id, order
    """
    with sqlite3.connect(gpkg_path) as conn:
        net = pd.read_sql(
            "select distinct id as wb_id, hf_id from network "
            "where hf_id is not null and id like 'wb-%'",
            conn,
        )
        fps = pd.read_sql("select id as wb_id, toid as nex_id from flowpaths", conn)
    net["hf_id"] = net["hf_id"].astype("int64")
    net = net.drop_duplicates("hf_id")
    mine = set(net["hf_id"])

    rl = routelink_ds[["link", "to", "order", "lat", "lon"]].to_dataframe()
    cand = rl[rl["to"].isin(mine) & ~rl["link"].isin(mine)]
    if cand.empty:
        return pd.DataFrame(columns=INLET_COLUMNS)

    # NWM links missing from the crosswalk but inside the VPU are already covered by local divides
    divides = gpd.read_file(gpkg_path, layer="divides", columns=["divide_id"])
    pts = gpd.GeoDataFrame(
        cand,
        geometry=gpd.points_from_xy(cand["lon"], cand["lat"]),
        crs="EPSG:4326",
    ).to_crs(divides.crs)
    inside = gpd.sjoin(pts, divides, how="inner", predicate="within").index
    cand = cand.drop(index=inside.unique())

    inlets = cand.merge(net, left_on="to", right_on="hf_id").merge(fps, on="wb_id")
    inlets = inlets.rename(columns={"link": "nwm_link"})[INLET_COLUMNS]
    return inlets.sort_values("order", ascending=False).reset_index(drop=True)


def extract_boundary_inflow(chrtout_files: list, inlets: pd.DataFrame) -> pd.DataFrame:
    """
    Extract NWM streamflow at inlet links and sum it per receiving nexus.

    Parameters:
    - chrtout_files: NWM CHRTOUT files (local paths, s3:// or https:// urls)
    - inlets: DataFrame from find_inlets, optionally with a vpu column

    Returns:
    - inflow: DataFrame with columns time, nex_id, q (m3/s), plus vpu if given
    """
    keys = ["time", "nex_id"] + (["vpu"] if "vpu" in inlets else [])
    links = inlets["nwm_link"].to_numpy(dtype="int64")
    rows = []
    for f in chrtout_files:
        with _open(f) as fh:
            with xr.open_dataset(fh, engine="h5netcdf") as ds:
                q = ds["streamflow"].reindex(feature_id=links).values
                t = pd.Timestamp(ds["time"].values[0])
        rows.append(inlets[keys[1:]].assign(time=t, q=q))
    inflow = pd.concat(rows, ignore_index=True)
    inflow["q"] = np.nan_to_num(inflow["q"].astype(float), nan=0.0)
    return inflow.groupby(keys, as_index=False)["q"].sum()[keys + ["q"]]


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="NWM boundary inflow for VPU inlets")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_in = sub.add_parser("inlets", help="Build the inlet map for VPU geopackages")
    p_in.add_argument("--gpkg", required=True, nargs="+", help="nextgen_VPU_XX.gpkg files")
    p_in.add_argument("--routelink", required=True)
    p_in.add_argument("--out", required=True)

    p_ex = sub.add_parser("extract", help="Extract boundary inflow for one cycle")
    p_ex.add_argument("--inlets", required=True)
    p_ex.add_argument("--filenamelist", required=True, help="CHRTOUT urls, one per line")
    p_ex.add_argument("--out_dir", required=True, help="Writes boundary_inflow_VPU_XX.csv per VPU")

    args = parser.parse_args()
    if args.cmd == "inlets":
        with _open(args.routelink) as fh:
            with xr.open_dataset(fh, engine="h5netcdf") as rl:
                rl = rl.load()
        out = pd.concat(
            [
                find_inlets(g, rl).assign(vpu=Path(g).stem.split("VPU_")[-1])
                for g in args.gpkg
            ],
            ignore_index=True,
        )
        out.to_csv(args.out, index=False)
        print(f"Wrote {len(out)} inlets to {args.out}")
    else:
        files = [l.strip() for l in Path(args.filenamelist).read_text().splitlines() if l.strip()]
        inlets = pd.read_csv(args.inlets, dtype={"vpu": str})
        out = extract_boundary_inflow(files, inlets)
        Path(args.out_dir).mkdir(parents=True, exist_ok=True)
        for vpu, grp in out.groupby("vpu"):
            path = Path(args.out_dir, f"boundary_inflow_VPU_{vpu}.csv")
            grp.drop(columns="vpu").to_csv(path, index=False)
            print(f"Wrote {len(grp)} rows to {path}")

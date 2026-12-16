import os
from pathlib import Path
from datetime import datetime, timedelta, timezone
from forcingprocessor.processor import prep_ngen_data
from forcingprocessor.nwm_filenames_generator import generate_nwmfiles
import pytest
import re
from unittest.mock import patch
import pandas as pd

HF_VERSION = "v2.2"
date = datetime.now(timezone.utc)
date = date.strftime("%Y%m%d")
hourminute = "0000"
TODAY_START = date + hourminute
yesterday = datetime.now(timezone.utc) - timedelta(hours=24)
yesterday = yesterday.strftime("%Y%m%d")
test_dir = Path(__file__).parent
data_dir = (test_dir / "data").resolve()
forcings_dir = (data_dir / "forcings").resolve()
pwd = Path.cwd()
if os.path.exists(data_dir):
    os.system(f"rm -rf {data_dir}")
os.system(f"mkdir {data_dir}")
filenamelist = str((pwd / "filenamelist.txt").resolve())
retro_filenamelist = str((pwd / "retro_filenamelist.txt").resolve())
weights_name = "nextgen_VPU_09_weights.json"
assert_file = (data_dir / f"forcings/VPU_09_forcings.nc").resolve()

conf = {
    "forcing": {
        "nwm_file": filenamelist,
        "gpkg_file": str(f"{data_dir}/{weights_name}"),
    },
    "storage": {
        "storage_type": "local",
        "output_path": str(data_dir),
        "output_file_type": ["netcdf"],
    },
    "run": {"verbose": False, "collect_stats": False, "nprocs": 1},
}

nwmurl_conf = {
    "forcing_type": "operational_archive",
    "start_date": "",
    "end_date": "",
    "runinput": 1,
    "varinput": 5,
    "geoinput": 1,
    "meminput": 0,
    "urlbaseinput": 7,
    "fcst_cycle": [0],
    "lead_time": [1],
}

nwmurl_conf_retro = {
    "forcing_type": "retrospective",
    "start_date": "201801010000",
    "end_date": "201801010000",
    "urlbaseinput": 1,
    "selected_object_type": [1],
    "selected_var_types": [6],
    "write_to_file": True,
}


@pytest.fixture
def clean_dir(autouse=True):
    if os.path.exists(forcings_dir):
        os.system(f"rm -rf {str(forcings_dir)}")


def test_nomads_prod(download_weight_file, clean_forcings_metadata_dirs):
    nwmurl_conf["start_date"] = TODAY_START
    nwmurl_conf["end_date"] = TODAY_START
    nwmurl_conf["urlbaseinput"] = 1
    generate_nwmfiles(nwmurl_conf)
    conf["run"]["collect_stats"] = True  # test metadata generation once
    prep_ngen_data(conf)
    conf["run"]["collect_stats"] = False
    assert_file = (
        data_dir / f"forcings/ngen.t00z.short_range.forcing.f001_f001.VPU_09.nc"
    ).resolve()
    assert assert_file.exists()
    os.remove(assert_file)


# def test_nomads_post_processed(download_weight_file,clean_forcings_metadata_dirs):
#     assert False, f'test_nomads_post_processed() is BROKEN - https://github.com/CIROH-UA/nwmurl/issues/62'
#     nwmurl_conf['start_date'] = "202408240000"
#     nwmurl_conf['end_date']   = "202408241700"
#     nwmurl_conf["urlbaseinput"] = 2
#     generate_nwmfiles(nwmurl_conf)
#     prep_ngen_data(conf)
#     assert assert_file.exists()
#     os.remove(assert_file)


def test_nwm_google_apis(download_weight_file, clean_forcings_metadata_dirs):
    nwmurl_conf["start_date"] = TODAY_START
    nwmurl_conf["end_date"] = TODAY_START
    nwmurl_conf["urlbaseinput"] = 3
    generate_nwmfiles(nwmurl_conf)
    prep_ngen_data(conf)
    assert_file = (
        data_dir / f"forcings/ngen.t00z.short_range.forcing.f001_f001.VPU_09.nc"
    ).resolve()
    assert assert_file.exists()
    os.remove(assert_file)


def test_google_cloud_storage(download_weight_file, clean_forcings_metadata_dirs):
    nwmurl_conf["start_date"] = "202407100100"
    nwmurl_conf["end_date"] = "202407100100"
    nwmurl_conf["urlbaseinput"] = 4
    generate_nwmfiles(nwmurl_conf)
    prep_ngen_data(conf)
    assert_file = (
        data_dir / f"forcings/ngen.t00z.short_range.forcing.f001_f001.VPU_09.nc"
    ).resolve()
    assert assert_file.exists()
    os.remove(assert_file)


def test_gs(download_weight_file, clean_forcings_metadata_dirs):
    nwmurl_conf["start_date"] = TODAY_START
    nwmurl_conf["end_date"] = TODAY_START
    nwmurl_conf["urlbaseinput"] = 5
    generate_nwmfiles(nwmurl_conf)
    assert_file = (
        data_dir / f"forcings/ngen.t00z.short_range.forcing.f001_f001.VPU_09.nc"
    ).resolve()
    prep_ngen_data(conf)
    assert assert_file.exists()
    os.remove(assert_file)


def test_gcs(download_weight_file, clean_forcings_metadata_dirs):
    nwmurl_conf["start_date"] = "202407100100"
    nwmurl_conf["end_date"] = "202407100100"
    nwmurl_conf["urlbaseinput"] = 6
    generate_nwmfiles(nwmurl_conf)
    prep_ngen_data(conf)
    assert_file = (
        data_dir / f"forcings/ngen.t00z.short_range.forcing.f001_f001.VPU_09.nc"
    ).resolve()
    assert assert_file.exists()
    os.remove(assert_file)


def test_noaa_nwm_pds_https(download_weight_file, clean_forcings_metadata_dirs):
    nwmurl_conf["start_date"] = TODAY_START
    nwmurl_conf["end_date"] = TODAY_START
    nwmurl_conf["urlbaseinput"] = 7
    generate_nwmfiles(nwmurl_conf)
    prep_ngen_data(conf)
    assert_file = (
        data_dir / f"forcings/ngen.t00z.short_range.forcing.f001_f001.VPU_09.nc"
    ).resolve()
    assert assert_file.exists()
    os.remove(assert_file)


def test_noaa_nwm_pds_https_short_range(
    download_weight_file, clean_forcings_metadata_dirs
):
    nwmurl_conf["start_date"] = TODAY_START
    nwmurl_conf["end_date"] = TODAY_START
    nwmurl_conf["urlbaseinput"] = 7
    nwmurl_conf["runinput"] = 1
    generate_nwmfiles(nwmurl_conf)
    prep_ngen_data(conf)
    assert_file = (
        data_dir / f"forcings/ngen.t00z.short_range.forcing.f001_f001.VPU_09.nc"
    ).resolve()
    assert assert_file.exists()
    os.remove(assert_file)


def test_noaa_nwm_pds_https_medium_range(
    download_weight_file, clean_forcings_metadata_dirs
):
    nwmurl_conf["start_date"] = TODAY_START
    nwmurl_conf["end_date"] = TODAY_START
    nwmurl_conf["urlbaseinput"] = 7
    nwmurl_conf["runinput"] = 2
    generate_nwmfiles(nwmurl_conf)
    prep_ngen_data(conf)
    assert_file = (
        data_dir / f"forcings/ngen.t00z.medium_range.forcing.f001_f001.VPU_09.nc"
    ).resolve()
    assert assert_file.exists()
    os.remove(assert_file)


def test_noaa_nwm_pds_https_analysis_assim(
    download_weight_file, clean_forcings_metadata_dirs
):
    nwmurl_conf["start_date"] = TODAY_START
    nwmurl_conf["end_date"] = TODAY_START
    nwmurl_conf["urlbaseinput"] = 7
    nwmurl_conf["runinput"] = 5
    generate_nwmfiles(nwmurl_conf)
    prep_ngen_data(conf)
    assert_file = (
        data_dir / f"forcings/ngen.t00z.analysis_assim.forcing.tm01_tm01.VPU_09.nc"
    ).resolve()
    assert assert_file.exists()
    os.remove(assert_file)


def test_noaa_nwm_pds_https_analysis_assim_extend(
    download_weight_file, clean_forcings_metadata_dirs
):
    nwmurl_conf["start_date"] = yesterday + hourminute
    nwmurl_conf["end_date"] = yesterday + hourminute
    nwmurl_conf["urlbaseinput"] = 7
    nwmurl_conf["runinput"] = 6
    nwmurl_conf["fcst_cycle"] = [16]
    generate_nwmfiles(nwmurl_conf)
    try:
        prep_ngen_data(conf)
    except Exception as e:
        pattern = r"https://noaa-nwm-pds\.s3\.amazonaws\.com/nwm\.\d{8}/forcing_analysis_assim_extend/nwm\.t16z\.analysis_assim_extend\.forcing\.tm01\.conus\.nc does not exist"
        if re.fullmatch(pattern, str(e)):
            pytest.skip(f"Upstream datafile missing: {e}")
        else:
            raise
    assert_file = (
        data_dir
        / f"forcings/ngen.t16z.analysis_assim_extend.forcing.tm01_tm01.VPU_09.nc"
    ).resolve()
    assert assert_file.exists()
    os.remove(assert_file)


def test_noaa_nwm_pds_s3(download_weight_file, clean_forcings_metadata_dirs):
    nwmurl_conf["start_date"] = TODAY_START
    nwmurl_conf["end_date"] = TODAY_START
    nwmurl_conf["runinput"] = 1
    nwmurl_conf["urlbaseinput"] = 8
    nwmurl_conf["fcst_cycle"] = [0]
    generate_nwmfiles(nwmurl_conf)
    prep_ngen_data(conf)
    assert_file = (
        data_dir / f"forcings/ngen.t00z.short_range.forcing.f001_f001.VPU_09.nc"
    ).resolve()
    assert assert_file.exists()
    os.remove(assert_file)


# def test_ciroh_zarr():
#     assert False, "Not implemented"
#     nwmurl_conf['start_date'] = TODAY_START
#     nwmurl_conf['end_date']   = TODAY_START
#     nwmurl_conf["urlbaseinput"] = 9
#     generate_nwmfiles(nwmurl_conf)
#     prep_ngen_data(conf)
#     assert assert_file.exists()
#     os.remove(assert_file)


def test_retro_2_1_https(download_weight_file, clean_forcings_metadata_dirs):
    conf["forcing"]["nwm_file"] = retro_filenamelist
    nwmurl_conf_retro["urlbaseinput"] = 1
    generate_nwmfiles(nwmurl_conf_retro)
    prep_ngen_data(conf)
    assert_file = (data_dir / f"forcings/VPU_09_forcings.nc").resolve()
    assert assert_file.exists()
    os.remove(assert_file)


def test_retro_2_1_s3(download_weight_file, clean_forcings_metadata_dirs):
    conf["forcing"]["nwm_file"] = retro_filenamelist
    nwmurl_conf_retro["urlbaseinput"] = 2
    generate_nwmfiles(nwmurl_conf_retro)
    prep_ngen_data(conf)
    assert_file = (data_dir / f"forcings/VPU_09_forcings.nc").resolve()
    assert assert_file.exists()
    os.remove(assert_file)


# def test_retro_ciroh_zarr():
#     assert False, "Not implemented"
#     conf['forcing']['nwm_file'] = retro_filenamelist
#     nwmurl_conf_retro["urlbaseinput"] = 3
#     generate_nwmfiles(nwmurl_conf_retro)
#     prep_ngen_data(conf)
#     assert assert_file.exists()
#     os.remove(assert_file)


def test_retro_3_0(download_weight_file, clean_forcings_metadata_dirs):
    conf["forcing"]["nwm_file"] = retro_filenamelist
    nwmurl_conf_retro["urlbaseinput"] = 4
    generate_nwmfiles(nwmurl_conf_retro)
    prep_ngen_data(conf)
    assert_file = (data_dir / f"forcings/VPU_09_forcings.nc").resolve()
    assert assert_file.exists()
    os.remove(assert_file)

def test_weights_file_override(
    download_weight_file,
    download_gpkg,
    clean_forcings_metadata_dirs,
):
    """
    Test that weights_file takes precedence over gpkg_file
    when obtaining forcing weights.
    """
    geopackage_name = "vpu-09_subset.gpkg"
    gpkg_file = str(data_dir / geopackage_name)
    weights_file = str(data_dir / weights_name)

    conf["forcing"]["nwm_file"] = retro_filenamelist
    conf["forcing"]["gpkg_file"] = gpkg_file
    conf["forcing"]["weights_file"] = weights_file

    nwmurl_conf_retro["urlbaseinput"] = 4
    generate_nwmfiles(nwmurl_conf_retro)

    try:
        with patch(
            "forcingprocessor.processor.multiprocess_hf2ds",
            wraps=__import__(
                "forcingprocessor.processor",
                fromlist=["multiprocess_hf2ds"],
            ).multiprocess_hf2ds,
        ) as mock_hf2ds:
            prep_ngen_data(conf)

            assert mock_hf2ds.call_count == 1

            weight_inputs = mock_hf2ds.call_args.args[0]

            assert weight_inputs == [weights_file]
            assert gpkg_file not in weight_inputs

        assert_file = (data_dir / "forcings/VPU_09_forcings.nc").resolve()
        assert assert_file.exists()

        os.remove(assert_file)

    finally:
        conf["forcing"].pop("weights_file", None)

def test_plotting(download_gpkg, clean_forcings_metadata_dirs):
    geopackage_name = "vpu-09_subset.gpkg"
    conf["forcing"]["nwm_file"] = retro_filenamelist
    conf["forcing"]["gpkg_file"] = os.path.join(data_dir, geopackage_name)
    conf["plot"] = {}
    conf["plot"]["nts"] = 1
    conf["plot"]["ngen_vars"] = ["TMP_2maboveground"]
    nwmurl_conf_retro["urlbaseinput"] = 4
    generate_nwmfiles(nwmurl_conf_retro)
    prep_ngen_data(conf)
    del conf["plot"]
    GIF = (data_dir / "metadata/GIFs/T2D_2_TMP_2maboveground.gif").resolve()
    assert GIF.exists()
    os.remove(GIF)


def test_s3_output(download_weight_file, clean_forcings_metadata_dirs, clean_s3_test):
    test_bucket = "ciroh-community-ngen-datastream"
    if "plot" in conf.keys():
        conf.pop("plot")
    conf["forcing"]["nwm_file"] = retro_filenamelist
    conf["storage"]["output_path"] = (
        f"s3://{test_bucket}/test/cicd/forcingprocessor/pytest"
    )
    conf["storage"]["output_file_type"] = ["netcdf"]
    nwmurl_conf_retro["urlbaseinput"] = 4
    generate_nwmfiles(nwmurl_conf_retro)
    prep_ngen_data(conf)
    conf["storage"]["output_path"] = str(data_dir)


def test_csv_output_type(download_weight_file, clean_forcings_metadata_dirs):
    nwmurl_conf["start_date"] = TODAY_START
    nwmurl_conf["end_date"] = TODAY_START
    nwmurl_conf["runinput"] = 1
    nwmurl_conf["urlbaseinput"] = 8
    nwmurl_conf["fcst_cycle"] = [0]
    generate_nwmfiles(nwmurl_conf)
    conf["storage"]["output_file_type"] = ["csv"]
    prep_ngen_data(conf)
    assert_file = (data_dir / f"forcings/cat-1496145.csv").resolve()
    assert assert_file.exists()
    os.remove(assert_file)


def test_parquet_output_type(download_weight_file, clean_forcings_metadata_dirs):
    generate_nwmfiles(nwmurl_conf)
    conf["storage"]["output_file_type"] = ["parquet"]
    prep_ngen_data(conf)
    assert_file = (data_dir / f"forcings/cat-1496145.parquet").resolve()
    assert assert_file.exists()
    os.remove(assert_file)


def test_tar_output_type(download_weight_file, clean_forcings_metadata_dirs):
    generate_nwmfiles(nwmurl_conf)
    conf["storage"]["output_file_type"] = ["tar"]
    prep_ngen_data(conf)
    assert_file = (data_dir / f"forcings/VPU_09_forcings.tar.gz").resolve()
    assert assert_file.exists()
    os.remove(assert_file)


def test_netcdf_output_type(download_weight_file, clean_forcings_metadata_dirs):
    generate_nwmfiles(nwmurl_conf)
    conf["storage"]["output_file_type"] = ["netcdf"]
    prep_ngen_data(conf)
    assert_file = (
        data_dir / f"forcings/ngen.t00z.short_range.forcing.f001_f001.VPU_09.nc"
    ).resolve()
    assert assert_file.exists()
    os.remove(assert_file)       

def test_vpu_metadata_output(download_weight_file, clean_forcings_metadata_dirs):
    nwmurl_conf["start_date"] = TODAY_START
    nwmurl_conf["end_date"] = TODAY_START
    nwmurl_conf["urlbaseinput"] = 1
    generate_nwmfiles(nwmurl_conf)
    conf["run"]["collect_stats"] = True
    prep_ngen_data(conf)
    conf["run"]["collect_stats"] = False
    netcdf_file = (
        data_dir
        / "forcings/ngen.t00z.short_range.forcing.f001_f001.VPU_09.nc"
    ).resolve()
    assert netcdf_file.exists()
    metadata_file = (
        data_dir
        / "metadata/forcings_metadata/metadata_by_vpu.csv"
    ).resolve()
    assert metadata_file.exists()
    metadata_df = pd.read_csv(metadata_file)

    expected_columns = {
        "vpu_id",
        "precip_min",
        "precip_max",
        "precip_mean",
        "precip_sum",
        "precip_nonzero_fraction",
    }

    assert set(metadata_df.columns) == expected_columns
    assert "VPU_09" in metadata_df["vpu_id"].values

    vpu_row = metadata_df.loc[metadata_df["vpu_id"] == "VPU_09"].iloc[0]

    assert vpu_row["precip_min"] >= 0
    assert vpu_row["precip_max"] >= vpu_row["precip_min"]
    assert vpu_row["precip_mean"] >= 0
    assert vpu_row["precip_sum"] >= 0
    assert 0 <= vpu_row["precip_nonzero_fraction"] <= 1
    os.remove(netcdf_file)
    


@pytest.mark.parametrize("write_weights", [None, True])
def test_s3_weights_upload(download_weight_file, clean_forcings_metadata_dirs, write_weights):
    # S3 client is mocked; weights.parquet is written only when requested.
    generate_nwmfiles(nwmurl_conf)
    conf["storage"]["output_path"] = "s3://test-bucket/prefix"
    if write_weights is not None:
        conf["storage"]["write_weights"] = write_weights
    try:
        with patch("forcingprocessor.processor.boto3.client") as client, patch(
            "forcingprocessor.processor.boto3.session.Session"
        ):
            prep_ngen_data(conf)
        keys = [c.kwargs["Key"] for c in client.return_value.put_object.call_args_list]
    finally:
        conf["storage"]["output_path"] = str(data_dir)
        conf["storage"].pop("write_weights", None)
    weights_key = "prefix/metadata/forcings_metadata/weights.parquet"
    assert (weights_key in keys) == bool(write_weights)


def test_s3_metadata_keys(download_weight_file, clean_forcings_metadata_dirs):
    # S3 client is mocked; records the keys that would be written.
    generate_nwmfiles(nwmurl_conf)
    conf["storage"]["output_path"] = "s3://test-bucket/prefix"
    conf["run"]["collect_stats"] = True
    try:
        with patch("forcingprocessor.processor.boto3.client") as client, patch(
            "forcingprocessor.processor.boto3.session.Session"
        ):
            prep_ngen_data(conf)
        s3 = client.return_value
        keys = [c.kwargs["Key"] for c in s3.put_object.call_args_list]
        keys += [c.args[2] for c in s3.upload_file.call_args_list]
    finally:
        conf["storage"]["output_path"] = str(data_dir)
        conf["run"]["collect_stats"] = False
    assert "prefix/metadata/forcings_metadata/metadata.csv" in keys
    assert "prefix/metadata/forcings_metadata/metadata_by_vpu.csv" in keys
    assert not [k for k in keys if "//" in k]

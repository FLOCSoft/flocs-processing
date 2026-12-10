#!/usr/bin/env python
from .db_utils import FlocsDB
from .processors import FlocsAirflowProcessor
from astropy import units as u
from astropy.coordinates import AltAz, EarthLocation, SkyCoord
from astropy.time import Time
from astropy.utils import iers
import configparser
from cyclopts import Parameter
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
import cyclopts
import functools
import numpy as np
import os
import oracledb
import re
import subprocess
import structlog
from casacore.tables import table
from typing import Annotated, Literal, Optional, get_args

try:
    from flocs_lta.lta_search import ObservationStager
    from awlofar.main.aweimports import CorrelatedDataProduct
except oracledb.OperationalError as error:
    (error_obj,) = error.args
    if error_obj.full_code != "DPY-6005":
        raise
    _lta_connection_error = error
else:
    _lta_connection_error = None

app = cyclopts.App()

logger = structlog.getLogger()


PIPELINES = Literal[
    "all",
    "calibrator1",
    "calibrator2",
    "target",
    "vlbi_delay",
    "ddf",
    "vlbi_ddf_subtract",
    "vlbi_dd",
    "vlbi_intermediate_img",
    "vlbi_facet_subtract",
    "vlbi_facet_imaging",
]


def get_measurement_set_metadata(ms_paths: list[Path], field_name: str) -> dict:
    if not ms_paths:
        raise ValueError("No target Measurement Sets were provided.")
    ms_paths = sorted(
        ms_paths, key=lambda path: int(re.search(r"_SB(\d+)", path.name).group(1))
    )
    first_ms = ms_paths[0]
    last_ms = ms_paths[-1]

    with table(f"{first_ms}::FIELD", ack=False) as fields:
        names = fields.getcol("NAME")
        field_rows = [
            row
            for row, name in enumerate(names)
            if name.casefold() == field_name.casefold()
        ]
        field_row = field_rows[0] if field_rows else 0
        phase_dir = np.asarray(fields.getcell("PHASE_DIR", field_row)).reshape(-1, 2)[0]

    frequency_widths = set()
    stations = {"core": set(), "remote": set(), "international": set()}
    with table(f"{first_ms}::SPECTRAL_WINDOW", ack=False) as spectral_windows:
        first_frequency_lows = []
        first_frequency_highs = []
        for row in range(spectral_windows.nrows()):
            frequencies = np.asarray(
                spectral_windows.getcell("CHAN_FREQ", row), dtype=float
            ).ravel()
            widths = np.abs(
                np.asarray(spectral_windows.getcell("CHAN_WIDTH", row), dtype=float)
            ).ravel()
            first_frequency_lows.extend(frequencies - widths / 2)
            first_frequency_highs.extend(frequencies + widths / 2)
            frequency_widths.update(widths)

    if first_ms == last_ms:
        frequency_max = max(first_frequency_highs)
    else:
        with table(f"{last_ms}::SPECTRAL_WINDOW", ack=False) as spectral_windows:
            last_frequency_highs = []
            for row in range(spectral_windows.nrows()):
                frequencies = np.asarray(
                    spectral_windows.getcell("CHAN_FREQ", row), dtype=float
                ).ravel()
                widths = np.abs(
                    np.asarray(spectral_windows.getcell("CHAN_WIDTH", row), dtype=float)
                ).ravel()
                last_frequency_highs.extend(frequencies + widths / 2)
        frequency_max = max(last_frequency_highs)

    with table(f"{first_ms}::ANTENNA", ack=False) as antennas:
        for name in antennas.getcol("NAME"):
            station_match = re.match(r"^([A-Z]{2}\d+)", name)
            if station_match is None:
                raise ValueError(
                    f"Unrecognized LOFAR station name {name!r} in {first_ms}."
                )
            station = station_match.group(1)
            station_type = (
                "core"
                if station.startswith("CS")
                else "remote"
                if station.startswith("RS")
                else "international"
            )
            stations[station_type].add(station)

    with table(str(first_ms), ack=False) as main:
        time_resolution = float(main.getcell("INTERVAL", 0)) if main.nrows() else None

    with table(f"{first_ms}::OBSERVATION", ack=False) as observation:
        if observation.nrows():
            project_code = observation.getcell("PROJECT", 0)
            time_range = np.asarray(
                observation.getcell("TIME_RANGE", 0), dtype=float
            ).ravel()
            observation_start = Time(
                time_range[0] / 86400, format="mjd", scale="utc"
            ).to_datetime(timezone=timezone.utc)
            duration_s = float(time_range[1] - time_range[0])
            observation_date = observation_start.isoformat()
            integration_hours = duration_s / 3600
        else:
            project_code = None
            observation_start = None
            duration_s = None
            observation_date = None
            integration_hours = None

    pointing_ra_deg = float(np.degrees(phase_dir[0]) % 360)
    pointing_dec_deg = float(np.degrees(phase_dir[1]))

    return {
        "project_code": project_code,
        "observation_date": observation_date,
        "pointing_ra_deg": pointing_ra_deg,
        "pointing_dec_deg": pointing_dec_deg,
        "integration_hours": integration_hours,
        "elevation_mean_deg": (
            mean_elevation_deg(
                ra_deg=pointing_ra_deg,
                dec_deg=pointing_dec_deg,
                start=observation_start,
                duration_s=duration_s,
            )
            if observation_start is not None and duration_s is not None
            else None
        ),
        "freq_min_mhz": min(first_frequency_lows) / 1e6,
        "freq_max_mhz": frequency_max / 1e6,
        "frequency_resolution_hz": (
            frequency_widths.pop() if len(frequency_widths) == 1 else None
        ),
        "time_resolution_s": time_resolution,
        "nr_core": len(stations["core"]),
        "nr_remote": len(stations["remote"]),
        "nr_international": len(stations["international"]),
    }


class FIELD_STATUS(Enum):
    nothing = "not started"
    downloading = "downloading"
    finished = "finished"
    processing = "processing"
    failed = "failed"

    def __eq__(self, other):
        if self.__class__ is not other.__class__:
            raise NotImplementedError
        return self.value == other.value


@functools.total_ordering
class PIPELINE_STATUS(Enum):
    nothing = 0
    downloaded = 1
    finished = 2
    await_approval = 3
    processing = 98
    error = 99

    def __eq__(self, other):
        if other.__class__ is int:
            return self.value == other
        elif other.__class__ is self.__class__:
            return self.value == other.value
        else:
            raise NotImplementedError

    def __lt__(self, other):
        if self.__class__ is not other.__class__:
            raise NotImplementedError
        return self.value < other.value


@app.command()
def create_database(
    dbname: Annotated[
        str, Parameter(help="Sqlite3 database from which processing will be done.")
    ],
    table_name: Annotated[
        str, Parameter(help="Database table that will be processed.")
    ] = "processing_flocs",
):
    dbstr = f"create table {table_name}(target_name text default NULL, pipelines text default NULL, priority int default 0, status text default '{FIELD_STATUS.nothing.value}', downloaded bit default 0"

    dbstr += f", sas_id_calibrator1 text default NULL, sas_id_calibrator2 text default NULL, sas_id_calibrator_final text default NULL, sas_id_target text primary key default NULL, status_calibrator1 smallint default {PIPELINE_STATUS.nothing.value}, status_calibrator2 smallint default {PIPELINE_STATUS.nothing.value}, status_target smallint default {PIPELINE_STATUS.nothing.value}"
    dbstr += f", status_ddf smallint default {PIPELINE_STATUS.nothing.value}"
    dbstr += f", status_vlbi_delay smallint default {PIPELINE_STATUS.nothing.value}"
    dbstr += f", status_vlbi_dd smallint default {PIPELINE_STATUS.nothing.value}"
    dbstr += (
        f", status_vlbi_ddf_subtract smallint default {PIPELINE_STATUS.nothing.value}"
    )
    dbstr += f", status_vlbi_intermediate_img smallint default {PIPELINE_STATUS.nothing.value}"
    dbstr += (
        f", status_vlbi_facet_subtract smallint default {PIPELINE_STATUS.nothing.value}"
    )
    dbstr += (
        f", status_vlbi_facet_imaging smallint default {PIPELINE_STATUS.nothing.value}"
    )
    dbstr += """,
        project_code TEXT,
        observation_date TEXT,
        pointing_ra_deg REAL,
        pointing_dec_deg REAL,
        integration_hours REAL,
        number_subbands_requested INTEGER,
        number_subbands_downloaded INTEGER,
        freq_min_mhz REAL,
        freq_max_mhz REAL,
        frequency_resolution_hz REAL,
        time_resolution_s REAL,
        nr_core INTEGER,
        nr_remote INTEGER,
        nr_international INTEGER,
        elevation_mean_deg REAL,
        selected_delay_calibrator TEXT,
        intent TEXT,
        processing_step TEXT NOT NULL DEFAULT 'pending',
        processing_start_time TEXT,
        processing_end_time TEXT,
        processing_cluster TEXT,
        processing_user TEXT,
        processing_host TEXT,
        workflow_run_id TEXT,
        last_updated_at TEXT,
        input_location TEXT,
        work_directory TEXT,
        output_location TEXT,
        last_error TEXT,
        delay_calibrator_phase_score REAL,
        delay_calibrator_amp_score REAL,
        n_dd_calibrators INTEGER,
        dd_calibrator_phase_score_min REAL,
        dd_calibrator_phase_score_max REAL,
        dd_calibrator_phase_score_median REAL,
        dd_calibrator_amp_score_min REAL,
        dd_calibrator_amp_score_max REAL,
        dd_calibrator_amp_score_median REAL
    );"""

    cmd = ["sqlite3", dbname, dbstr]
    print(f"Creating table via: {' '.join(cmd)}")

    return_code = subprocess.run(cmd)
    if not return_code:
        raise RuntimeError(f"Failed to create table {table_name} in database {dbname}.")


def get_lta_metadata(
    field_name: str,
    sas_id_target: str,
    minfreq: Optional[float] = None,
    maxfreq: Optional[float] = None,
):
    try:
        if _lta_connection_error is not None:
            raise _lta_connection_error

        lookup = ObservationStager(get_surls=False)
        try:
            lookup.find_observation_by_sasid("ALL", sas_id_target)
        except SystemExit as error:
            raise LookupError(
                f"No LTA metadata found for target {sas_id_target}."
            ) from error
        observation = lookup.target
        products = CorrelatedDataProduct.isValid == 1
        if str(lookup.obsid) == str(sas_id_target):
            products &= CorrelatedDataProduct.observation.observationId == lookup.obsid
        else:
            products &= CorrelatedDataProduct.pipeline.observationId == sas_id_target
        if minfreq is not None:
            products &= CorrelatedDataProduct.minimumFrequency >= minfreq
        if maxfreq is not None:
            products &= CorrelatedDataProduct.maximumFrequency <= maxfreq
        products = list(products)
        pointings = list(observation.subArrayPointings)
        named = [
            pointing for pointing in pointings if pointing.targetName == field_name
        ]
        if named:
            pointings = named
        sapids = {
            product.subArrayPointing.subArrayPointingIdentifier for product in products
        }
        pointings = [
            pointing
            for pointing in pointings
            if pointing.subArrayPointingIdentifier in sapids
        ]
        if len(pointings) != 1:
            raise ValueError(
                f"Cannot identify a unique beam for {field_name}, target {sas_id_target}."
            )
        pointing = pointings[0]
        products = [
            product
            for product in products
            if product.subArrayPointing.subArrayPointingIdentifier
            == pointing.subArrayPointingIdentifier
        ]
        widths = {product.channelWidth for product in products}
        intervals = {product.integrationInterval for product in products}
        coordinates = pointing.pointing
        date = observation.startTime
        duration = observation.duration
        return {
            "project_code": lookup.project,
            "pointing_ra_deg": coordinates.rightAscension
            if coordinates is not None
            else None,
            "pointing_dec_deg": coordinates.declination
            if coordinates is not None
            else None,
            "number_subbands_requested": len({product.subband for product in products}),
            "freq_min_mhz": min(product.minimumFrequency for product in products),
            "freq_max_mhz": max(product.maximumFrequency for product in products),
            "frequency_resolution_hz": widths.pop() if len(widths) == 1 else None,
            "time_resolution_s": intervals.pop() if len(intervals) == 1 else None,
            "observation_date": date.isoformat() if date is not None else None,
            "integration_hours": duration / 3600 if duration is not None else None,
            "elevation_mean_deg": (
                mean_elevation_deg(
                    ra_deg=coordinates.rightAscension,
                    dec_deg=coordinates.declination,
                    start=date,
                    duration_s=duration,
                )
                if coordinates is not None and date is not None and duration is not None
                else None
            ),
            "nr_core": observation.nrStationsCore,
            "nr_remote": observation.nrStationsRemote,
            "nr_international": observation.nrStationsInternational,
        }

    except oracledb.OperationalError as error:
        (error_obj,) = error.args
        if error_obj.full_code == "DPY-6005":
            logger.warning(
                "Cannot connect to the LTA; adding field without archive metadata."
            )
            return {}
        raise


def mean_elevation_deg(
    ra_deg: float, dec_deg: float, start: datetime, duration_s: float
) -> float:
    """Estimate mean target elevation at the LOFAR core over the observation."""
    lofar = EarthLocation.from_geodetic(
        lon=6.869837540 * u.deg,
        lat=52.915122495 * u.deg,
        height=15 * u.m,
    )
    target = SkyCoord(ra=ra_deg * u.deg, dec=dec_deg * u.deg)

    offsets = np.linspace(0, duration_s, 100)
    times = Time(start, scale="utc") + offsets * u.s

    with iers.conf.set_temp("auto_download", False):
        elevations = target.transform_to(AltAz(obstime=times, location=lofar)).alt.deg

    return float(elevations.mean())


@app.command()
def add_field(
    field_name: Annotated[
        Optional[str], Parameter(help="Name of the source/field to add or infer.")
    ] = None,
    sas_id_calibrators: Annotated[
        Optional[list[str]],
        Parameter(help="Calibrator SAS IDs to add or infer.", consume_multiple=True),
    ] = None,
    sas_id_target: Annotated[
        Optional[str],
        Parameter(help="Target SAS ID to add or infer.", consume_multiple=True),
    ] = None,
    dbname: Annotated[
        Optional[str],
        Parameter(
            help="Sqlite3 database from which processing will be done.", required=True
        ),
    ] = None,
    intent: Annotated[
        Optional[Literal["vlbi-widefield", "vlbi-single-target"]],
        Parameter(
            help="Workflow this field needs to be processed with.", required=True
        ),
    ] = None,
    table_name: Annotated[
        str, Parameter(help="Database table that will be processed.")
    ] = "processing_flocs",
    pipelines: Annotated[
        str, Parameter(help="Pipelines this field needs to be processed with.")
    ] = "",
    offline: Annotated[bool, Parameter(help="Skip the LTA metadata lookup.")] = False,
    freq_min_mhz: Annotated[
        Optional[float], Parameter(help="Minimum target frequency in MHz.")
    ] = None,
    freq_max_mhz: Annotated[
        Optional[float], Parameter(help="Maximum target frequency in MHz.")
    ] = None,
    data_dir: Annotated[
        Optional[str],
        Parameter(
            help="Field directory; infer the field name and SAS IDs when omitted."
        ),
    ] = None,
):
    if dbname is None:
        raise ValueError("A database name is required.")
    if intent is None:
        raise ValueError("An intent is required.")
    if (
        freq_min_mhz is not None
        and freq_max_mhz is not None
        and freq_min_mhz >= freq_max_mhz
    ):
        raise ValueError(
            "Minimum target frequency must be below maximum target frequency."
        )
    if not pipelines and intent == "vlbi-widefield":
        pipelines = "linc,ddf-pipeline,vlbi-delay-widefield"
    elif not pipelines and intent == "vlbi-single-target":
        pipelines = "linc,vlbi-delay-single-target"

    data_path = Path(data_dir) if data_dir else None
    if data_path is not None and not data_path.is_dir():
        raise FileNotFoundError(f"Data directory {data_dir} does not exist.")
    target_ms = []
    if data_path is not None:
        if field_name is None:
            field_name = data_path.name

        target_paths = sorted(
            path
            for path in (data_path / "target").glob("L*")
            if path.is_dir() and re.fullmatch(r"L\d+", path.name)
        )
        if sas_id_target is None:
            if len(target_paths) != 1:
                raise ValueError(
                    f"Expected one target SAS ID under {data_path / 'target'}, found {len(target_paths)}."
                )
            sas_id_target = target_paths[0].name[1:]
        target_ms = sorted(
            path
            for path in (data_path / "target" / f"L{sas_id_target}").glob("*.MS")
            if path.is_dir()
        )

        if sas_id_calibrators is None:
            sas_id_calibrators = sorted(
                path.name[1:]
                for path in (data_path / "calibrator").glob("L*")
                if path.is_dir() and re.fullmatch(r"L\d+", path.name)
            )

    if field_name is None or sas_id_target is None:
        raise ValueError(
            "Field name and target SAS ID are required unless they can be inferred from --data-dir."
        )
    if sas_id_calibrators is None:
        sas_id_calibrators = []
    if len(sas_id_calibrators) > 2:
        raise ValueError("At most two calibrator SAS IDs can be stored.")

    metadata = {"freq_min_mhz": freq_min_mhz, "freq_max_mhz": freq_max_mhz}
    if data_path is not None:
        if target_ms:
            metadata.update(get_measurement_set_metadata(target_ms, field_name))

        dataset_paths = [data_path / "target" / f"L{sas_id_target}"] + [
            data_path / "calibrator" / f"L{sas_id_calibrator}"
            for sas_id_calibrator in sas_id_calibrators
        ]
        metadata["downloaded"] = int(
            bool(target_ms)
            and all(
                any(path.is_dir() for path in dataset_path.glob("*.MS"))
                for dataset_path in dataset_paths
            )
        )
        metadata["number_subbands_downloaded"] = len(target_ms)
    elif not offline:
        metadata.update(
            get_lta_metadata(field_name, sas_id_target, freq_min_mhz, freq_max_mhz)
        )

    output_path = data_path
    if "FLOCS_AIRFLOW_CONFIG" in os.environ:
        config = configparser.ConfigParser()
        config.optionxform = str
        config.read_string(
            "[DEFAULT]\n" + Path(os.environ["FLOCS_AIRFLOW_CONFIG"]).read_text()
        )
        output_path = Path(config["DEFAULT"]["OUTPUT_DIR"]) / field_name

    if output_path is not None and output_path.is_dir():
        pipeline_statuses = {
            "status_target": (sas_id_target, "LINC_target"),
            "status_ddf": (sas_id_target, "DDF-pipeline"),
            "status_vlbi_ddf_subtract": (sas_id_target, "VLBI_process-ddf"),
            "status_vlbi_dd": (sas_id_target, "VLBI_dd-calibration"),
            "status_vlbi_delay": (sas_id_target, "VLBI_delay-calibration"),
            "status_vlbi_facet_subtract": (sas_id_target, "VLBI_facet-subtract"),
            "status_vlbi_facet_imaging": (sas_id_target, "VLBI_facet-imaging"),
        }
        pipeline_statuses.update(
            {
                f"status_calibrator{index}": (sas_id, "LINC_calibrator")
                for index, sas_id in enumerate(sas_id_calibrators, start=1)
            }
        )
        run_directories = [path for path in output_path.iterdir() if path.is_dir()]
        for column, (sas_id, pipeline) in pipeline_statuses.items():
            if any(
                sas_id in path.name and pipeline in path.name
                for path in run_directories
            ):
                metadata[column] = PIPELINE_STATUS.finished.value

    metadata.update({"intent": intent, "pipelines": pipelines})
    metadata["last_updated_at"] = datetime.now(timezone.utc).isoformat()

    dbstr = f"insert into {table_name} (target_name"
    if len(sas_id_calibrators) == 1:
        dbstr += ", sas_id_calibrator1"
    if len(sas_id_calibrators) == 2:
        dbstr += ", sas_id_calibrator1, sas_id_calibrator2"
    dbstr += f", sas_id_target, {', '.join(metadata)}) values ('{field_name}', "
    if len(sas_id_calibrators) == 1:
        dbstr += f"'{sas_id_calibrators[0]}', "
    if len(sas_id_calibrators) == 2:
        dbstr += f"'{sas_id_calibrators[0]}', '{sas_id_calibrators[1]}', "
    dbstr += f"'{sas_id_target}', "
    dbstr += (
        ", ".join(
            "NULL" if value is None else "'" + str(value).replace("'", "''") + "'"
            for value in metadata.values()
        )
        + ")"
    )

    cmd = ["sqlite3", dbname, dbstr]
    print(f"Adding field {field_name} to {table_name} via: {' '.join(cmd)}")

    return_code = subprocess.run(cmd)
    if not return_code:
        raise RuntimeError(f"Failed to update table {table_name} in database {dbname}.")


@app.command()
def update_field_status(
    field_name: Annotated[str, Parameter(help="Name of the source/field to update.")],
    sas_id_target: Annotated[
        str,
        Parameter(help="SAS ID of the target to add.", consume_multiple=True),
    ],
    dbname: Annotated[
        str, Parameter(help="Sqlite3 database from which processing will be done.")
    ],
    set_status: Annotated[
        Literal["not started", "downloaded", "processing", "failed", "finished"],
        Parameter(help="Set the status of the given pipeline."),
    ],
    table_name: Annotated[
        str, Parameter(help="Database table that will be processed.")
    ] = "processing_flocs",
):
    db = FlocsDB(dbname=dbname, db_table=table_name)
    logger.info(f"Setting field {field_name} to status {set_status}")
    match set_status:
        case "not started":
            db.reset_field(field_name, sas_id_target)
        case "downloaded":
            db.set_field_downloaded(field_name, sas_id_target)
        case "processing":
            db.set_field_processing(field_name, sas_id_target)
        case "failed":
            db.set_field_failed(field_name, sas_id_target)
        case "finished":
            db.set_field_finished(field_name, sas_id_target)


@app.command()
def update_pipeline_status(
    field_name: Annotated[str, Parameter(help="Name of the source/field to update.")],
    sas_id_target: Annotated[
        str,
        Parameter(help="SAS ID of the target to add.", consume_multiple=True),
    ],
    dbname: Annotated[
        str, Parameter(help="Sqlite3 database from which processing will be done.")
    ],
    pipeline: Annotated[
        PIPELINES,
        Parameter(help="Pipeline of which to update the status"),
    ],
    set_status: Annotated[
        Literal["nothing", "downloaded", "processing", "failed", "success"],
        Parameter(help="Set the status of the given pipeline."),
    ],
    table_name: Annotated[
        str, Parameter(help="Database table that will be processed.")
    ] = "processing_flocs",
):
    db = FlocsDB(dbname=dbname, db_table=table_name)
    if pipeline == "all":
        p_list = list(get_args(PIPELINES))
        p_list.remove("all")
        for p in p_list:
            logger.info(f"Setting pipeline {p} to status {set_status}")
            match set_status:
                case "nothing":
                    db.set_status_nothing(field_name, p, sas_id_target)
                case "downloaded":
                    db.set_status_downloaded(field_name, p, sas_id_target)
                case "processing":
                    db.set_status_processing(field_name, p, sas_id_target)
                case "failed":
                    db.set_status_failed(field_name, p, sas_id_target)
                case "success":
                    db.set_status_finished(field_name, p, sas_id_target)
    else:
        logger.info(f"Setting pipeline {pipeline} to status {set_status}")
        match set_status:
            case "nothing":
                db.set_status_nothing(field_name, pipeline, sas_id_target)
            case "downloaded":
                db.set_status_downloaded(field_name, pipeline, sas_id_target)
            case "processing":
                db.set_status_processing(field_name, pipeline, sas_id_target)
            case "failed":
                db.set_status_failed(field_name, pipeline, sas_id_target)
            case "success":
                db.set_status_finished(field_name, pipeline, sas_id_target)


@app.command()
def deploy_airflow(
    airflow_cores: Annotated[
        int, Parameter(help="Number of cores to give to Airflow.")
    ] = 6,
    custom_airflow_home: Annotated[
        Optional[str],
        Parameter(
            help="Directory where Airflow stores its internal data. If given this overrides $AIRFLOW_HOME. If not given, $AIRFLOW_HOME is used to define other related variables."
        ),
    ] = "",
):
    fp = FlocsAirflowProcessor(custom_airflow_home, airflow_cores)
    fp.generate_jwt_secret()
    fp.check_environment()
    fp.check_airflow_init()
    fp.write_source_file()
    fp.deploy_airflow_tmux()


def main():
    app()


if __name__ == "__main__":
    main()

from enum import Enum
from flocs_processing.db_utils import PIPELINE_STATUS, FlocsDB
from flocs_processing.pipeline_runners import (
    get_most_recent_run,
    run_linc_calibrator_cwltool,
    run_linc_calibrator_toil,
    run_linc_target_cwltool,
    run_linc_target_toil,
    run_pilot_delay_cwltool,
    run_pilot_delay_toil,
    run_pilot_ddcal_cwltool,
    run_pilot_ddcal_toil,
)

import configparser
import datetime
import glob
import io
import oracledb
import os
import pathlib
import random
import re
import sqlite3
import subprocess
import time
from contextlib import redirect_stdout

from astropy.coordinates import Angle, SkyCoord
from airflow.exceptions import AirflowFailException
from airflow.sdk import dag, task
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk.exceptions import AirflowSkipException
from airflow.task.trigger_rule import TriggerRule

try:
    from flocs_lta.lta_search import ObservationStager
    from stager_access import (
        get_surls_requested,
        get_surls_online,
        reschedule,
        get_status,
    )
except oracledb.OperationalError as e:
    (error_obj,) = e.args
    if error_obj.full_code == "DPY-6005":
        print(
            "Cannot connect to the LTA. Staging related functionality is not available."
        )
from autoPILOT.ilotss.assess_calibrators import assess_and_compare

if "FLOCS_AIRFLOW_CONFIG" not in os.environ:
    raise RuntimeError(
        "FLOCS_AIRFLOW_CONFIG environment variable not set. Please point this to a valid configuration file."
    )

CONFIG_FILE: str = os.getenv("FLOCS_AIRFLOW_CONFIG") or ""
if not os.path.isfile(CONFIG_FILE):
    raise RuntimeError(f"{CONFIG_FILE} is not a valid file")

parser = configparser.ConfigParser()
parser.optionxform = str  # ty: ignore[invalid-assignment]
with open(CONFIG_FILE, "r") as config:
    parser.read_string("[DEFAULT]\n" + config.read())

print("Config summary:")
for k, v in parser["DEFAULT"].items():
    print(f"{k}: {v}")

TABLE_NAME = parser["DEFAULT"]["TABLE_NAME"]
DATABASE = parser["DEFAULT"]["DATABASE"]
SLURM_ACCOUNT = parser["DEFAULT"]["SLURM_ACCOUNT"]
SLURM_QUEUE = parser["DEFAULT"]["SLURM_QUEUE"]
DATA_DIR = parser["DEFAULT"]["DATA_DIR"]
OUTPUT_DIR = parser["DEFAULT"]["OUTPUT_DIR"]
PROCESSING_DIR = parser["DEFAULT"]["PROCESSING_DIR"]
NN_MODEL_CACHE = parser["DEFAULT"]["NN_MODEL_CACHE"]
DDF_CONFIG = parser["DEFAULT"]["DDF_CONFIG"]
FLUX_CALIBRATOR_TEMPLATE = parser["DEFAULT"]["FLUX_CALIBRATOR_TEMPLATE"]
NEEDS_MANUAL_APPROVAL_DELAY = parser.getboolean(
    "DEFAULT", "NEEDS_MANUAL_APPROVAL_DELAY"
)
TARGET_COORDINATE_MATCH_RADIUS_DEG = parser.getfloat(
    "DEFAULT", "TARGET_COORDINATE_MATCH_RADIUS_DEG", fallback=1.3
)
_COORDINATE_TARGET_RE = re.compile(
    r"^(?:ILT)?J(?P<rah>\d{2})(?P<ram>\d{2})(?P<ras>\d{2}(?:\.\d+)?)"
    r"(?P<sign>[+-])(?P<decd>\d{2})(?P<decm>\d{2})"
    r"(?P<decs>\d{2}(?:\.\d+)?)$",
    re.IGNORECASE,
)


def parse_target_coordinates(target_name):
    """Parse compact IAU target names into an Astropy SkyCoord."""
    match = _COORDINATE_TARGET_RE.fullmatch(
        (target_name or "").strip().replace(" ", "")
    )
    if not match:
        return None
    ra = f"{match['rah']}h{match['ram']}m{match['ras']}s"
    dec = f"{match['sign']}{match['decd']}d{match['decm']}m" f"{match['decs']}s"
    return SkyCoord(f"{ra} {dec}", frame="icrs")


def parse_position_search_output(output):
    """Extract SAS ID, SAPI, and angular distance from flocs-lta output."""
    matches = []
    obsid = sapid = None
    for line in output.splitlines():
        line = line.strip()
        if line.startswith("Obsid:"):
            obsid = line.partition(":")[2].strip()
            sapid = None
        elif line.startswith("SAPI:") and obsid:
            sapid = line.partition(":")[2].strip()
        elif line.startswith("Distance:") and obsid and sapid:
            distance = Angle(line.partition(":")[2].strip()).to_value("deg")
            matches.append((obsid, sapid, distance))
            obsid = sapid = None
    return matches


CWL_RUNNER_LINC_CALIBRATOR = "cwltool"
CWL_RUNNER_LINC_TARGET = "toil"
CWL_RUNNER_PILOT_DELAY = "toil"
CWL_RUNNER_PILOT_DDCAL = "toil"

CURRENT_DB = FlocsDB(DATABASE, TABLE_NAME)


class STAGING_PROGRESS(Enum):
    success = "C"
    partial_success = "I"
    failed = "E"
    aborted = "A"

    def __eq__(self, other):
        if isinstance(other, str):
            return self.value == other
        elif other.__class__ is self.__class__:
            return self.value == other.value
        else:
            raise NotImplementedError


class STAGING_STATUS(Enum):
    success = "success"
    partial_success = "partial success"
    failed = "failed"
    aborted = "aborted"

    def __eq__(self, other):
        if isinstance(other, str):
            return self.value == other
        elif other.__class__ is self.__class__:
            return self.value == other.value
        else:
            raise NotImplementedError


def get_approval(field, identifier, needs_approval):
    if not needs_approval:
        return field
    with sqlite3.connect(DATABASE) as db:
        db.row_factory = sqlite3.Row
        cursor = db.cursor()
        columns = f"sas_id_target,status_{identifier}"
        field = cursor.execute(
            f"select {columns} from {TABLE_NAME} where sas_id_target=='{field['sas_id_target']}'"
        ).fetchall()
        status = field[0][f"status_{identifier}"]
    if status == PIPELINE_STATUS.finished.value:
        return field


@dag(max_active_runs=4)
def pilot_single_target():
    @task
    def get_unprocessed_target():
        field = None
        for dbrow in CURRENT_DB.get_db_columns():
            is_processing = False
            row = dict(dbrow)
            status_keys = filter(lambda x: x.startswith("status_"), row.keys())
            for key in status_keys:
                if row[key] == PIPELINE_STATUS.processing.value:
                    is_processing = True
                    break
            if not is_processing and (row["status"] != "downloading"):
                # Only select a field if nothing is processing it.
                field = row
                break
        if not field:
            raise AirflowSkipException("No unprocessed fields found.")
        print(field["target_name"])
        return field

    @task.short_circuit
    def check_fields():
        fields = CURRENT_DB.get_db_columns()
        return bool(fields)

    @task
    def download_field(field):
        ACCEPTED_ONLINE_FRACTION = 0.95
        MAX_RESCHEDULES_CALIBRATOR = 3
        MAX_RESCHEDULES_TARGET = 3
        if field["downloaded"]:
            obsids = list(
                (pathlib.Path(DATA_DIR) / field["target_name"] / "target").glob("L*")
            )
            if len(obsids) > 1:
                raise NotImplementedError(
                    "Cannot process multi-epoch data with this DAG (yet)."
                )
            else:
                actual_sasid = obsids[0].name[1:]
                if field["sas_id_target"] != actual_sasid:
                    print(
                        f"Updating target SAS id in database {field['sas_id_target']:s} -> {actual_sasid:s}"
                    )
                # Slice to strip of the L prefix
                CURRENT_DB.update_target_sas_id(field["sas_id_target"], actual_sasid)
            field["sas_id_target"] = actual_sasid
            return field
        else:
            database_target_sasid = str(field["sas_id_target"])
            stage_calibrators = False
            num_downloaded_calib1 = 0
            num_downloaded_calib2 = 0
            num_staged_calib = 0
            num_staged_targ = 0
            if os.path.exists(f"srms_{field['sas_id_target']}_calibrators.txt"):
                print("Found srm file; counting calibrator SRMs.")
                out = subprocess.check_output(
                    f"wc -l srms_{field['sas_id_target']}_calibrators.txt | cut -f 1 -d ' '",
                    text=True,
                    shell=True,
                )
                num_staged_calib = int(out.strip())

            if os.path.exists(f"srms_{field['sas_id_target']}.txt"):
                print("Found srm file; counting target SRMs.")
                out = subprocess.check_output(
                    f"wc -l srms_{field['sas_id_target']}.txt | cut -f 1 -d ' '",
                    text=True,
                    shell=True,
                )
                num_staged_targ = int(out.strip())

            if ("sas_id_target" not in field) or (not field["sas_id_target"]):
                raise AirflowFailException(
                    f"No target SAS ID in database for field {field['target_name']}"
                )

            ms_folder = f"L{field['sas_id_target']}"
            calibrator_full_path = os.path.join(
                DATA_DIR, field["target_name"], "target", ms_folder
            )
            if os.path.exists(calibrator_full_path):
                if field["sas_id_calibrator1"]:
                    ms_folder = f"L{field['sas_id_calibrator1']}"
                    cal1_full_path = os.path.join(
                        DATA_DIR, field["target_name"], "calibrator", ms_folder
                    )
                    if os.path.exists(cal1_full_path):
                        num_downloaded_calib1 = len(
                            list(pathlib.Path(cal1_full_path).glob("*.MS"))
                        )
                    else:
                        stage_calibrators = True

                if field["sas_id_calibrator2"]:
                    ms_folder = f"L{field['sas_id_calibrator2']}"
                    cal2_full_path = os.path.join(
                        DATA_DIR, field["target_name"], "calibrator", ms_folder
                    )
                    if os.path.exists(cal2_full_path):
                        num_downloaded_calib2 = len(
                            list(pathlib.Path(cal2_full_path).glob("*.MS"))
                        )
                    else:
                        stage_calibrators = True

                num_downloaded_calib = num_downloaded_calib1 + num_downloaded_calib2
                if num_downloaded_calib == num_staged_calib:
                    print(
                        f"Number of staged calibrator MSes ({num_staged_calib}) equals number of downloaded MSes ({num_downloaded_calib}); not staging calibrators again."
                    )
                    stage_calibrators = False
                    calibrator_downloaded = True
                else:
                    print(
                        f"Number of staged calibrator MSes ({num_staged_calib}) does NOT equal number of downloaded MSes ({num_downloaded_calib}); restaging calibrators and resuming download."
                    )
                    stage_calibrators = True
                    calibrator_downloaded = False
            else:
                stage_calibrators = True
                calibrator_downloaded = False

            stage_target = False
            ms_folder = f"L{field['sas_id_target']}"
            target_full_path = os.path.join(
                DATA_DIR, field["target_name"], "target", ms_folder
            )
            if os.path.exists(target_full_path):
                num_downloaded_targ = len(
                    list(pathlib.Path(target_full_path).glob("*.MS"))
                )
                if num_downloaded_targ == num_staged_targ:
                    print(
                        f"Number of staged target MSes ({num_staged_targ}) equals number of downloaded MSes ({num_downloaded_targ}); not staging target again."
                    )
                    stage_target = False
                    target_downloaded = True
                else:
                    print(
                        f"Number of staged target MSes ({num_staged_targ}) does NOT equal number of downloaded MSes ({num_downloaded_targ}); staging target again and resuming download."
                    )
                    stage_target = True
                    target_downloaded = False
            else:
                stage_target = True
                target_downloaded = False

            if stage_calibrators or stage_target:
                print(f"Field {field['sas_id_target']} is not downloaded.")
                stager = ObservationStager(get_surls=True)
                try:
                    target_coordinates = parse_target_coordinates(
                        field.get("target_name") or ""
                    )
                    if target_coordinates is not None:
                        print(
                            f"Searching for target coordinates "
                            f"({target_coordinates.ra.deg:.7f}, "
                            f"{target_coordinates.dec.deg:.7f}) deg."
                        )
                        position_output = io.StringIO()
                        with redirect_stdout(position_output):
                            try:
                                stager.find_observation_by_position(
                                    "ALL",
                                    target_coordinates.ra.deg,
                                    target_coordinates.dec.deg,
                                    TARGET_COORDINATE_MATCH_RADIUS_DEG,
                                    0,
                                    field["freq_min_mhz"],
                                    field["freq_max_mhz"],
                                )
                            except SystemExit:
                                # The current stager exits on multiple positional
                                # matches, after printing each SAS ID and SAPI.
                                pass
                        print(position_output.getvalue())
                        position_matches = parse_position_search_output(
                            position_output.getvalue()
                        )
                        if not position_matches:
                            raise ValueError(
                                "Position search found no SAS ID/SAPI matches for "
                                f"{field['target_name']!r}."
                            )
                        exact_sasid_matches = [
                            match
                            for match in position_matches
                            if match[0] == database_target_sasid
                        ]
                        candidate_matches = exact_sasid_matches or position_matches
                        selected_sasid, selected_sapid, separation_deg = min(
                            candidate_matches, key=lambda match: match[2]
                        )
                        print(
                            f"Using position match SAS ID {selected_sasid} "
                            f"with SAPI {selected_sapid} "
                            f"({separation_deg:.6f} deg away)."
                        )
                        stager.find_observation_by_sasid(
                            "ALL",
                            selected_sasid,
                            selected_sapid,
                            field["freq_min_mhz"],
                            field["freq_max_mhz"],
                        )
                        if str(stager.obsid) != selected_sasid:
                            raise ValueError(
                                f"SAS-ID staging resolved {stager.obsid!r}, expected "
                                f"{selected_sasid!r}."
                            )
                        if str(stager.sapid) != selected_sapid:
                            raise ValueError(
                                f"SAS-ID staging resolved SAPI {stager.sapid!r}, "
                                f"expected {selected_sapid!r}."
                            )
                    else:
                        stager.find_observation_by_sasid(
                            "ALL",
                            field["sas_id_target"],
                            None,
                            field["freq_min_mhz"],
                            field["freq_max_mhz"],
                        )
                        if stager.sapid is None:
                            usable_saps = [
                                sap
                                for sap in stager.target.subArrayPointings
                                if sap.numberOfCorrelatedDataProducts > 1
                            ]
                            if len(usable_saps) > 1:
                                raise ValueError(
                                    f"Target name {field['target_name']!r} is not a "
                                    "coordinate, and observation "
                                    f"{field['sas_id_target']} has {len(usable_saps)} "
                                    "usable SAPs. Provide coordinates to select a beam."
                                )
                except SystemExit as err:
                    raise AirflowFailException(
                        "flocs-lta could not resolve a unique observation for "
                        f"{field['target_name']} ({field['sas_id_target']})."
                    ) from err
                except ValueError as err:
                    raise AirflowFailException(
                        f"Could not select a target beam for "
                        f"{field['target_name']} ({field['sas_id_target']}): {err}"
                    ) from err
                if stage_calibrators:
                    stager.find_nearest_calibrators(2, 120, 168)
                    CURRENT_DB.set_field_downloading(
                        field["target_name"], database_target_sasid
                    )
                    stage_id_calibrators = stager.stage_calibrators()
                if stage_target:
                    if not stage_calibrators:
                        CURRENT_DB.set_field_downloading(
                            field["target_name"], database_target_sasid
                        )
                    stage_id_target = stager.stage_target()
            else:
                return field

            calibrator_staged = False
            target_staged = False
            calibrator_downloaded = False
            schedule_tries_cal = 0
            schedule_tries_tar = 0
            while True:
                if not calibrator_downloaded:
                    if (
                        get_status(stage_id_calibrators)
                        == STAGING_STATUS.partial_success
                    ):
                        if schedule_tries_cal < MAX_RESCHEDULES_CALIBRATOR:
                            print(
                                f"Partial success for calibrator; rescheduling {MAX_RESCHEDULES_CALIBRATOR - schedule_tries_cal} more times."
                            )
                            reschedule(stage_id_calibrators)
                            schedule_tries_cal += 1
                            continue
                    if len(get_surls_online(stage_id_calibrators)) >= int(
                        ACCEPTED_ONLINE_FRACTION
                        * len(get_surls_requested(stage_id_calibrators))
                    ):
                        calibrator_staged = True
                    if calibrator_staged and not calibrator_downloaded:
                        dl_path = os.path.join(
                            DATA_DIR, field["target_name"], "calibrator"
                        )
                        cmd = f"flocs-lta download --outdir {dl_path} {stage_id_calibrators}"
                        with (
                            open(
                                f"log_download_calibrators_{field['target_name']}.txt",
                                "w+",
                            ) as f_out,
                            open(
                                f"log_download_calibrators_{field['target_name']}_err.txt",
                                "w+",
                            ) as f_err,
                        ):
                            proc = subprocess.run(
                                cmd, shell=True, text=True, stdout=f_out, stderr=f_err
                            )
                            if not proc.returncode:
                                calibrator_downloaded = True
                            else:
                                raise RuntimeError

                if not target_downloaded:
                    if get_status(stage_id_target) == STAGING_STATUS.partial_success:
                        if schedule_tries_tar < MAX_RESCHEDULES_TARGET:
                            print(
                                f"Partial success for target; rescheduling {MAX_RESCHEDULES_TARGET - schedule_tries_tar} more times."
                            )
                            reschedule(stage_id_target)
                            schedule_tries_tar += 1
                            continue
                    if len(get_surls_online(stage_id_target)) >= int(
                        ACCEPTED_ONLINE_FRACTION
                        * len(get_surls_requested(stage_id_target))
                    ):
                        target_staged = True
                    if target_staged and not target_downloaded:
                        dl_path = os.path.join(DATA_DIR, field["target_name"], "target")
                        cmd = f"flocs-lta download --outdir {dl_path} {stage_id_target}"
                        with (
                            open(
                                f"log_download_target_{field['target_name']}.txt",
                                "w+",
                            ) as f_out,
                            open(
                                f"log_download_target_{field['target_name']}_err.txt",
                                "w+",
                            ) as f_err,
                        ):
                            proc = subprocess.run(
                                cmd, shell=True, text=True, stdout=f_out, stderr=f_err
                            )
                            if not proc.returncode:
                                actual_sasid = str(stager.obsid)
                                CURRENT_DB.update_target_sas_id(
                                    database_target_sasid, actual_sasid
                                )
                                field["sas_id_target"] = actual_sasid
                                CURRENT_DB.set_status_downloaded(
                                    field["target_name"],
                                    "target",
                                    actual_sasid,
                                )
                                target_downloaded = True
                            else:
                                raise RuntimeError
                if calibrator_downloaded and target_downloaded:
                    CURRENT_DB.update_target_sas_id(database_target_sasid, actual_sasid)
                    field["sas_id_target"] = actual_sasid
                    break
                time.sleep(60)
            return field

    @task
    def run_linc_calibrator1(field):
        field = dict(CURRENT_DB.get_db_columns(field["sas_id_target"])[0])
        if not field["sas_id_calibrator1"]:
            raise AirflowSkipException("Calibrator 1 does not exist, skipping.")
        if field["status_calibrator1"] == PIPELINE_STATUS.finished.value:
            print(
                f"Flux density calibrator {field['sas_id_calibrator1']} for observation {field['target_name']} {field['sas_id_target']} already processed."
            )
            return field
        else:
            if CWL_RUNNER_LINC_CALIBRATOR == "cwltool":
                run_linc_calibrator_cwltool(field, calibrator_field=1, db=CURRENT_DB)
            elif CWL_RUNNER_LINC_CALIBRATOR == "toil":
                run_linc_calibrator_toil(field, calibrator_field=1, db=CURRENT_DB)
            else:
                raise RuntimeError("Invalid CWL runner specified.")
        return field

    @task
    def run_linc_calibrator2(field):
        print(field)
        field = dict(CURRENT_DB.get_db_columns(field["sas_id_target"])[0])
        if not field["sas_id_calibrator2"]:
            raise AirflowSkipException("Calibrator 2 does not exist, skipping.")
        if field["status_calibrator2"] == PIPELINE_STATUS.finished.value:
            print(
                f"Flux density calibrator {field['sas_id_calibrator2']} for observation {field['target_name']} {field['sas_id_target']} already processed."
            )
            return field
        else:
            if CWL_RUNNER_LINC_CALIBRATOR == "cwltool":
                run_linc_calibrator_cwltool(field, calibrator_field=2, db=CURRENT_DB)
            elif CWL_RUNNER_LINC_CALIBRATOR == "toil":
                run_linc_calibrator_toil(field, calibrator_field=2, db=CURRENT_DB)
            else:
                raise RuntimeError("Invalid CWL runner specified.")
        return field

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def select_best_calibrator(field, result1, result2):
        field = dict(CURRENT_DB.get_db_columns(field["sas_id_target"])[0])
        # Just in case we are out of sync with the database (could happen on e.g. manually marking success).
        result1 = field if field["sas_id_calibrator1"] is not None else None
        result2 = field if field["sas_id_calibrator2"] is not None else None
        if (not result1) and (not result2):
            raise AirflowFailException("No successful calibrators")

        if result1 and (not result2):
            print("Only cal 1 succeeded, continuing with that")
            if result1["status_calibrator1"] == PIPELINE_STATUS.finished.value:
                CURRENT_DB.set_final_calibrator(
                    result1["target_name"],
                    result1["sas_id_target"],
                    result1["sas_id_calibrator1"],
                )
                return result1
            else:
                raise AirflowFailException("Calibrator 1 failed.")
        elif (not result1) and result2:
            print("Only cal 2 succeeded, continuing with that")
            CURRENT_DB.set_final_calibrator(
                result2["target_name"],
                result2["sas_id_target"],
                result2["sas_id_calibrator2"],
            )
            return result2
        elif result1 and result2:
            cal_template = pathlib.Path(FLUX_CALIBRATOR_TEMPLATE)
            if not cal_template.is_file():
                cal = random.randint(1, 2)
                print(
                    f"No flux density calibrator template found. Randomly selected calibrator{cal}"
                )
                if cal == 1:
                    CURRENT_DB.set_final_calibrator(
                        result1["target_name"],
                        result1["sas_id_target"],
                        result1["sas_id_calibrator1"],
                    )
                    return result1
                elif cal == 2:
                    CURRENT_DB.set_final_calibrator(
                        result2["target_name"],
                        result2["sas_id_target"],
                        result2["sas_id_calibrator2"],
                    )
                    return result2
            else:
                outdir = os.path.join(OUTPUT_DIR, result1["target_name"])
                calibrator1_path = get_most_recent_run(
                    outdir, result1["sas_id_calibrator1"], "LINC_calibrator"
                )
                calibrator1_solutions = (
                    calibrator1_path / "results_LINC_calibrator" / "cal_solutions.h5"
                )

                calibrator2_path = get_most_recent_run(
                    outdir, result2["sas_id_calibrator2"], "LINC_calibrator"
                )
                calibrator2_solutions = (
                    calibrator2_path / "results_LINC_calibrator" / "cal_solutions.h5"
                )
                assess_cal1 = assess_and_compare(
                    FLUX_CALIBRATOR_TEMPLATE,
                    [calibrator1_solutions],
                )
                assess_cal2 = assess_and_compare(
                    FLUX_CALIBRATOR_TEMPLATE,
                    [calibrator2_solutions],
                )
                score1 = assess_cal1[0]["score"]
                score2 = assess_cal2[0]["score"]
                print(f"Calibrator 1 score: {score1}")
                print(f"Calibrator 2 score: {score2}")
                match score1 <= score2:
                    case True:
                        print("Best score for calibrator1")
                        CURRENT_DB.set_final_calibrator(
                            result1["target_name"],
                            result1["sas_id_target"],
                            result1["sas_id_calibrator1"],
                        )
                        return result1
                    case False:
                        print("Best score for calibrator2")
                        CURRENT_DB.set_final_calibrator(
                            result2["target_name"],
                            result2["sas_id_target"],
                            result2["sas_id_calibrator2"],
                        )
                        return result2
        else:
            raise AirflowFailException("No calibrators succeeded; stopping processing.")

    @task
    def run_linc_target(field):
        field = dict(CURRENT_DB.get_db_columns(field["sas_id_target"])[0])
        if (field["status_target"] == PIPELINE_STATUS.finished.value) or (
            field["status_target"] == PIPELINE_STATUS.processing.value
        ):
            return field
        else:
            if CWL_RUNNER_LINC_TARGET == "cwltool":
                run_linc_target_cwltool(field, CURRENT_DB)
            elif CWL_RUNNER_LINC_TARGET == "toil":
                run_linc_target_toil(field, CURRENT_DB)
            else:
                raise RuntimeError("Invalid CWL runner specified.")
        return field

    @task
    def validate_linc_target(field):
        return field

    @task(retries=0, retry_delay=datetime.timedelta(seconds=5))
    def run_vlbi_delay(field):
        field = dict(CURRENT_DB.get_db_columns(field["sas_id_target"])[0])
        if field["status_vlbi_delay"] == PIPELINE_STATUS.finished.value:
            return field
        else:
            if CWL_RUNNER_PILOT_DELAY == "cwltool":
                run_pilot_delay_cwltool(field, CURRENT_DB, mode="single_target")
            elif CWL_RUNNER_PILOT_DELAY == "toil":
                run_pilot_delay_toil(field, CURRENT_DB, mode="single_target")
            else:
                raise RuntimeError("Invalid CWL runner specified.")
        return field

    @task
    def run_vlbi_ddcal(field):
        field = dict(CURRENT_DB.get_db_columns(field["sas_id_target"])[0])
        if (field["status_vlbi_dd"] == PIPELINE_STATUS.finished.value) or (
            field["status_vlbi_dd"] == PIPELINE_STATUS.processing.value
        ):
            return field
        else:
            if CWL_RUNNER_PILOT_DDCAL == "cwltool":
                run_pilot_ddcal_cwltool(field, CURRENT_DB, mode="single_target")
            elif CWL_RUNNER_PILOT_DDCAL == "toil":
                run_pilot_ddcal_toil(field, CURRENT_DB, mode="single_target")
            else:
                raise RuntimeError("Invalid CWL runner specified.")
        return field

    proceed = check_fields()
    get_field = get_unprocessed_target()
    field = download_field(get_field)
    result_cal1 = run_linc_calibrator1(field)
    result_cal2 = run_linc_calibrator2(field)
    best_cal = select_best_calibrator(field, result_cal1, result_cal2)
    result_targ = run_linc_target(best_cal)
    linc_is_valid = validate_linc_target(result_targ)
    result_vlbi_delay = run_vlbi_delay(linc_is_valid)

    proceed >> get_field
    await_approval_delay = PythonSensor(
        task_id="approve_delay",
        python_callable=get_approval,
        poke_interval=60,
        timeout=86400 * 7,
        mode="poke",
        op_args=[result_vlbi_delay, "vlbi_delay", NEEDS_MANUAL_APPROVAL_DELAY],
    )
    result_vlbi_dd = run_vlbi_ddcal(result_vlbi_delay)

    (await_approval_delay >> result_vlbi_dd)


pilot_single_target()

from enum import Enum
from flocs_processing.db_utils import PIPELINE_STATUS, FlocsDB
from flocs_processing.flocs_processing import FIELD_STATUS, get_target_products
from flocs_processing.pipeline_runners import (
    record_step_execution,
    get_most_recent_run,
    get_ddf_job_id_from_log,
    get_ddf_rundir_from_log,
    ddf_restart_attempted,
    poll_ddf_job,
    run_linc_calibrator_cwltool,
    run_linc_calibrator_toil,
    run_linc_target_cwltool,
    run_linc_target_toil,
    run_pilot_delay_cwltool,
    run_pilot_delay_toil,
    run_pilot_ddcal_cwltool,
    run_pilot_ddcal_toil,
    run_pilot_facet_imaging_toil,
    run_pilot_facet_subtract_toil,
    run_pilot_intermediate_image_toil,
    run_pilot_process_ddf_toil,
    run_prepare_ddf,
    run_prepare_ddf_subtract,
    launch_ddf_pipeline,
)

import configparser
import datetime
import getpass
import math
import oracledb
import os
import pathlib
import random
import socket
import sqlite3
import subprocess
import time

from airflow.exceptions import AirflowFailException
from airflow.sdk import dag, task, get_current_context
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk.exceptions import AirflowSkipException
from airflow.task.trigger_rule import TriggerRule

try:
    from flocs_lta.lta_search import ObservationStager
    from awlofar.main.aweimports import FileObject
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


def record_run_success(context):
    CURRENT_DB.record_run_end(f"{context['dag'].dag_id}:{context['run_id']}")


def record_run_failure(context):
    CURRENT_DB.record_run_end(
        f"{context['dag'].dag_id}:{context['run_id']}",
        str(context.get("exception") or context["reason"]),
    )


@dag(max_active_runs=4, on_success_callback=record_run_success, on_failure_callback=record_run_failure)
def ilotss():
    @task
    def get_unprocessed_target():
        conf = get_current_context()["dag_run"].conf or {}
        obsid = str(conf.get("sas_id_target") or "")
        rows = CURRENT_DB.get_db_columns(obsid, intent="vlbi-widefield")
        if obsid and not rows:
            raise AirflowFailException(f"Requested target {obsid} is not in the processing database.")
        field = None
        for dbrow in rows:
            is_processing = False
            row = dict(dbrow)
            if row["status"] == FIELD_STATUS.downloading.value:
                is_processing = True
                break
            status_keys = filter(lambda x: x.startswith("status_"), row.keys())
            for key in status_keys:
                if row[key] == PIPELINE_STATUS.processing.value:
                    is_processing = True
                    break
            if not is_processing:
                # Only select a field if nothing is processing it.
                field = row
                break
        if not field:
            if obsid:
                raise AirflowFailException(f"Requested target {obsid} is already downloading or processing.")
            raise AirflowSkipException("No unprocessed fields found.")
        if conf.get("target_name") and field["target_name"] != conf["target_name"]:
            raise AirflowFailException("Requested target name and SAS ID do not match.")
        context = get_current_context()
        CURRENT_DB.record_run_start(
            field["target_name"], field["sas_id_target"],
            f"{context['dag'].dag_id}:{context['dag_run'].run_id}",
            cluster=parser["DEFAULT"].get("PROCESSING_CLUSTER") or os.getenv("SLURM_CLUSTER_NAME") or None,
            user=getpass.getuser(), host=socket.gethostname(),
            input_location=os.path.join(DATA_DIR, field["target_name"]),
            work_directory=PROCESSING_DIR,
            output_location=os.path.join(OUTPUT_DIR, field["target_name"]),
        )
        print(field["target_name"])
        return field

    @task.short_circuit
    def check_fields():
        conf = get_current_context()["dag_run"].conf or {}
        obsid = str(conf.get("sas_id_target") or "")
        fields = CURRENT_DB.get_db_columns(obsid, intent="vlbi-widefield")
        if obsid and not fields:
            raise AirflowFailException(f"Requested target {obsid} is not in the processing database.")
        return bool(fields)

    @task
    def download_field(field):
        ACCEPTED_ONLINE_FRACTION = 0.95
        MAX_RESCHEDULES_CALIBRATOR = 3
        MAX_RESCHEDULES_TARGET = 3
        if field["downloaded"]:
            return field
        else:
            CURRENT_DB.set_field_downloading(
                field["target_name"], field["sas_id_target"]
            )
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
                stager = ObservationStager(get_surls=False)
                stager.find_observation_by_sasid("ALL", field["sas_id_target"])
                if stage_calibrators:
                    stager.get_surls = True
                    stager.find_nearest_calibrators(2, 120, 168)
                    stage_id_calibrators = stager.stage_calibrators()
                if stage_target:
                    _, products = get_target_products(
                        stager, field["target_name"], field["sas_id_target"],
                        field["freq_min_mhz"], field["freq_max_mhz"],
                    )
                    stager.target_uris = set()
                    for product in products:
                        archive_file = ((FileObject.data_object == product) & (FileObject.isValid > 0)).max("creation_date")
                        stager.target_uris.add(archive_file.URI)
                    with open(f"srms_{field['sas_id_target']}.txt", "w") as request:
                        for uri in sorted(stager.target_uris):
                            request.write(uri + "\n")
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
                    target_status = get_status(stage_id_target)
                    if target_status in (STAGING_STATUS.failed, STAGING_STATUS.aborted):
                        CURRENT_DB.set_field_failed(
                            field["target_name"], field["sas_id_target"]
                        )
                        raise AirflowFailException(
                            f"Target staging {stage_id_target}: {target_status}."
                        )
                    if target_status == STAGING_STATUS.partial_success:
                        if schedule_tries_tar < MAX_RESCHEDULES_TARGET:
                            print(
                                f"Partial success for target; rescheduling {MAX_RESCHEDULES_TARGET - schedule_tries_tar} more times."
                            )
                            reschedule(stage_id_target)
                            schedule_tries_tar += 1
                            continue
                    if len(get_surls_online(stage_id_target)) >= math.ceil(
                        ACCEPTED_ONLINE_FRACTION
                        * len(get_surls_requested(stage_id_target))
                    ):
                        target_staged = True
                    elif target_status in (STAGING_STATUS.success, STAGING_STATUS.partial_success):
                        CURRENT_DB.set_field_failed(
                            field["target_name"], field["sas_id_target"]
                        )
                        raise AirflowFailException(
                            f"Target staging {stage_id_target} finished below {ACCEPTED_ONLINE_FRACTION:.0%} availability."
                        )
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
                                CURRENT_DB.set_status_downloaded(
                                    field["target_name"],
                                    "target",
                                    field["sas_id_target"],
                                )
                                target_downloaded = True
                            else:
                                raise RuntimeError
                if calibrator_downloaded and target_downloaded:
                    num_downloaded_targ = len(
                        list(pathlib.Path(target_full_path).glob("*.MS"))
                    )
                    CURRENT_DB.set_field_downloaded(
                        field["target_name"], field["sas_id_target"], num_downloaded_targ
                    )
                    CURRENT_DB.set_field_processing(
                        field["target_name"], field["sas_id_target"]
                    )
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
            with record_step_execution(field, "calibrator1", CURRENT_DB):
                if CWL_RUNNER_LINC_CALIBRATOR == "cwltool":
                    run_linc_calibrator_cwltool(field, calibrator_field=1, db=CURRENT_DB)
                elif CWL_RUNNER_LINC_CALIBRATOR == "toil":
                    run_linc_calibrator_toil(field, calibrator_field=1, db=CURRENT_DB)
                else:
                    raise RuntimeError("Invalid CWL runner specified.")
        return field

    @task
    def run_linc_calibrator2(field):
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
    def select_best_calibrator(result1, result2):
        if result1 and (not result2):
            print("Only cal 1 succeeded, continuing with that")
            CURRENT_DB.set_final_calibrator(
                result1["target_name"],
                result1["sas_id_target"],
                result1["sas_id_calibrator1"],
            )
            return result1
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
        if field["status_target"] == PIPELINE_STATUS.finished.value:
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
                run_pilot_delay_cwltool(field, CURRENT_DB, mode="widefield")
            elif CWL_RUNNER_PILOT_DELAY == "toil":
                run_pilot_delay_toil(field, CURRENT_DB, mode="widefield")
            else:
                raise RuntimeError("Invalid CWL runner specified.")
        return field

    @task
    def run_ddf_pipeline(field):
        field = dict(CURRENT_DB.get_db_columns(field["sas_id_target"])[0])
        if field["status_ddf"] == PIPELINE_STATUS.processing.value:
            print(
                f"ddf-pipeline for {field['target_name']} {field['sas_id_target']} should be running, attempting to resume polling..."
            )
            try:
                jobid = get_ddf_job_id_from_log(field)
            except RuntimeError as error:
                raise AirflowFailException(str(error)) from error

            status = poll_ddf_job(jobid, field)
            if status == "COMPLETED":
                CURRENT_DB.set_status_finished(
                    field["target_name"],
                    "ddf",
                    field["sas_id_target"],
                )
                return field

            if ddf_restart_attempted(field):
                raise RuntimeError(
                    f"DDF-pipeline restart for {field['target_name']} {field['sas_id_target']} "
                    f"failed with status {status}."
                )

            try:
                rundir = get_ddf_rundir_from_log(field)
            except RuntimeError as error:
                raise AirflowFailException(str(error)) from error
            launch_ddf_pipeline(field, CURRENT_DB, restart=True, rundir=rundir)
            return field
        if field["status_ddf"] == PIPELINE_STATUS.finished.value:
            return field
        else:
            launch_ddf_pipeline(field, CURRENT_DB)
            return field

    @task
    def run_ddf_subtract(field):
        field = dict(CURRENT_DB.get_db_columns(field["sas_id_target"])[0])
        if field["status_vlbi_ddf_subtract"] == PIPELINE_STATUS.finished.value:
            return field
        else:
            run_pilot_process_ddf_toil(field, CURRENT_DB)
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
                run_pilot_ddcal_cwltool(field, CURRENT_DB, mode="widefield")
            elif CWL_RUNNER_PILOT_DDCAL == "toil":
                run_pilot_ddcal_toil(field, CURRENT_DB, mode="widefield")
            else:
                raise RuntimeError("Invalid CWL runner specified.")
        return field

    @task
    def prepare_ddf(field):
        mses_averaged = run_prepare_ddf(field, CURRENT_DB)
        if mses_averaged:
            return field
        else:
            raise RuntimeError("No averaged MSes for ddf-pipeline found.")

    @task
    def prepare_ddf_subtract(field):
        mses_delay_corrected = run_prepare_ddf_subtract(field, CURRENT_DB)
        if mses_delay_corrected:
            return field
        else:
            raise RuntimeError("No delay-corrected MSes for ddf subtract found.")

    @task
    def run_vlbi_image_intermediate(field):
        field = dict(CURRENT_DB.get_db_columns(field["sas_id_target"])[0])
        if field["status_vlbi_intermediate_img"] == PIPELINE_STATUS.finished.value:
            return field
        else:
            run_pilot_intermediate_image_toil(field, CURRENT_DB)
        return field

    @task
    def run_vlbi_facet_subtract(field):
        field = dict(CURRENT_DB.get_db_columns(field["sas_id_target"])[0])
        if field["status_vlbi_facet_subtract"] == PIPELINE_STATUS.finished.value:
            return field
        else:
            run_pilot_facet_subtract_toil(field, CURRENT_DB)
        return field

    @task
    def run_vlbi_facet_imaging_6p0(field):
        field = dict(CURRENT_DB.get_db_columns(field["sas_id_target"])[0])
        if field["status_vlbi_facet_imaging"] == PIPELINE_STATUS.finished.value:
            return field
        else:
            run_pilot_facet_imaging_toil(field, CURRENT_DB, resolution=6.0)
        return field

    @task
    def run_vlbi_facet_imaging_3p0(field):
        field = dict(CURRENT_DB.get_db_columns(field["sas_id_target"])[0])
        if field["status_vlbi_facet_imaging"] == PIPELINE_STATUS.finished.value:
            return field
        else:
            run_pilot_facet_imaging_toil(field, CURRENT_DB, resolution=3.0)
        return field

    @task
    def run_vlbi_facet_imaging_1p5(field):
        field = dict(CURRENT_DB.get_db_columns(field["sas_id_target"])[0])
        if field["status_vlbi_facet_imaging"] == PIPELINE_STATUS.finished.value:
            return field
        else:
            run_pilot_facet_imaging_toil(field, CURRENT_DB, resolution=1.5)
        return field

    @task
    def run_vlbi_facet_imaging_0p6(field):
        field = dict(CURRENT_DB.get_db_columns(field["sas_id_target"])[0])
        if field["status_vlbi_facet_imaging"] == PIPELINE_STATUS.finished.value:
            return field
        else:
            run_pilot_facet_imaging_toil(field, CURRENT_DB, resolution=0.6)
        return field

    @task
    def run_vlbi_facet_imaging_0p3(field):
        field = dict(CURRENT_DB.get_db_columns(field["sas_id_target"])[0])
        if field["status_vlbi_facet_imaging"] == PIPELINE_STATUS.finished.value:
            return field
        else:
            run_pilot_facet_imaging_toil(field, CURRENT_DB, resolution=0.3)
        return field

    proceed = check_fields()
    get_field = get_unprocessed_target()
    field = download_field(get_field)
    result_cal1 = run_linc_calibrator1(field)
    result_cal2 = run_linc_calibrator2(field)
    best_cal = select_best_calibrator(result_cal1, result_cal2)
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
    result_prepare_ddf = prepare_ddf(result_vlbi_delay)
    result_ddf = run_ddf_pipeline(result_prepare_ddf)
    result_prepare_ddf_subtract = prepare_ddf_subtract(result_vlbi_delay)
    result_ddf_subtract = run_ddf_subtract(result_prepare_ddf_subtract)
    result_vlbi_dd = run_vlbi_ddcal(result_ddf_subtract)
    result_vlbi_interm_img = run_vlbi_image_intermediate(result_vlbi_dd)
    result_vlbi_facet_subtract = run_vlbi_facet_subtract(result_vlbi_interm_img)
    _result_vlbi_facet_img_6p0 = run_vlbi_facet_imaging_6p0(result_vlbi_facet_subtract)
    _result_vlbi_facet_img_3p0 = run_vlbi_facet_imaging_3p0(result_vlbi_facet_subtract)
    _result_vlbi_facet_img_1p5 = run_vlbi_facet_imaging_1p5(result_vlbi_facet_subtract)
    _result_vlbi_facet_img_0p6 = run_vlbi_facet_imaging_0p6(result_vlbi_facet_subtract)
    _result_vlbi_facet_img_0p3 = run_vlbi_facet_imaging_0p3(result_vlbi_facet_subtract)

    await_approval_delay >> [result_prepare_ddf, result_prepare_ddf_subtract]

    [result_prepare_ddf_subtract, result_ddf] >> result_ddf_subtract >> result_vlbi_dd


ilotss()

import configparser
import csv
import math
import os
import pathlib
import re
import shlex
import statistics
import subprocess
import time
from contextlib import contextmanager
from contextvars import ContextVar
from itertools import pairwise

from airflow.exceptions import AirflowFailException
from airflow.sdk import get_current_context
from autoPILOT.monitoring_utils.slurm import (
    get_log_job_profiles,
    get_resource_summary,
    run_with_job_tracking,
)
from losoto.h5parm import h5parm

from flocs_processing.db_utils import PIPELINE_STATUS, FlocsDB

# Need to think of a way to centralise this and not read multiple times here and in the DAG
if "FLOCS_AIRFLOW_CONFIG" not in os.environ:
    if not pathlib.Path(os.path.expandvars("$HOME/.flocs_airflow.cfg")).is_file():
        raise RuntimeError(
            "FLOCS_AIRFLOW_CONFIG environment variable not set and no $HOME/.flocs_airflow.cfg exists. Please create a valid configuration file."
        )
    else:
        CONFIG_FILE = os.path.expandvars("$HOME/.flocs_airflow.cfg")
else:
    CONFIG_FILE = os.getenv("FLOCS_AIRFLOW_CONFIG") or ""

parser = configparser.ConfigParser()
parser.optionxform = str  # ty: ignore[invalid-assignment]
with open(CONFIG_FILE, "r") as config:
    parser.read_string("[DEFAULT]\n" + config.read())

print("Config summary:")
for k, v in parser["DEFAULT"].items():
    print(f"{k}: {v}")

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
# The active launch recorder lets runners keep their existing call signatures.
_STEP_RECORDER = ContextVar("flocs_step_recorder", default=None)


@contextmanager
def record_step_execution(field, identifier: str, db: FlocsDB, *, metadata=None):
    """Record one step attempt, including failures and submitted-job resources."""
    context = get_current_context()
    run_id = f"{context['dag'].dag_id}:{context['run_id']}"
    db.record_step(
        field["sas_id_target"],
        identifier,
        PIPELINE_STATUS.processing.value,
        run_id,
        metadata={
            "field_name": field["target_name"],
            **(metadata or {}),
            "airflow_task_try_number": context["ti"].try_number,
        },
    )
    submitted_job_ids = []
    logs = []

    def record_job_submission(job_id: str):
        # Save IDs as they arrive, without starting another attempt.
        submitted_job_ids.append(job_id)
        db.record_step(
            field["sas_id_target"],
            identifier,
            PIPELINE_STATUS.processing.value,
            run_id,
            update_only=True,
            execution={
                "slurm_jobs": [{"slurm_job_id": item} for item in submitted_job_ids]
            },
        )

    def record_launch(cmd, stdout, stderr, launch_metadata):
        # These files have already been opened for this launch, replacing any old logs.
        logs.extend([pathlib.Path(stdout.name), pathlib.Path(stderr.name)])
        # Known --option value flags take their value from the following token.
        options = dict(pairwise(shlex.split(cmd)))
        requested = {
            key: options[flag]
            for flag, key in (
                ("--slurm-account", "slurm_account"),
                ("--slurm-queue", "slurm_partition"),
            )
            if flag in options
        }
        if "--slurm-cores" in options:
            requested["cpu_count"] = int(options["--slurm-cores"])
        execution = {"launch_resource_requests": requested}
        if "--runner" in options:
            execution["workflow_runner"] = options["--runner"]
        db.record_step(
            field["sas_id_target"],
            identifier,
            PIPELINE_STATUS.processing.value,
            run_id,
            update_only=True,
            metadata=launch_metadata,
            execution=execution,
        )
        return record_job_submission

    # Activate recording for this step, then restore the preceding scope on exit.
    token = _STEP_RECORDER.set(record_launch)
    status = PIPELINE_STATUS.error.value
    failure_message = None
    try:
        yield
        status = PIPELINE_STATUS.finished.value
    except BaseException as error:
        failure_message = str(error) or type(error).__name__
        raise
    finally:
        _STEP_RECORDER.reset(token)
        # Recover IDs from the final logs if tracking was interrupted before reading them.
        jobs = get_log_job_profiles(logs, known_job_ids=submitted_job_ids)
        db.record_step(
            field["sas_id_target"],
            identifier,
            status,
            run_id,
            metadata={"failure_message": failure_message}
            if failure_message is not None
            else None,
            execution={
                "slurm_jobs": jobs,
                "step_resource_summary": get_resource_summary(jobs),
            },
        )


def run_step_command(cmd, *, stdout, stderr, metadata=None):
    """Use the active step to record a launch, or retain the original subprocess call."""
    record_launch = _STEP_RECORDER.get()
    if record_launch is None:
        return subprocess.run(
            cmd, shell=True, text=True, stdout=stdout, stderr=stderr, check=False
        )
    on_job_submitted = record_launch(cmd, stdout, stderr, metadata)
    return run_with_job_tracking(cmd, stdout, stderr, on_job_submitted)


def get_most_recent_run(searchpath: str, sas_id: str, pipeline: str) -> pathlib.Path:
    rundirs = pathlib.Path(searchpath)
    rundirs_sorted = sorted(rundirs.iterdir())
    if pipeline:
        rundirs_sorted_filtered = [
            d
            for d in rundirs_sorted
            if ((sas_id in d.parts[-1]) and (pipeline in d.parts[-1])) and d.is_dir()
        ]
    else:
        rundirs_sorted_filtered = [d for d in rundirs_sorted if sas_id in d.parts[-1]]
    try:
        rundir_final = rundirs_sorted_filtered[-1].absolute()
        return rundir_final
    except IndexError:
        print(f"No {pipeline} run for {sas_id} found")
        raise RuntimeError(f"No {pipeline} run for {sas_id} found")


def get_delay_solution(outdir: str, sas_id: str) -> pathlib.Path:
    run = get_most_recent_run(outdir, f"L{sas_id}_", "VLBI_delay-calibration")
    results = run / "results_VLBI_delay-calibration"
    solutions = list(results.glob("merged*selfcalcycle???_linearfulljones*.h5"))
    if len(solutions) != 1:
        raise AirflowFailException(f"Expected one final delay solution in {results}.")
    return solutions[0]


def read_validation_scores(path: pathlib.Path) -> dict[str, list[float | None]]:
    """Read scores for sources that passed DD validation."""
    with path.open(newline="") as stream:
        reader = csv.DictReader(stream)
        reader.fieldnames = [name.lower() for name in reader.fieldnames or []]
        rows = list(reader)
    rows = [
        row
        for row in rows
        if row["accept_image"].lower() == "true"
        and row["accept_solutions"].lower() == "true"
    ]
    scores = {}
    for row in rows:
        values = []
        for key in ("phase_score", "amp_score"):
            value = float(row[key]) if row.get(key) else None
            values.append(value if value is not None and math.isfinite(value) else None)
        scores[row["source_id"]] = values
    return scores


def get_dd_calibrator_scores(
    validation: pathlib.Path,
) -> tuple[
    int,
    float | None,
    float | None,
    float | None,
    float | None,
    float | None,
    float | None,
]:
    """Return the accepted DD count and min, max and median phase and amplitude scores."""
    scores = read_validation_scores(validation)

    phase_scores = [phase for phase, _ in scores.values() if phase is not None]
    phase_min = min(phase_scores, default=None)
    phase_max = max(phase_scores, default=None)
    phase_median = statistics.median(phase_scores) if phase_scores else None

    amp_scores = [amp for _, amp in scores.values() if amp is not None]
    amp_min = min(amp_scores, default=None)
    amp_max = max(amp_scores, default=None)
    amp_median = statistics.median(amp_scores) if amp_scores else None

    return len(scores), phase_min, phase_max, phase_median, amp_min, amp_max, amp_median


def _ddf_pipeline_log_paths(field) -> tuple[pathlib.Path, pathlib.Path]:
    logsdir = pathlib.Path(OUTPUT_DIR) / field["target_name"] / "logs"
    prefix = f"log_DDF-pipeline_{field['target_name']}_{field['sas_id_target']}"
    return logsdir / f"{prefix}.txt", logsdir / f"{prefix}_err.txt"


def get_ddf_job_id_from_log(field) -> str:
    stdout_log, _ = _ddf_pipeline_log_paths(field)
    if not stdout_log.is_file():
        raise RuntimeError(f"DDF-pipeline log not found: {stdout_log}")
    log_contents = stdout_log.read_text(errors="replace")
    job_ids = re.findall(r"Submitted batch job\s+(\d+)", log_contents)
    if not job_ids:
        raise RuntimeError(f"Failed to recover DDF-pipeline job id from {stdout_log}")
    return job_ids[-1]


def get_ddf_rundir_from_log(field) -> pathlib.Path:
    stdout_log, stderr_log = _ddf_pipeline_log_paths(field)
    log_contents = "\n".join(
        path.read_text(errors="replace")
        for path in (stdout_log, stderr_log)
        if path.is_file()
    )
    rundirs = []
    for line in log_contents.splitlines():
        running_match = re.search(r"Running DDF-pipeline under \S+ in (.+?)\s*$", line)
        if running_match:
            rundirs.append((running_match.group(1).strip(), False))
        restart_match = re.search(
            r"Attempting to restart existing run from (.+?)\s*$", line
        )
        if restart_match:
            rundirs.append((restart_match.group(1).strip(), True))

    for raw_rundir, from_restart_log in reversed(rundirs):
        candidates = [raw_rundir]
        if from_restart_log and raw_rundir.endswith("."):
            candidates.append(raw_rundir[:-1])
        for candidate in candidates:
            rundir = pathlib.Path(candidate).expanduser()
            if rundir.is_dir():
                return rundir.resolve()

    raise RuntimeError(
        f"Could not recover an existing DDF-pipeline working directory from "
        f"{stdout_log} or {stderr_log}"
    )


def ddf_restart_attempted(field) -> bool:
    stdout_log, _ = _ddf_pipeline_log_paths(field)
    if not stdout_log.is_file():
        return False
    return "DDF_RESTART_ATTEMPT rundir=" in stdout_log.read_text(errors="replace")


def poll_ddf_job(jobid: str, field) -> str:
    failure_states = (
        "FAILED",
        "TIMEOUT",
        "CANCELLED",
        "OUT_OF_MEM",
        "NODE_FAIL",
        "PREEMPTED",
        "BOOT_FAIL",
        "DEADLINE",
    )
    while True:
        print(f"Polling DDF-pipeline job {jobid} for {field['target_name']}")
        result = subprocess.run(
            ["sacct", "-X", "-j", jobid, "--format=State", "--noheader"],
            text=True,
            capture_output=True,
        )
        status = result.stdout.strip()
        if status == "COMPLETED":
            return status
        if status.startswith(failure_states):
            return status
        time.sleep(60)


def run_linc_calibrator_cwltool(field, calibrator_field: int, db: FlocsDB):
    print(
        f"Processing flux density calibrator {field[f'sas_id_calibrator{calibrator_field}']} for observation {field['target_name']} {field['sas_id_target']}"
    )
    ms_folder = f"L{field[f'sas_id_calibrator{calibrator_field}']}"
    db.set_status_processing(
        field["target_name"], f"calibrator{calibrator_field}", field["sas_id_target"]
    )
    outdir = os.path.join(OUTPUT_DIR, field["target_name"])
    logsdir = os.path.join(OUTPUT_DIR, field["target_name"], "logs")
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    if not os.path.isdir(logsdir):
        os.makedirs(logsdir, exist_ok=True)
    cmd = f"flocs-run linc calibrator --runner cwltool --scheduler slurm --slurm-cores 32 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} {os.path.join(DATA_DIR, field['target_name'], 'calibrator', ms_folder)}"
    with (
        open(
            os.path.join(
                logsdir,
                f"log_LINC_calibrator_{field['target_name']}_{field[f'sas_id_calibrator{calibrator_field}']}.txt",
            ),
            "w+",
        ) as f_out,
        open(
            os.path.join(
                logsdir,
                f"log_LINC_calibrator_{field['target_name']}_{field[f'sas_id_calibrator{calibrator_field}']}_err.txt",
            ),
            "w+",
        ) as f_err,
    ):
        proc = run_step_command(
            cmd,
            stdout=f_out,
            stderr=f_err,
            metadata={
                "calibrator_sas_id": str(field[f"sas_id_calibrator{calibrator_field}"])
            },
        )
        jobid = None
        if not proc.returncode:
            f_out.seek(0)
            for line in f_out.readlines():
                if "Submitted batch job" in line:
                    jobid = line.strip().split()[-1]
        else:
            db.set_status_failed(
                field["target_name"],
                f"calibrator{calibrator_field}",
                field["sas_id_target"],
            )
            raise RuntimeError("Failed to submit job.")

        if not jobid:
            db.set_status_failed(
                field["target_name"],
                f"calibrator{calibrator_field}",
                field["sas_id_target"],
            )
            raise RuntimeError("Failed to retrieve job id")
        else:
            while True:
                print(f"Polling LINC calibrator job {jobid}")
                poll_cmd = f"sacct -X -j {jobid} --format=State --noheader"
                status = subprocess.run(
                    poll_cmd, shell=True, text=True, capture_output=True
                ).stdout.strip()
                if (status == "RUNNING") or (status == "PENDING"):
                    time.sleep(60)
                elif status == "COMPLETED":
                    db.set_status_finished(
                        field["target_name"],
                        f"calibrator{calibrator_field}",
                        field["sas_id_target"],
                    )
                    break
                elif (
                    (status == "FAILED")
                    or ("TIMEOUT" in status)
                    or ("CANCELLED" in status)
                ):
                    db.set_status_failed(
                        field["target_name"],
                        f"calibrator{calibrator_field}",
                        field["sas_id_target"],
                    )
                    raise RuntimeError(
                        f"LINC calibrator for {field['target_name']} {field['sas_id_target']} failed."
                    )


def run_linc_calibrator_toil(field, calibrator_field: int, db: FlocsDB):
    print(
        f"Processing flux density calibrator {field[f'sas_id_calibrator{calibrator_field}']} for observation {field['target_name']} {field['sas_id_target']}"
    )
    ms_folder = f"L{field[f'sas_id_calibrator{calibrator_field}']}"
    db.set_status_processing(
        field["target_name"], f"calibrator{calibrator_field}", field["sas_id_target"]
    )
    outdir = os.path.join(OUTPUT_DIR, field["target_name"])
    logsdir = os.path.join(OUTPUT_DIR, field["target_name"], "logs")
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    if not os.path.isdir(logsdir):
        os.makedirs(logsdir, exist_ok=True)
    cmd = f"flocs-run linc calibrator --runner toil --scheduler slurm --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} {os.path.join(DATA_DIR, field['target_name'], 'calibrator', ms_folder)}"
    print(cmd)
    with (
        open(
            os.path.join(
                logsdir,
                f"log_LINC_calibrator_{field['target_name']}_{field[f'sas_id_calibrator{calibrator_field}']}.txt",
            ),
            "w+",
        ) as f_out,
        open(
            os.path.join(
                logsdir,
                f"log_LINC_calibrator_{field['target_name']}_{field[f'sas_id_calibrator{calibrator_field}']}_err.txt",
            ),
            "w+",
        ) as f_err,
    ):
        proc = run_step_command(
            cmd,
            stdout=f_out,
            stderr=f_err,
            metadata={
                "calibrator_sas_id": str(field[f"sas_id_calibrator{calibrator_field}"])
            },
        )
        success = False
        pattern = re.compile(r"Workflow.* stopped. Success: True")
        if not proc.returncode:
            f_err.seek(0)
            if pattern.search(f_err.read()):
                success = True
        if success:
            db.set_status_finished(
                field["target_name"],
                f"calibrator{calibrator_field}",
                field["sas_id_target"],
            )
        else:
            db.set_status_failed(
                field["target_name"],
                f"calibrator{calibrator_field}",
                field["sas_id_target"],
            )
            raise RuntimeError


def run_linc_target_cwltool(field, db: FlocsDB):
    print(
        f"Processing target observation {field['target_name']} {field['sas_id_target']} with calibrator {field['sas_id_calibrator_final']}"
    )
    ms_folder = f"L{field['sas_id_target']}"
    outdir = os.path.join(OUTPUT_DIR, field["target_name"])
    logsdir = os.path.join(OUTPUT_DIR, field["target_name"], "logs")
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    if not os.path.isdir(logsdir):
        os.makedirs(logsdir, exist_ok=True)
    calibrator_path = get_most_recent_run(
        outdir, field["sas_id_calibrator_final"], "LINC_calibrator"
    )
    calibrator_solutions = (
        calibrator_path / "results_LINC_calibrator" / "cal_solutions.h5"
    )
    db.set_status_processing(field["target_name"], "target", field["sas_id_target"])
    cmd = f"flocs-run linc target --runner cwltool --scheduler slurm --slurm-cores 64 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --output-fullres-data --cal-solutions {calibrator_solutions} {os.path.join(DATA_DIR, field['target_name'], 'target', ms_folder)}"
    print(cmd)
    with (
        open(
            os.path.join(
                logsdir,
                f"log_LINC_target_{field['target_name']}_{field['sas_id_target']}.txt",
            ),
            "w+",
        ) as f_out,
        open(
            os.path.join(
                logsdir,
                f"log_LINC_target_{field['target_name']}_{field['sas_id_target']}_err.txt",
            ),
            "w+",
        ) as f_err,
    ):
        proc = subprocess.run(cmd, shell=True, text=True, stdout=f_out, stderr=f_err)
        jobid = None
        if not proc.returncode:
            f_out.seek(0)
            for line in f_out.readlines():
                if "Submitted batch job" in line:
                    jobid = line.strip().split()[-1]
        else:
            raise RuntimeError("Failed to submit job.")

        if not jobid:
            raise RuntimeError("Failed to retrieve job id")
        else:
            while True:
                print(f"Polling LINC target job {jobid}")
                poll_cmd = f"sacct -X -j {jobid} --format=State --noheader"
                status = subprocess.run(
                    poll_cmd, shell=True, text=True, capture_output=True
                ).stdout.strip()
                if (status == "RUNNING") or (status == "PENDING"):
                    time.sleep(60)
                elif status == "COMPLETED":
                    db.set_status_finished(
                        field["target_name"],
                        "target",
                        field["sas_id_target"],
                    )
                    break
                elif (
                    (status == "FAILED")
                    or ("TIMEOUT" in status)
                    or ("CANCELLED" in status)
                ):
                    raise RuntimeError(
                        f"LINC target for {field['target_name']} {field['sas_id_target']} failed."
                    )


def run_linc_target_toil(field, db: FlocsDB):
    print(
        f"Processing target observation {field['target_name']} {field['sas_id_target']} with calibrator {field['sas_id_calibrator_final']}"
    )
    ms_folder = f"L{field['sas_id_target']}"
    outdir = os.path.join(OUTPUT_DIR, field["target_name"])
    logsdir = os.path.join(OUTPUT_DIR, field["target_name"], "logs")
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    if not os.path.isdir(logsdir):
        os.makedirs(logsdir, exist_ok=True)
    calibrator_path = get_most_recent_run(
        outdir, field["sas_id_calibrator_final"], "LINC_calibrator"
    )
    calibrator_solutions = (
        calibrator_path / "results_LINC_calibrator" / "cal_solutions.h5"
    )
    db.set_status_processing(field["target_name"], "target", field["sas_id_target"])
    context = get_current_context()
    log_path = os.path.join(
        logsdir,
        f"log_LINC_target_{field['target_name']}_{field['sas_id_target']}.txt",
    )
    if context["ti"].try_number == 1 or not os.path.isfile(log_path):
        cmd = f"flocs-run linc target --runner toil --scheduler slurm --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --output-fullres-data --cal-solutions {calibrator_solutions} {os.path.join(DATA_DIR, field['target_name'], 'target', ms_folder)}"
    else:
        flocs_workdir = ""
        print(
            f"Scanning log_LINC_target_{field['target_name']}_{field['sas_id_target']}.txt for workdir."
        )
        with open(log_path) as f_out:
            for line in f_out.readlines():
                print(line)
                if "Running workflow with" in line:
                    flocs_workdir = line.split(" ")[-1].strip()
                    break
        if not flocs_workdir:
            raise RuntimeError(
                "Could not retrieve LINC target workdir. Flocs probably crashed before launching."
            )
        print(f"Resuming failed LINC target run in {flocs_workdir}")
        cmd = f"flocs-run linc target --runner toil --scheduler slurm --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {flocs_workdir} --restart --outdir {outdir} --output-fullres-data --cal-solutions {calibrator_solutions} {os.path.join(DATA_DIR, field['target_name'], 'target', ms_folder)}"
    print(cmd)
    with (
        open(
            log_path,
            "w+",
        ) as f_out,
        open(
            os.path.join(
                logsdir,
                f"log_LINC_target_{field['target_name']}_{field['sas_id_target']}_err.txt",
            ),
            "w+",
        ) as f_err,
    ):
        proc = subprocess.run(cmd, shell=True, text=True, stdout=f_out, stderr=f_err)
        success = False
        pattern = re.compile(r"Workflow.* stopped. Success: True")
        if not proc.returncode:
            f_err.seek(0)
            if pattern.search(f_err.read()):
                success = True
        if success:
            db.set_status_finished(
                field["target_name"], "target", field["sas_id_target"]
            )
        else:
            db.set_status_failed(field["target_name"], "target", field["sas_id_target"])
            raise RuntimeError


def record_delay_calibrator(field: dict, db: FlocsDB, outdir: str):
    try:
        sas_id = field["sas_id_target"]
        run = get_most_recent_run(outdir, f"L{sas_id}_", "VLBI_delay-calibration")
        validation = run / "results_VLBI_delay-calibration" / "validation_solutions.csv"
        if not validation.is_file():
            raise FileNotFoundError(f"Missing delay validation CSV: {validation}.")

        with validation.open(newline="") as stream:
            reader = csv.DictReader(stream, strict=True)
            reader.fieldnames = [name.lower() for name in reader.fieldnames or []]
            rows = list(reader)

        if len(rows) != 1:
            raise RuntimeError(f"Expected one row in {validation}, found {len(rows)}.")
        row = rows[0]
        missing = {"source_id", "phase_score", "amp_score"} - row.keys()
        if missing:
            columns = ", ".join(sorted(missing))
            raise ValueError(f"Missing columns in {validation}: {columns}.")
        source = (row["source_id"] or "").strip()
        if not source:
            raise ValueError(f"Missing source_id in {validation}.")

        scores = []
        for key in ("phase_score", "amp_score"):
            value = row[key]
            score = float(value or "")
            if not math.isfinite(score):
                raise ValueError(f"Encountered non-finite solution score for {value}.")
            scores.append(score)

        phase_score, amp_score = scores
        db.set_delay_calibrator(
            field["target_name"], sas_id, source, phase_score, amp_score
        )
    except Exception as e:
        db.set_status_failed(field["target_name"], "vlbi_delay", field["sas_id_target"])
        raise AirflowFailException(str(e)) from e


def run_pilot_delay_cwltool(field, db: FlocsDB, mode="widefield"):
    print(
        f"Processing delay calibration for {field['target_name']} {field['sas_id_target']}"
    )
    outdir = os.path.join(OUTPUT_DIR, field["target_name"])
    logsdir = os.path.join(OUTPUT_DIR, field["target_name"], "logs")
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    if not os.path.isdir(logsdir):
        os.makedirs(logsdir, exist_ok=True)
    target_path = get_most_recent_run(outdir, field["sas_id_target"], "LINC_target")
    target_ms_path = target_path / "results_LINC_target" / "results"
    db.set_status_processing(field["target_name"], "vlbi_delay", field["sas_id_target"])

    delay_cat = os.path.join(outdir, "delay_calibrators.csv")
    image_cat = os.path.join(outdir, "image_catalogue.csv")

    if not os.path.isfile(delay_cat) or not os.path.isfile(image_cat):
        ms = list(target_ms_path.glob("*.dp3concat"))[0]
        cmd = f"lofar-vlbi-plot --force --output_dir {outdir} --MS {ms}"
        with (
            open(
                os.path.join(
                    logsdir,
                    f"log_plot_field_{field['target_name']}_{field['sas_id_target']}.txt",
                ),
                "w+",
            ) as f_out,
            open(
                os.path.join(
                    logsdir,
                    f"log_plot_field_{field['target_name']}_{field['sas_id_target']}_err.txt",
                ),
                "w+",
            ) as f_err,
        ):
            proc = subprocess.run(
                cmd, shell=True, text=True, stdout=f_out, stderr=f_err
            )
            delay_cat = os.path.join(outdir, "delay_calibrators.csv")
            image_cat = os.path.join(outdir, "image_catalogue.csv")

            if not os.path.isfile(delay_cat):
                raise RuntimeError("Delay calibrator catalogue is missing or invalid.")
            if not os.path.isfile(image_cat):
                raise RuntimeError("Image source catalogue is missing or invalid.")

    proc = subprocess.run(
        "detect_bad_slurm_nodes.sh",
        shell=True,
        text=True,
        stdout=subprocess.PIPE,
    )
    bad_nodes = proc.stdout.strip()
    if bad_nodes:
        print(f"Excluding the following bad nodes from scheduling: {bad_nodes}")
        os.environ["TOIL_SLURM_ARGS"] = f"--exclude={bad_nodes}"

    if mode == "widefield":
        cmd = f"flocs-run vlbi delay-calibration --runner cwltool --scheduler slurm --slurm-cores 64 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --ms-suffix dp3concat --delay-calibrator {delay_cat} --image-catalogue {image_cat} {target_ms_path}"
    else:
        cmd = f"flocs-run vlbi delay-calibration --runner cwltool --scheduler slurm --slurm-cores 64 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --ms-suffix dp3concat --delay-calibrator {delay_cat} --image-catalogue {image_cat} --apply-delay-solutions {target_ms_path}"
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    print(cmd)
    with (
        open(
            os.path.join(
                logsdir,
                f"log_VLBI_delay-calibration_{field['target_name']}_{field['sas_id_target']}.txt",
            ),
            "w+",
        ) as f_out,
        open(
            os.path.join(
                logsdir,
                f"log_VLBI_delay-calibration_{field['target_name']}_{field['sas_id_target']}_err.txt",
            ),
            "w+",
        ) as f_err,
    ):
        proc = subprocess.run(cmd, shell=True, text=True, stdout=f_out, stderr=f_err)
        jobid = None
        if not proc.returncode:
            f_out.seek(0)
            for line in f_out.readlines():
                if "Submitted batch job" in line:
                    jobid = line.strip().split()[-1]
        else:
            raise RuntimeError("Failed to submit job.")

        if not jobid:
            raise RuntimeError("Failed to retrieve job id")
        else:
            while True:
                print(f"Polling LINC target job {jobid}")
                poll_cmd = f"sacct -X -j {jobid} --format=State --noheader"
                status = subprocess.run(
                    poll_cmd, shell=True, text=True, capture_output=True
                ).stdout.strip()
                if (status == "RUNNING") or (status == "PENDING"):
                    time.sleep(60)
                elif status == "COMPLETED":
                    record_delay_calibrator(field, db, outdir)
                    if NEEDS_MANUAL_APPROVAL_DELAY:
                        db.set_status_await_approval(
                            field["target_name"], "vlbi_delay", field["sas_id_target"]
                        )
                    else:
                        db.set_status_finished(
                            field["target_name"], "vlbi_delay", field["sas_id_target"]
                        )
                    break
                elif (
                    (status == "FAILED")
                    or ("TIMEOUT" in status)
                    or ("CANCELLED" in status)
                ):
                    raise RuntimeError(
                        f"PILOT delay calibration for {field['target_name']} {field['sas_id_target']} failed."
                    )


def run_pilot_delay_toil(field, db: FlocsDB, mode="widefield"):
    print(
        f"Processing delay calibration for {field['target_name']} {field['sas_id_target']}"
    )
    outdir = os.path.join(OUTPUT_DIR, field["target_name"])
    logsdir = os.path.join(OUTPUT_DIR, field["target_name"], "logs")
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    if not os.path.isdir(logsdir):
        os.makedirs(logsdir, exist_ok=True)
    target_path = get_most_recent_run(outdir, field["sas_id_target"], "LINC_target")
    target_ms_path = target_path / "results_LINC_target" / "results"
    db.set_status_processing(field["target_name"], "vlbi_delay", field["sas_id_target"])

    delay_cat = os.path.join(outdir, "delay_calibrators.csv")
    image_cat = os.path.join(outdir, "image_catalogue.csv")

    if not os.path.isfile(delay_cat) or not os.path.isfile(image_cat):
        ms = list(target_ms_path.glob("*.dp3concat"))[0]
        cmd = f"lofar-vlbi-plot --force --output_dir {outdir} --MS {ms}"
        with (
            open(
                os.path.join(
                    logsdir,
                    f"log_plot_field_{field['target_name']}_{field['sas_id_target']}.txt",
                ),
                "w+",
            ) as f_out,
            open(
                os.path.join(
                    logsdir,
                    f"log_plot_field_{field['target_name']}_{field['sas_id_target']}_err.txt",
                ),
                "w+",
            ) as f_err,
        ):
            proc = subprocess.run(
                cmd, shell=True, text=True, stdout=f_out, stderr=f_err
            )
            delay_cat = os.path.join(outdir, "delay_calibrators.csv")
            image_cat = os.path.join(outdir, "image_catalogue.csv")

            if not os.path.isfile(delay_cat):
                raise RuntimeError("Delay calibrator catalogue is missing or invalid.")
            if not os.path.isfile(image_cat):
                raise RuntimeError("Image source catalogue is missing or invalid.")

    proc = subprocess.run(
        "detect_bad_slurm_nodes.sh",
        shell=True,
        text=True,
        stdout=subprocess.PIPE,
    )
    bad_nodes = proc.stdout.strip()
    if bad_nodes:
        print(f"Excluding the following bad nodes from scheduling: {bad_nodes}")
        os.environ["TOIL_SLURM_ARGS"] = f"--exclude={bad_nodes}"

    context = get_current_context()
    if context["ti"].try_number == 1 or (
        not os.path.isfile(
            os.path.join(
                logsdir,
                f"log_VLBI_delay-calibration_{field['target_name']}_{field['sas_id_target']}.txt",
            )
        )
    ):
        if mode == "widefield":
            cmd = f"flocs-run vlbi delay-calibration --record-toil-stats --runner toil --scheduler slurm --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --ms-suffix dp3concat --delay-calibrator {delay_cat} --image-catalogue {image_cat} {target_ms_path}"
        else:
            cmd = f"flocs-run vlbi delay-calibration --record-toil-stats --runner toil --scheduler slurm --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --ms-suffix dp3concat --delay-calibrator {delay_cat} --image-catalogue {image_cat} --apply-delay-solutions {target_ms_path}"
    else:
        # Extract the previous working directory
        flocs_workdir = ""
        print(
            f"Scanning log_VLBI_delay-calibration_{field['target_name']}_{field['sas_id_target']}.txt for workdir."
        )
        with open(
            os.path.join(
                logsdir,
                f"log_VLBI_delay-calibration_{field['target_name']}_{field['sas_id_target']}.txt",
            )
        ) as f_out:
            for line in f_out.readlines():
                print(line)
                if "Running workflow with" in line:
                    flocs_workdir = line.split(" ")[-1].strip()
                    break
        if not flocs_workdir:
            raise RuntimeError(
                "Could not retrieve PILOT workdir. Flocs probably crashed before launching."
            )
        print(f"Resuming failed PILOT run in {flocs_workdir}")
        cmd = f"flocs-run vlbi delay-calibration --record-toil-stats --runner toil --scheduler slurm --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {flocs_workdir} --restart --outdir {outdir} --ms-suffix dp3concat --delay-calibrator {delay_cat} --image-catalogue {image_cat} {target_ms_path}"
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    print(cmd)
    with (
        open(
            os.path.join(
                logsdir,
                f"log_VLBI_delay-calibration_{field['target_name']}_{field['sas_id_target']}.txt",
            ),
            "w+",
        ) as f_out,
        open(
            os.path.join(
                logsdir,
                f"log_VLBI_delay-calibration_{field['target_name']}_{field['sas_id_target']}_err.txt",
            ),
            "w+",
        ) as f_err,
    ):
        proc = subprocess.run(cmd, shell=True, text=True, stdout=f_out, stderr=f_err)
        success = False
        pattern = re.compile(r"Workflow.* stopped. Success: True")
        if not proc.returncode:
            f_err.seek(0)
            if pattern.search(f_err.read()):
                success = True

        if success:
            record_delay_calibrator(field, db, outdir)
            if NEEDS_MANUAL_APPROVAL_DELAY:
                db.set_status_await_approval(
                    field["target_name"], "vlbi_delay", field["sas_id_target"]
                )
            else:
                db.set_status_finished(
                    field["target_name"], "vlbi_delay", field["sas_id_target"]
                )
        else:
            db.set_status_failed(
                field["target_name"], "vlbi_delay", field["sas_id_target"]
            )
            raise RuntimeError


def record_dd_calibrators(field: dict, db: FlocsDB, outdir: str, mode: str):
    try:
        run = get_most_recent_run(
            outdir, f"L{field['sas_id_target']}_", "VLBI_dd-calibration"
        )
        validation = run / "results_VLBI_dd-calibration" / "validation.csv"
        try:
            scores = get_dd_calibrator_scores(validation)
        except FileNotFoundError:
            if mode != "single_target":
                raise
            scores = (0, None, None, None, None, None, None)

        (
            n_dd_calibrators,
            phase_min,
            phase_max,
            phase_median,
            amp_min,
            amp_max,
            amp_median,
        ) = scores
        db.set_dd_calibrator_scores(
            name=field["target_name"],
            target=field["sas_id_target"],
            n_dd_calibrators=n_dd_calibrators,
            phase_min=phase_min,
            phase_max=phase_max,
            phase_median=phase_median,
            amp_min=amp_min,
            amp_max=amp_max,
            amp_median=amp_median,
        )
    except Exception:
        db.set_status_failed(field["target_name"], "vlbi_dd", field["sas_id_target"])
        raise


def run_pilot_ddcal_cwltool(field, db: FlocsDB, mode="widefield"):
    print(
        f"Processing ILT dd calibration for {field['target_name']} {field['sas_id_target']}"
    )
    outdir = os.path.join(OUTPUT_DIR, field["target_name"])
    logsdir = os.path.join(OUTPUT_DIR, field["target_name"], "logs")
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    if not os.path.isdir(logsdir):
        os.makedirs(logsdir, exist_ok=True)
    if field["intent"] == "vlbi-single-target":
        print("vlbi-single-target imaging run, checking LINC + delay calibration.")
        target_path = get_most_recent_run(outdir, field["sas_id_target"], "LINC_target")
        target_ms_path = target_path / "results_LINC_target" / "results"
        print(f"Using LINC target run: {target_path}")

        sols = get_delay_solution(outdir, field["sas_id_target"])
        print(f"Using PILOT delay calibration solutions: {sols}")

        source_cat = os.path.join(DATA_DIR, field["target_name"], "vlbi_target.csv")
        if not os.path.isfile(source_cat):
            raise AirflowFailException(f"{source_cat} not found.")

        db.set_status_processing(
            field["target_name"], "vlbi_dd", field["sas_id_target"]
        )
        if mode == "widefield":
            cmd = f"flocs-run vlbi dd-calibration --runner cwltool --scheduler slurm --slurm-cores 32 --slurm-time 24:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --delay-solset {sols} --source-catalogue {source_cat} --model-cache {NN_MODEL_CACHE} --ms-suffix .dp3concat {target_ms_path}"
        elif mode == "single_target":
            cmd = f"flocs-run vlbi dd-calibration --runner cwltool --scheduler slurm --slurm-cores 32 --slurm-time 24:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --delay-solset {sols} --max-rejected-fraction 1.0 --keep-close-sources --source-catalogue {source_cat} --model-cache {NN_MODEL_CACHE} --ms-suffix .dp3concat {target_ms_path}"
    else:
        print("vlbi-widefield imaging run, checking subtraction output.")
        target_path = get_most_recent_run(
            outdir, field["sas_id_target"], "VLBI_process-ddf"
        )
        target_ms_path = target_path / "results_VLBI_process-ddf"
        print(f"Using subtracted data at: {target_path}")

        source_cat = os.path.join(DATA_DIR, field["target_name"], "image_catalogue.csv")
        if not os.path.isfile(source_cat):
            raise AirflowFailException(f"{source_cat} not found.")

        db.set_status_processing(
            field["target_name"], "vlbi_dd", field["sas_id_target"]
        )

        cmd = f"flocs-run vlbi dd-calibration --runner cwltool --scheduler slurm --slurm-cores 64 --slurm-time 24:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --source-catalogue {source_cat} --model-cache {NN_MODEL_CACHE} --skip-unreliable-sources --ms-suffix .dp3concat.sub.ms {target_ms_path}"
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    print(cmd)
    with (
        open(
            os.path.join(
                logsdir,
                f"log_VLBI_dd-calibration_{field['target_name']}_{field['sas_id_target']}.txt",
            ),
            "w+",
        ) as f_out,
        open(
            os.path.join(
                logsdir,
                f"log_VLBI_dd-calibration_{field['target_name']}_{field['sas_id_target']}_err.txt",
            ),
            "w+",
        ) as f_err,
    ):
        proc = subprocess.run(cmd, shell=True, text=True, stdout=f_out, stderr=f_err)
        jobid = None
        if not proc.returncode:
            f_out.seek(0)
            for line in f_out.readlines():
                if "Submitted batch job" in line:
                    jobid = line.strip().split()[-1]
        else:
            raise RuntimeError("Failed to submit job.")

        if not jobid:
            raise RuntimeError("Failed to retrieve job id")
        else:
            while True:
                print(f"Polling LINC target job {jobid}")
                poll_cmd = f"sacct -X -j {jobid} --format=State --noheader"
                status = subprocess.run(
                    poll_cmd, shell=True, text=True, capture_output=True
                ).stdout.strip()
                if (status == "RUNNING") or (status == "PENDING"):
                    time.sleep(60)
                elif status == "COMPLETED":
                    record_dd_calibrators(field, db, outdir, mode=mode)
                    db.set_status_finished(
                        field["target_name"], "vlbi_dd", field["sas_id_target"]
                    )
                    break
                elif (
                    (status == "FAILED")
                    or ("TIMEOUT" in status)
                    or ("CANCELLED" in status)
                ):
                    raise RuntimeError(
                        f"PILOT direction-dependent calibration for {field['target_name']} {field['sas_id_target']} failed."
                    )


def run_pilot_ddcal_toil(field, db: FlocsDB, mode: str = "widefield"):
    print(
        f"Processing ILT dd calibration for {field['target_name']} {field['sas_id_target']}"
    )
    outdir = os.path.join(OUTPUT_DIR, field["target_name"])
    logsdir = os.path.join(OUTPUT_DIR, field["target_name"], "logs")
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    if not os.path.isdir(logsdir):
        os.makedirs(logsdir, exist_ok=True)
    if field["intent"] == "vlbi-single-target":
        print("vlbi-single-target imaging run, checking LINC + delay calibration.")
        target_path = get_most_recent_run(outdir, field["sas_id_target"], "LINC_target")
        target_ms_path = target_path / "results_LINC_target" / "results"
        print(f"Using LINC target run: {target_path}")

        sols = get_delay_solution(outdir, field["sas_id_target"])
        print(f"Using PILOT delay calibration solutions: {sols}")

        source_cat = os.path.join(DATA_DIR, field["target_name"], "vlbi_target.csv")
        if not os.path.isfile(source_cat):
            raise AirflowFailException(f"{source_cat} not found.")

        db.set_status_processing(
            field["target_name"], "vlbi_dd", field["sas_id_target"]
        )
        if mode == "widefield":
            cmd = f"flocs-run vlbi dd-calibration --runner toil --scheduler slurm --slurm-time 24:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --delay-solset {sols} --source-catalogue {source_cat} --model-cache {NN_MODEL_CACHE} --ms-suffix .dp3concat {target_ms_path}"
        elif mode == "single_target":
            cmd = f"flocs-run vlbi dd-calibration --runner toil --scheduler slurm --slurm-time 24:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --delay-solset {sols} --max-rejected-fraction 1.0 --peak-flux-cut 0.0 --keep-close-sources --source-catalogue {source_cat} --model-cache {NN_MODEL_CACHE} --ms-suffix .dp3concat {target_ms_path}"
    else:
        print("vlbi-widefield imaging run, checking subtraction output.")
        target_path = get_most_recent_run(
            outdir, field["sas_id_target"], "VLBI_process-ddf"
        )
        target_ms_path = target_path / "results_VLBI_process-ddf"
        print(f"Using subtracted data at: {target_path}")

        source_cat = os.path.join(DATA_DIR, field["target_name"], "image_catalogue.csv")
        if not os.path.isfile(source_cat):
            raise AirflowFailException(f"{source_cat} not found.")

        db.set_status_processing(
            field["target_name"], "vlbi_dd", field["sas_id_target"]
        )

        context = get_current_context()
        if context["ti"].try_number == 1 or (
            not os.path.isfile(
                os.path.join(
                    logsdir,
                    f"log_VLBI_dd-calibration_{field['target_name']}_{field['sas_id_target']}.txt",
                )
            )
        ):
            cmd = f"flocs-run vlbi dd-calibration --record-toil-stats --runner toil --scheduler slurm --slurm-time 24:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --source-catalogue {source_cat} --model-cache {NN_MODEL_CACHE} --skip-unreliable-sources --ms-suffix .dp3concat.sub.ms {target_ms_path}"
        else:
            if field["status_vlbi_dd"] == PIPELINE_STATUS.downloaded:
                # This way we can force a clean restart in the database.
                cmd = f"flocs-run vlbi dd-calibration --record-toil-stats --runner toil --scheduler slurm --slurm-time 24:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --source-catalogue {source_cat} --model-cache {NN_MODEL_CACHE} --skip-unreliable-sources --ms-suffix .dp3concat.sub.ms {target_ms_path}"
            else:
                # Extract the previous working directory
                flocs_workdir = ""
                print(
                    f"Scanning log_VLBI_dd-calibration_{field['target_name']}_{field['sas_id_target']}.txt for workdir."
                )
                with open(
                    os.path.join(
                        logsdir,
                        f"log_VLBI_dd-calibration_{field['target_name']}_{field['sas_id_target']}.txt",
                    )
                ) as f_out:
                    for line in f_out.readlines():
                        print(line)
                        if "Running workflow with" in line:
                            flocs_workdir = line.split(" ")[-1].strip()
                            break
                if not flocs_workdir:
                    raise RuntimeError(
                        "Could not retrieve PILOT workdir. Flocs probably crashed before launching."
                    )
                print(f"Resuming failed PILOT run in {flocs_workdir}")
                cmd = f"flocs-run vlbi dd-calibration --record-toil-stats --runner toil --scheduler slurm --slurm-time 24:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {flocs_workdir} --restart --outdir {outdir} --source-catalogue {source_cat} --model-cache {NN_MODEL_CACHE} --skip-unreliable-sources --ms-suffix .dp3concat.sub.ms {target_ms_path}"
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    print(cmd)
    with (
        open(
            os.path.join(
                logsdir,
                f"log_VLBI_dd-calibration_{field['target_name']}_{field['sas_id_target']}.txt",
            ),
            "w+",
        ) as f_out,
        open(
            os.path.join(
                logsdir,
                f"log_VLBI_dd-calibration_{field['target_name']}_{field['sas_id_target']}_err.txt",
            ),
            "w+",
        ) as f_err,
    ):
        proc = subprocess.run(cmd, shell=True, text=True, stdout=f_out, stderr=f_err)
        success = False
        pattern = re.compile(r"Workflow.* stopped. Success: True")
        if not proc.returncode:
            f_err.seek(0)
            if pattern.search(f_err.read()):
                success = True
        if success:
            record_dd_calibrators(field, db, outdir, mode=mode)
            db.set_status_finished(
                field["target_name"], "vlbi_dd", field["sas_id_target"]
            )
            db.set_field_finished(field["target_name"], field["sas_id_target"])
        else:
            db.set_status_failed(
                field["target_name"], "vlbi_dd", field["sas_id_target"]
            )
            raise RuntimeError


def run_pilot_intermediate_image_toil(field, db: FlocsDB):
    print(
        f"Processing ILT intermediate resolution imaging for {field['target_name']} {field['sas_id_target']}"
    )
    outdir = os.path.join(OUTPUT_DIR, field["target_name"])
    logsdir = os.path.join(OUTPUT_DIR, field["target_name"], "logs")
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    if not os.path.isdir(logsdir):
        os.makedirs(logsdir, exist_ok=True)
    target_path = get_most_recent_run(
        outdir, field["sas_id_target"], "VLBI_process-ddf"
    )
    target_ms_path = target_path / "results_VLBI_process-ddf"
    print(f"Using subtracted data at: {target_path}")

    dd_sols_path = get_most_recent_run(
        outdir, field["sas_id_target"], "VLBI_dd-calibration"
    )
    dd_sols = dd_sols_path / "results_VLBI_dd-calibration" / "merged.h5"
    print(f"Using dd solutions: {dd_sols}")

    if not os.path.isfile(dd_sols):
        raise AirflowFailException(f"{dd_sols} not found.")

    db.set_status_processing(
        field["target_name"], "vlbi_intermediate_img", field["sas_id_target"]
    )

    context = get_current_context()
    if context["ti"].try_number == 1 or (
        not os.path.isfile(
            os.path.join(
                logsdir,
                f"log_VLBI_image_intermediate_resolution_{field['target_name']}_{field['sas_id_target']}.txt",
            )
        )
    ):
        cmd = f"flocs-run vlbi image-intermediate-resolution --record-toil-stats --runner toil --scheduler slurm --slurm-time 72:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --dd-solutions {dd_sols} --ms-suffix .dp3concat.sub.ms {target_ms_path}"
    else:
        if field["status_vlbi_intermediate_img"] == PIPELINE_STATUS.downloaded:
            # This way we can force a clean restart in the database.
            cmd = f"flocs-run vlbi image-intermediate-resolution --record-toil-stats --runner toil --scheduler slurm --slurm-time 72:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --dd-solutions {dd_sols} --ms-suffix .dp3concat.sub.ms {target_ms_path}"
        else:
            # Extract the previous working directory
            flocs_workdir = ""
            print(
                f"Scanning log_VLBI_image_intermediate_resolution_{field['target_name']}_{field['sas_id_target']}.txt for workdir."
            )
            with (
                open(
                    os.path.join(
                        logsdir,
                        f"log_VLBI_image_intermediate_resolution_{field['target_name']}_{field['sas_id_target']}.txt",
                    )
                ) as f_out,
                open(
                    os.path.join(
                        logsdir,
                        f"log_VLBI_image_intermediate_resolution_{field['target_name']}_{field['sas_id_target']}_err.txt",
                    )
                ) as f_err,
            ):
                for line in f_out.readlines():
                    print(line)
                    if "Running workflow with" in line:
                        flocs_workdir = line.split(" ")[-1].strip()
                        break
            if not flocs_workdir:
                raise RuntimeError(
                    "Could not retrieve PILOT workdir. Flocs probably crashed before launching."
                )
            print(f"Resuming failed PILOT run in {flocs_workdir}")
            cmd = f"flocs-run vlbi image-intermediate-resolution --record-toil-stats --runner toil --scheduler slurm --slurm-time 72:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {flocs_workdir} --restart --outdir {outdir} --dd-solutions {dd_sols} --ms-suffix .dp3concat.sub.ms {target_ms_path}"
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    print(cmd)
    with (
        open(
            os.path.join(
                logsdir,
                f"log_VLBI_image_intermediate_resolution_{field['target_name']}_{field['sas_id_target']}.txt",
            ),
            "w+",
        ) as f_out,
        open(
            os.path.join(
                logsdir,
                f"log_VLBI_image_intermediate_resolution_{field['target_name']}_{field['sas_id_target']}_err.txt",
            ),
            "w+",
        ) as f_err,
    ):
        proc = subprocess.run(cmd, shell=True, text=True, stdout=f_out, stderr=f_err)
        success = False
        pattern = re.compile(r"Workflow.* stopped. Success: True")
        if not proc.returncode:
            f_err.seek(0)
            if pattern.search(f_err.read()):
                success = True
        if success:
            db.set_status_finished(
                field["target_name"],
                "vlbi_intermediate_img",
                field["sas_id_target"],
            )
            db.set_field_finished(field["target_name"], field["sas_id_target"])
        else:
            db.set_status_failed(
                field["target_name"],
                "vlbi_intermediate_img",
                field["sas_id_target"],
            )
            raise RuntimeError


def run_pilot_facet_subtract_toil(field, db: FlocsDB):
    print(
        f"Processing ILT facet subtraction for {field['target_name']} {field['sas_id_target']}"
    )
    outdir = os.path.join(OUTPUT_DIR, field["target_name"])
    logsdir = os.path.join(OUTPUT_DIR, field["target_name"], "logs")
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    if not os.path.isdir(logsdir):
        os.makedirs(logsdir, exist_ok=True)
    target_path = get_most_recent_run(
        outdir, field["sas_id_target"], "VLBI_process-ddf"
    )
    target_ms_path = target_path / "results_VLBI_process-ddf"
    print(f"Using subtracted data at: {target_path}")

    dd_sols_path = get_most_recent_run(
        outdir, field["sas_id_target"], "VLBI_dd-calibration"
    )
    dd_sols = dd_sols_path / "results_VLBI_dd-calibration" / "merged.h5"
    print(f"Using dd solutions at: {dd_sols}")

    if not os.path.isfile(dd_sols):
        raise AirflowFailException(f"{dd_sols} not found.")

    model_images_path = get_most_recent_run(
        outdir, field["sas_id_target"], "VLBI_intermediate_resolution_imaging"
    )
    model_images_path = (
        model_images_path / "results_VLBI_intermediate_resolution_imaging"
    )
    model_images = list(model_images_path.glob("*-????-model-fpb.fits"))
    print(f"Using model images at: {model_images_path}")

    if not model_images:
        raise AirflowFailException(
            "No suitable intermediate resolution model images found."
        )

    db.set_status_processing(
        field["target_name"], "vlbi_facet_subtract", field["sas_id_target"]
    )

    context = get_current_context()
    if context["ti"].try_number == 1 or (
        not os.path.isfile(
            os.path.join(
                logsdir,
                f"log_VLBI_facet-subtract_{field['target_name']}_{field['sas_id_target']}.txt",
            )
        )
    ):
        cmd = f"flocs-run vlbi facet-subtract --record-toil-stats --runner toil --scheduler slurm --slurm-time 72:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --dd-solutions {dd_sols} --model-image-directory {model_images_path} --ms-suffix .dp3concat.sub.ms {target_ms_path}"
    else:
        if field["status_vlbi_facet_subtract"] == PIPELINE_STATUS.downloaded:
            # This way we can force a clean restart in the database.
            cmd = f"flocs-run vlbi facet-subtract --record-toil-stats --runner toil --scheduler slurm --slurm-time 72:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --dd-solutions {dd_sols} --model-image-directory {model_images_path} --ms-suffix .dp3concat.sub.ms {target_ms_path}"
        else:
            # Extract the previous working directory
            flocs_workdir = ""
            print(
                f"Scanning log_VLBI_facet-subtract_{field['target_name']}_{field['sas_id_target']}.txt for workdir."
            )
            with open(
                os.path.join(
                    logsdir,
                    f"log_VLBI_facet-subtract_{field['target_name']}_{field['sas_id_target']}.txt",
                )
            ) as f_out:
                for line in f_out.readlines():
                    print(line)
                    if "Running workflow with" in line:
                        flocs_workdir = line.split(" ")[-1].strip()
                        break
            if not flocs_workdir:
                raise RuntimeError(
                    "Could not retrieve PILOT workdir. Flocs probably crashed before launching."
                )
            print(f"Resuming failed PILOT run in {flocs_workdir}")
            cmd = f"flocs-run vlbi facet-subtract --record-toil-stats --runner toil --scheduler slurm --slurm-time 72:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {flocs_workdir} --restart --outdir {outdir} --dd-solutions {dd_sols} --model-image-directory {model_images_path} --ms-suffix .dp3concat.sub.ms {target_ms_path}"
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    print(cmd)
    with (
        open(
            os.path.join(
                logsdir,
                f"log_VLBI_facet-subtract_{field['target_name']}_{field['sas_id_target']}.txt",
            ),
            "w+",
        ) as f_out,
        open(
            os.path.join(
                logsdir,
                f"log_VLBI_facet-subtract_{field['target_name']}_{field['sas_id_target']}_err.txt",
            ),
            "w+",
        ) as f_err,
    ):
        proc = subprocess.run(cmd, shell=True, text=True, stdout=f_out, stderr=f_err)
        success = False
        pattern = re.compile(r"Workflow.* stopped. Success: True")
        if not proc.returncode:
            f_err.seek(0)
            if pattern.search(f_err.read()):
                success = True
        if success:
            db.set_status_finished(
                field["target_name"],
                "vlbi_facet_subtract",
                field["sas_id_target"],
            )
            db.set_field_finished(field["target_name"], field["sas_id_target"])
        else:
            db.set_status_failed(
                field["target_name"],
                "vlbi_facet_subtract",
                field["sas_id_target"],
            )
            raise RuntimeError


def run_pilot_facet_imaging_toil(field, db: FlocsDB, resolution: float = 6.0):
    print(
        f"Processing ILT facet imaging for {field['target_name']} {field['sas_id_target']}"
    )
    outdir = os.path.join(OUTPUT_DIR, field["target_name"])
    logsdir = os.path.join(OUTPUT_DIR, field["target_name"], "logs")
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    if not os.path.isdir(logsdir):
        os.makedirs(logsdir, exist_ok=True)
    target_path = get_most_recent_run(
        outdir, field["sas_id_target"], "VLBI_facet_subtract"
    )
    target_ms_path = target_path / "results_VLBI_facet_subtract"
    print(f"Using subtracted data at: {target_path}")

    facet_mses = list(target_ms_path.glob("facet*.ms"))

    if not facet_mses:
        raise AirflowFailException(
            "No suitable intermediate resolution model images found."
        )

    db.set_status_processing(
        field["target_name"], "vlbi_facet_imaging", field["sas_id_target"]
    )

    pixel_scale = resolution / 4
    context = get_current_context()
    if context["ti"].try_number == 1 or (
        not os.path.isfile(
            os.path.join(
                logsdir,
                f"log_VLBI_facet-imaging_{field['target_name']}_{field['sas_id_target']}.txt",
            )
        )
    ):
        cmd = f"flocs-run vlbi facet-imaging --record-toil-stats --runner toil --scheduler slurm --slurm-time 72:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --resolution {resolution}asec --pixel-scale {pixel_scale} --ms-suffix .ms {target_ms_path}"
    else:
        if field["status_vlbi_facet_imaging"] == PIPELINE_STATUS.downloaded:
            # This way we can force a clean restart in the database.
            cmd = f"flocs-run vlbi facet-imaging --record-toil-stats --runner toil --scheduler slurm --slurm-time 72:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --resolution {resolution}asec --pixel-scale {pixel_scale} --ms-suffix .ms {target_ms_path}"
        else:
            # Extract the previous working directory
            flocs_workdir = ""
            print(
                f"Scanning log_VLBI_facet_imaging_{field['target_name']}_{field['sas_id_target']}.txt for workdir."
            )
            with open(
                os.path.join(
                    logsdir,
                    f"log_VLBI_facet_imaging_{field['target_name']}_{field['sas_id_target']}.txt",
                )
            ) as f_out:
                for line in f_out.readlines():
                    print(line)
                    if "Running workflow with" in line:
                        flocs_workdir = line.split(" ")[-1].strip()
                        break
            if not flocs_workdir:
                raise RuntimeError(
                    "Could not retrieve PILOT workdir. Flocs probably crashed before launching."
                )
            print(f"Resuming failed PILOT run in {flocs_workdir}")
            cmd = f"flocs-run vlbi facet-imaging --record-toil-stats --runner toil --scheduler slurm --slurm-time 72:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {flocs_workdir} --restart --outdir {outdir} --resolution {resolution}asec --pixel-scale {pixel_scale} --ms-suffix .ms {target_ms_path}"
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    print(cmd)
    with (
        open(
            os.path.join(
                logsdir,
                f"log_VLBI_facet_imaging_{field['target_name']}_{field['sas_id_target']}.txt",
            ),
            "w+",
        ) as f_out,
        open(
            os.path.join(
                logsdir,
                f"log_VLBI_facet_imaging_{field['target_name']}_{field['sas_id_target']}_err.txt",
            ),
            "w+",
        ) as f_err,
    ):
        proc = subprocess.run(cmd, shell=True, text=True, stdout=f_out, stderr=f_err)
        success = False
        pattern = re.compile(r"Workflow.* stopped. Success: True")
        if not proc.returncode:
            f_err.seek(0)
            if pattern.search(f_err.read()):
                success = True
        if success:
            db.set_status_finished(
                field["target_name"],
                "vlbi_facet_imaging",
                field["sas_id_target"],
            )
            db.set_field_finished(field["target_name"], field["sas_id_target"])
        else:
            db.set_status_failed(
                field["target_name"],
                "vlbi_facet_imaging",
                field["sas_id_target"],
            )
            raise RuntimeError


def run_prepare_ddf_subtract(field, db: FlocsDB):
    print(
        f"Preparing input for DDF subtract of {field['target_name']} {field['sas_id_target']}"
    )
    outdir = os.path.join(OUTPUT_DIR, field["target_name"])
    logsdir = os.path.join(OUTPUT_DIR, field["target_name"], "logs")
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    if not os.path.isdir(logsdir):
        os.makedirs(logsdir, exist_ok=True)
    target_path = get_most_recent_run(outdir, field["sas_id_target"], "VLBI_delay")
    target_ms_path = target_path / "results_VLBI_delay-calibration"
    mses_unaveraged = list(target_ms_path.glob("*.dp3concat"))
    delay_sols = ""
    if not mses_unaveraged:
        db.set_status_processing(
            field["target_name"],
            "vlbi_ddf_subtract",
            field["sas_id_target"],
        )
        print(
            "No MSes found in delay-calibration output, will apply delay solutions to LINC."
        )
        delay_sols = get_delay_solution(outdir, field["sas_id_target"])
        print(f"Using PILOT delay calibration solutions: {delay_sols}")

        linc_path = get_most_recent_run(outdir, field["sas_id_target"], "LINC_target")
        print(f"Using LINC MSes at {linc_path}")
        linc_ms_path = linc_path / "results_LINC_target" / "results"
        mses_unaveraged = list(linc_ms_path.glob("*.dp3concat"))
    mses_unaveraged_pilot = list(target_ms_path.glob("*.dp3concat"))
    if not mses_unaveraged:
        db.set_status_failed(
            field["target_name"],
            "vlbi_ddf_subtract",
            field["sas_id_target"],
        )
        raise RuntimeError(
            f"No unaveraged input MSes found at {linc_ms_path}/*.dp3concat"
        )
    if mses_unaveraged_pilot and (len(mses_unaveraged_pilot) == len(mses_unaveraged)):
        print("Appropriate input exists for ddf-pipeline.")
        return mses_unaveraged_pilot

    jobids = []
    delay_corrected_mses = []
    for ms in mses_unaveraged:
        out_ms = target_ms_path / f"{ms.stem}.dp3concat"
        if out_ms.exists():
            print(f"Skipping {out_ms.name}, already exists.")
            delay_corrected_mses.append(str(out_ms))
            continue
        if delay_sols:
            h5 = h5parm(str(delay_sols))
            ss = h5.getSolset("sol000")
            # We only expect there to be one direction: the delay calibrator.
            dirname = list(ss.getSou())[0]
            sourcedir = ss.getSou()[dirname]
            delaydir = f"[{sourcedir[0]},{sourcedir[1]}]"
            dp3_cmd = f"apptainer exec $CWL_SINGULARITY_CACHE/astronrd_linc_latest.sif DP3 numthreads=2 msin={ms} msout={out_ms} msout.uvwcompression=False  msout.antennacompression=False msout.scalarflags=False msout.storagemanager=Dysco steps=[applybeamdelay,applycal,applybeamtarget] applybeamdelay.type=applybeam applybeamdelay.beammode=full applybeamdelay.updateweights=True applybeamdelay.direction={delaydir} applycal.parmdb={delay_sols} applycal.correction=fulljones applycal.soltab=[amplitude000,phase000] applybeamtarget.type=applybeam applybeamtarget.beammode=full applybeamtarget.updateweights=True"
            print(dp3_cmd)
        else:
            dp3_cmd = f"apptainer exec $CWL_SINGULARITY_CACHE/astronrd_linc_latest.sif DP3 numthreads=2 msin={ms} msout={out_ms} msout.uvwcompression=False  msout.antennacompression=False msout.scalarflags=False msout.storagemanager=Dysco steps=[]"
        submit_cmd = f'sbatch -A {SLURM_ACCOUNT} -p {SLURM_QUEUE} --time=08:00:00 -c 2 --job-name=dp3_avg_{ms.stem} --wrap="{dp3_cmd}"'
        print(f"Submitting: {submit_cmd}")
        proc = subprocess.run(submit_cmd, shell=True, text=True, capture_output=True)
        if proc.returncode:
            print(proc.stdout)
            print(proc.stderr)
            raise RuntimeError(f"Failed to submit SLURM job for {ms}")
        jobid = proc.stdout.strip().split()[-1]
        print(f"Submitted job {jobid} for {ms.name}")
        jobids.append((jobid, out_ms))
        delay_corrected_mses.append(str(out_ms))

    while jobids:
        print(f"Polling {len(jobids)} SLURM jobs...")
        remaining = []
        for jobid, out_ms in jobids:
            poll_cmd = f"sacct -X -j {jobid} --format=State --noheader"
            status = subprocess.run(
                poll_cmd, shell=True, text=True, capture_output=True
            ).stdout.strip()
            if status == "COMPLETED":
                print(f"Job {jobid} completed ({out_ms.name})")
            elif (
                (status == "FAILED") or ("TIMEOUT" in status) or ("CANCELLED" in status)
            ):
                raise RuntimeError(
                    f"DP3 averaging job {jobid} failed for {out_ms.name}"
                )
            elif status in ("PENDING", "RUNNING"):
                remaining.append((jobid, out_ms))
            else:
                remaining.append((jobid, out_ms))
        jobids = remaining
        time.sleep(30)

    mses_delay_corrected = list(target_ms_path.glob("*.dp3concat"))
    return mses_delay_corrected


def run_prepare_ddf(field, db: FlocsDB):
    print(f"Preparing DDF input for {field['target_name']} {field['sas_id_target']}")
    outdir = os.path.join(OUTPUT_DIR, field["target_name"])
    logsdir = os.path.join(OUTPUT_DIR, field["target_name"], "logs")
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    if not os.path.isdir(logsdir):
        os.makedirs(logsdir, exist_ok=True)
    target_path = get_most_recent_run(outdir, field["sas_id_target"], "VLBI_delay")
    target_ms_path = target_path / "results_VLBI_delay-calibration"
    mses_unaveraged = list(target_ms_path.glob("*.dp3concat"))
    delay_sols = ""
    if not mses_unaveraged:
        db.set_field_processing(
            field["target_name"],
            field["sas_id_target"],
        )
        print(
            "No MSes found in delay-calibration output, will apply delay solutions to LINC."
        )
        delay_sols = get_delay_solution(outdir, field["sas_id_target"])
        print(f"Using PILOT delay calibration solutions: {delay_sols}")

        linc_path = get_most_recent_run(outdir, field["sas_id_target"], "LINC_target")
        print(f"Using LINC MSes at {linc_path}")
        linc_ms_path = linc_path / "results_LINC_target" / "results"
        mses_unaveraged = list(linc_ms_path.glob("*.dp3concat"))
    else:
        print("Found unaveraged data in delay calibration output.")
    mses_averaged = list(target_ms_path.glob("*_pre-cal.ms"))
    if not mses_unaveraged:
        db.set_status_failed(
            field["target_name"],
            "ddf",
            field["sas_id_target"],
        )
        raise RuntimeError(
            f"No unaveraged input MSes found at {linc_ms_path}/*.dp3concat"
        )
    if mses_unaveraged and (len(mses_averaged) == len(mses_unaveraged)):
        print("Appropriate input exists for ddf-pipeline.")
        return mses_averaged

    jobids = []
    averaged_mses = []
    for ms in mses_unaveraged:
        out_ms = target_ms_path / f"{ms.stem}_pre-cal.ms"
        if out_ms.exists():
            print(f"Skipping {out_ms.name}, already exists.")
            averaged_mses.append(str(out_ms))
            continue
        if delay_sols:
            h5 = h5parm(str(delay_sols))
            ss = h5.getSolset("sol000")
            # We only expect there to be one direction: the delay calibrator.
            dirname = list(ss.getSou())[0]
            sourcedir = ss.getSou()[dirname]
            delaydir = f"[{sourcedir[0]},{sourcedir[1]}]"
            dp3_cmd = f"apptainer exec $CWL_SINGULARITY_CACHE/astronrd_linc_latest.sif DP3 numthreads=2 msin={ms} msout={out_ms} msout.uvwcompression=False  msout.antennacompression=False msout.scalarflags=False msout.storagemanager=Dysco steps=[average,applybeamdelay,applycal,applybeamtarget,filter] average.timeresolution=8 average.freqresolution=97.64kHz applybeamdelay.type=applybeam applybeamdelay.beammode=full applybeamdelay.updateweights=True applybeamdelay.direction={delaydir} applycal.parmdb={delay_sols} applycal.correction=fulljones applycal.soltab=[amplitude000,phase000] applybeamtarget.type=applybeam applybeamtarget.beammode=full applybeamtarget.updateweights=True filter.remove=True filter.baseline='[CR]S*&&'"
            print(dp3_cmd)
        else:
            dp3_cmd = f"apptainer exec $CWL_SINGULARITY_CACHE/astronrd_linc_latest.sif DP3 numthreads=2 msin={ms} msout={out_ms} msout.uvwcompression=False  msout.antennacompression=False msout.scalarflags=False msout.storagemanager=Dysco steps=[filter,average] average.timeresolution=8 average.freqresolution=97.64kHz filter.remove=True filter.baseline='[CR]S*&&'"
        submit_cmd = f'sbatch -A {SLURM_ACCOUNT} -p {SLURM_QUEUE} --time=02:00:00 -c 2 --job-name=dp3_avg_{ms.stem} --wrap="{dp3_cmd}"'
        print(f"Submitting: {submit_cmd}")
        proc = subprocess.run(submit_cmd, shell=True, text=True, capture_output=True)
        if proc.returncode:
            print(proc.stdout)
            print(proc.stderr)
            raise RuntimeError(f"Failed to submit SLURM job for {ms}")
        jobid = proc.stdout.strip().split()[-1]
        print(f"Submitted job {jobid} for {ms.name}")
        jobids.append((jobid, out_ms))
        averaged_mses.append(str(out_ms))

    while jobids:
        print(f"Polling {len(jobids)} SLURM jobs...")
        remaining = []
        for jobid, out_ms in jobids:
            poll_cmd = f"sacct -X -j {jobid} --format=State --noheader"
            status = subprocess.run(
                poll_cmd, shell=True, text=True, capture_output=True
            ).stdout.strip()
            if status == "COMPLETED":
                print(f"Job {jobid} completed ({out_ms.name})")
            elif (
                (status == "FAILED") or ("TIMEOUT" in status) or ("CANCELLED" in status)
            ):
                raise RuntimeError(
                    f"DP3 averaging job {jobid} failed for {out_ms.name}"
                )
            elif status in ("PENDING", "RUNNING"):
                remaining.append((jobid, out_ms))
            else:
                remaining.append((jobid, out_ms))
        jobids = remaining
        time.sleep(30)

    mses_averaged = list(target_ms_path.glob("*_pre-cal.ms"))
    return mses_averaged


def run_pilot_process_ddf_toil(field, db: FlocsDB):
    print(f"Running ddf subtract for {field['target_name']} {field['sas_id_target']}")
    outdir = os.path.join(OUTPUT_DIR, field["target_name"])
    logsdir = os.path.join(OUTPUT_DIR, field["target_name"], "logs")
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    if not os.path.isdir(logsdir):
        os.makedirs(logsdir, exist_ok=True)
    target_path = get_most_recent_run(
        outdir, field["sas_id_target"], "VLBI_delay-calibration"
    )
    target_ms_path = target_path / "results_VLBI_delay-calibration"
    print(f"Using data at: {target_path}/*.dp3concat")

    ddf_path = get_most_recent_run(outdir, field["sas_id_target"], "DDF-pipeline")
    ddf_sols_path = ddf_path / "SOLSDIR"
    print(f"Using DDF run at: {ddf_path}")

    context = get_current_context()
    if context["ti"].try_number == 1 or (
        not os.path.isfile(
            os.path.join(
                logsdir,
                f"log_VLBI_process-ddf_{field['target_name']}_{field['sas_id_target']}.txt",
            )
        )
    ):
        db.set_status_processing(
            field["target_name"], "vlbi_ddf_subtract", field["sas_id_target"]
        )
        cmd = f"flocs-run vlbi process-ddf --runner toil --record-toil-stats --scheduler slurm --slurm-time 24:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {PROCESSING_DIR} --outdir {outdir} --ms-suffix .dp3concat --ddf-rundir {ddf_path} --solsdir {ddf_sols_path} --do-subtraction {target_ms_path}"
    else:
        # Extract the previous working directory
        flocs_workdir = ""
        print(
            f"Scanning log_VLBI_process-ddf_{field['target_name']}_{field['sas_id_target']}.txt for workdir."
        )
        with (
            open(
                os.path.join(
                    logsdir,
                    f"log_VLBI_process-ddf_{field['target_name']}_{field['sas_id_target']}.txt",
                )
            ) as f_out,
            open(
                os.path.join(
                    logsdir,
                    f"log_VLBI_process-ddf_{field['target_name']}_{field['sas_id_target']}_err.txt",
                )
            ) as f_err,
        ):
            for line in f_out.readlines():
                print(line)
                if "Running workflow with" in line:
                    flocs_workdir = line.split(" ")[-1].strip()
                    break
        if not flocs_workdir:
            raise RuntimeError(
                "Could not retrieve PILOT workdir. Flocs probably crashed before launching."
            )
        print(f"Resuming failed PILOT run in {flocs_workdir}")
        cmd = f"flocs-run vlbi process-ddf --runner toil --record-toil-stats --scheduler slurm --slurm-time 24:00:00 --slurm-account {SLURM_ACCOUNT} --slurm-queue {SLURM_QUEUE} --rundir {flocs_workdir} --restart --outdir {outdir} --ms-suffix .dp3concat --ddf-rundir {ddf_path} --solsdir {ddf_sols_path} --do-subtraction {target_ms_path}"
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    print(cmd)
    with (
        open(
            os.path.join(
                logsdir,
                f"log_VLBI_process-ddf_{field['target_name']}_{field['sas_id_target']}.txt",
            ),
            "w+",
        ) as f_out,
        open(
            os.path.join(
                logsdir,
                f"log_VLBI_process-ddf_{field['target_name']}_{field['sas_id_target']}_err.txt",
            ),
            "w+",
        ) as f_err,
    ):
        proc = subprocess.run(cmd, shell=True, text=True, stdout=f_out, stderr=f_err)
        success = False
        pattern = re.compile(r"Workflow.* stopped. Success: True")
        if not proc.returncode:
            f_err.seek(0)
            if pattern.search(f_err.read()):
                success = True
        if success:
            db.set_status_finished(
                field["target_name"], "vlbi_ddf_subtract", field["sas_id_target"]
            )
        else:
            db.set_status_failed(
                field["target_name"], "vlbi_ddf_subtract", field["sas_id_target"]
            )
            raise RuntimeError


def launch_ddf_pipeline(
    field,
    db: FlocsDB,
    restart: bool = False,
    rundir: str | pathlib.Path | None = None,
):
    print(f"Starting ddf-pipeline for {field['target_name']} {field['sas_id_target']}")
    outdir = os.path.join(OUTPUT_DIR, field["target_name"])
    logsdir = os.path.join(OUTPUT_DIR, field["target_name"], "logs")
    if not os.path.isdir(outdir):
        os.makedirs(outdir, exist_ok=True)
    if not os.path.isdir(logsdir):
        os.makedirs(logsdir, exist_ok=True)
    target_path = get_most_recent_run(
        outdir, field["sas_id_target"], "VLBI_delay-calibration"
    )
    target_ms_path = target_path / "results_VLBI_delay-calibration"
    if not list(target_ms_path.glob("*pre-cal.ms")):
        target_path = get_most_recent_run(outdir, field["sas_id_target"], "LINC_target")
        target_ms_path = target_path / "results_LINC_target" / "results"

    if restart:
        if rundir is None:
            raise ValueError("A rundir must be supplied when restarting DDF-pipeline.")
        rundir = pathlib.Path(rundir).expanduser().resolve()
        if not rundir.is_dir():
            raise NotADirectoryError(
                f"DDF-pipeline restart directory does not exist: {rundir}"
            )

    cmd = [
        "flocs-run",
        "ddf-pipeline",
        "--scheduler",
        "slurm",
        "--slurm-time",
        "72:00:00",
        "--slurm-cores",
        "32",
        "--slurm-account",
        SLURM_ACCOUNT,
        "--slurm-queue",
        SLURM_QUEUE,
        "--rundir",
        str(rundir) if restart else PROCESSING_DIR,
        "--outdir",
        outdir,
        "--config-file",
        DDF_CONFIG,
    ]
    if restart:
        cmd.append("--restart")
    cmd.append(str(target_ms_path))
    print(shlex.join(cmd))
    db.set_status_processing(field["target_name"], "ddf", field["sas_id_target"])
    stdout_log, stderr_log = _ddf_pipeline_log_paths(field)
    log_mode = "a+" if restart else "w+"
    with (
        stdout_log.open(log_mode, encoding="utf-8") as f_out,
        stderr_log.open(log_mode, encoding="utf-8") as f_err,
    ):
        if restart:
            f_out.write(f"DDF_RESTART_ATTEMPT rundir={rundir}\n")
        f_out.write(f"$ {shlex.join(cmd)}\n")
        f_out.flush()
        print(shlex.join(cmd))
        proc = subprocess.run(cmd, text=True, stdout=f_out, stderr=f_err)
        if proc.returncode:
            raise RuntimeError("Failed to submit job.")

    jobid = get_ddf_job_id_from_log(field)
    status = poll_ddf_job(jobid, field)
    if status == "COMPLETED":
        db.set_status_finished(field["target_name"], "ddf", field["sas_id_target"])
        return

    if restart or ddf_restart_attempted(field):
        raise RuntimeError(
            f"DDF-pipeline restart for {field['target_name']} {field['sas_id_target']} failed with status {status}."
        )

    rundir = get_ddf_rundir_from_log(field)
    launch_ddf_pipeline(field, db, restart=True, rundir=rundir)

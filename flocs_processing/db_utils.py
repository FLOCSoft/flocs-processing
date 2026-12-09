from datetime import datetime, timezone
from enum import Enum
import functools
import csv
import math
import pathlib
import re
import sqlite3
import statistics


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


class FlocsDB:
    def __init__(self, dbname: str, db_table: str):
        self.DATABASE = dbname
        self.TABLE_NAME = db_table

    def record_run_start(
        self,
        name,
        target,
        run_id,
        cluster,
        user,
        host,
        input_location,
        work_directory,
        output_location,
    ):
        now = datetime.now(timezone.utc).isoformat()
        values = dict(
            name=name,
            target=target,
            run_id=run_id,
            now=now,
            cluster=cluster,
            user=user,
            host=host,
            input_location=input_location,
            work_directory=work_directory,
            output_location=output_location,
        )
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.execute(
                f"""UPDATE {self.TABLE_NAME} SET
                    processing_start_time=CASE WHEN workflow_run_id=:run_id
                        THEN COALESCE(processing_start_time, :now) ELSE :now END,
                    workflow_run_id=:run_id, processing_end_time=NULL, last_error=NULL,
                    processing_cluster=:cluster,
                    processing_user=:user, processing_host=:host,
                    input_location=:input_location, work_directory=:work_directory,
                    output_location=:output_location, last_updated_at=:now
                    WHERE target_name=:name AND sas_id_target=:target""",
                values,
            )
            if cursor.rowcount != 1:
                raise LookupError(
                    f"Expected one field {name}, target {target}; updated {cursor.rowcount}."
                )

    def record_run_end(self, run_id, error=None):
        now = datetime.now(timezone.utc).isoformat()
        with sqlite3.connect(self.DATABASE) as db:
            db.execute(
                f"""UPDATE {self.TABLE_NAME} SET processing_end_time=?, last_error=?,
                    last_updated_at=? WHERE workflow_run_id=?""",
                (now, error, now, run_id),
            )

    def get_db_columns(self, obsid: str = "", intent="%"):
        if obsid:
            obsid_valid = re.fullmatch(r"[0-9]+", obsid)
            if not obsid_valid:
                raise ValueError(f"Invalid obsid {obsid} passed to DB query.")
        valid_intent = ["vlbi-widefield", "vlbi-single-target", "%"]
        if intent not in valid_intent:
            raise ValueError(
                f"Cannot query intent {intent}. Valid options are {', '.join(valid_intent)}"
            )
        with sqlite3.connect(self.DATABASE) as db:
            db.row_factory = sqlite3.Row
            cursor = db.cursor()
            columns = "*"
            sas_id_filter = f" where sas_id_target=='{obsid}'" if obsid else ""
            if not obsid:
                intent_filter = f" where intent LIKE '{intent}'"
            else:
                intent_filter = f" and intent LIKE '{intent}'"
            status_filter = (
                " and (status=='not started' or status=='downloaded')"
                if not obsid
                else ""
            )
            field = cursor.execute(
                f"select {columns} from {self.TABLE_NAME}"
                + sas_id_filter
                + intent_filter
                + status_filter
                + " order by priority desc"
            ).fetchall()
            print(field)
        return field

    def reset_field(self, name, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status='{FIELD_STATUS.nothing.value}', last_updated_at=? where target_name=='{name}' and sas_id_target=='{target}'",
                (datetime.now(timezone.utc).isoformat(),),
            )

    def set_field_downloading(self, name, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status='{FIELD_STATUS.downloading.value}', processing_step='download', last_updated_at=? where target_name=='{name}' and sas_id_target=='{target}'",
                (datetime.now(timezone.utc).isoformat(),),
            )

    def set_field_processing(self, name, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status='{FIELD_STATUS.processing.value}', last_updated_at=? where target_name=='{name}' and sas_id_target=='{target}'",
                (datetime.now(timezone.utc).isoformat(),),
            )

    def set_field_finished(self, name, target):
        query = f"update {self.TABLE_NAME} set status='{FIELD_STATUS.processing.value}', last_updated_at=? where target_name=='{name}' and sas_id_target=='{target}'"
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(query, (datetime.now(timezone.utc).isoformat(),))

    def set_field_failed(self, name, target):
        query = f"update {self.TABLE_NAME} set status='{FIELD_STATUS.failed.value}', last_updated_at=? where target_name=='{name}' and sas_id_target=='{target}'"
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(query, (datetime.now(timezone.utc).isoformat(),))

    def set_status_nothing(self, name, identifier, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status_{identifier}={PIPELINE_STATUS.nothing.value}, last_updated_at=? where target_name=='{name}' and sas_id_target=='{target}'",
                (datetime.now(timezone.utc).isoformat(),),
            )

    def set_status_failed(self, name, identifier, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status_{identifier}={PIPELINE_STATUS.error.value}, last_updated_at=? where target_name=='{name}' and sas_id_target=='{target}'",
                (datetime.now(timezone.utc).isoformat(),),
            )

    def set_status_processing(self, name, identifier, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status_{identifier}={PIPELINE_STATUS.processing.value} where target_name=='{name}' and sas_id_target=='{target}'"
            )
            cursor.execute(
                f"update {self.TABLE_NAME} set status='{FIELD_STATUS.processing.value}', processing_step=?, last_updated_at=? where target_name=='{name}' and sas_id_target=='{target}'",
                (identifier, datetime.now(timezone.utc).isoformat()),
            )

    def set_status_await_approval(self, name, identifier, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status_{identifier}={PIPELINE_STATUS.await_approval.value}, last_updated_at=? where target_name=='{name}' and sas_id_target=='{target}'",
                (datetime.now(timezone.utc).isoformat(),),
            )

    def set_status_finished(self, name, identifier, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status_{identifier}={PIPELINE_STATUS.finished.value}, last_updated_at=? where target_name=='{name}' and sas_id_target=='{target}'",
                (datetime.now(timezone.utc).isoformat(),),
            )

    def set_status_downloaded(self, name, identifier, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status_{identifier}={PIPELINE_STATUS.downloaded.value}, last_updated_at=? where target_name=='{name}' and sas_id_target=='{target}'",
                (datetime.now(timezone.utc).isoformat(),),
            )

    def set_field_downloaded(self, name, target, number_subbands_downloaded=None):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set downloaded=1, number_subbands_downloaded=COALESCE(?, number_subbands_downloaded), last_updated_at=? where target_name==? and sas_id_target==?",
                (
                    number_subbands_downloaded,
                    datetime.now(timezone.utc).isoformat(),
                    name,
                    target,
                ),
            )

    def update_target_sas_id(self, old_sas_id: str, new_sas_id: str):
        """Replace the target SAS ID primary key after resolving an archive product."""
        if not old_sas_id or not new_sas_id:
            raise ValueError("Both old and new target SAS IDs must be provided.")
        if old_sas_id == new_sas_id:
            return

        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set sas_id_target=? where sas_id_target=?",
                (new_sas_id, old_sas_id),
            )
            if cursor.rowcount != 1:
                raise LookupError(
                    f"Expected one database row with target SAS ID {old_sas_id}, "
                    f"updated {cursor.rowcount}."
                )

    def set_delay_calibrator(self, name, target, source, phase_score, amp_score):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.execute(
                f"update {self.TABLE_NAME} set selected_delay_calibrator=?, delay_calibrator_phase_score=?, delay_calibrator_amp_score=?, last_updated_at=? where target_name==? and sas_id_target==?",
                (
                    source,
                    phase_score,
                    amp_score,
                    datetime.now(timezone.utc).isoformat(),
                    name,
                    target,
                ),
            )
            if cursor.rowcount != 1:
                raise LookupError(
                    f"Expected one field {name}, target {target}; updated {cursor.rowcount}."
                )

    def record_delay_calibrator(self, field: dict, validation_catalogue: pathlib.Path):
        sas_id = field["sas_id_target"]
        if not validation_catalogue.is_file():
            raise FileNotFoundError(
                f"Missing delay validation_catalogue CSV: {validation_catalogue}."
            )

        with validation_catalogue.open(newline="") as stream:
            reader = csv.DictReader(stream, strict=True)
            reader.fieldnames = [name.lower() for name in reader.fieldnames or []]
            rows = list(reader)

        if len(rows) != 1:
            raise RuntimeError(
                f"Expected one row in {validation_catalogue}, found {len(rows)}."
            )
        row = rows[0]
        missing = {"source_id", "phase_score", "amp_score"} - row.keys()
        if missing:
            columns = ", ".join(sorted(missing))
            raise ValueError(f"Missing columns in {validation_catalogue}: {columns}.")
        source = (row["source_id"] or "").strip()
        if not source:
            raise ValueError(f"Missing source_id in {validation_catalogue}.")

        scores = []
        for key in ("phase_score", "amp_score"):
            value = row[key]
            score = float(value or "")
            if not math.isfinite(score):
                raise ValueError(f"Encountered non-finite solution score for {value}.")
            scores.append(score)

        phase_score, amp_score = scores
        self.set_delay_calibrator(
            field["target_name"], sas_id, source, phase_score, amp_score
        )

    def set_dd_calibrator_scores(
        self,
        name: str,
        target: str,
        n_dd_calibrators: int,
        phase_min: float | None,
        phase_max: float | None,
        phase_median: float | None,
        amp_min: float | None,
        amp_max: float | None,
        amp_median: float | None,
    ):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.execute(
                f"""UPDATE {self.TABLE_NAME} SET n_dd_calibrators=?,
                    dd_calibrator_phase_score_min=?, dd_calibrator_phase_score_max=?,
                    dd_calibrator_phase_score_median=?, dd_calibrator_amp_score_min=?,
                    dd_calibrator_amp_score_max=?, dd_calibrator_amp_score_median=?,
                    last_updated_at=? WHERE target_name=? AND sas_id_target=?""",
                (
                    n_dd_calibrators,
                    phase_min,
                    phase_max,
                    phase_median,
                    amp_min,
                    amp_max,
                    amp_median,
                    datetime.now(timezone.utc).isoformat(),
                    name,
                    target,
                ),
            )
            if cursor.rowcount != 1:
                raise LookupError(
                    f"Could not save DD scores for field {name} (SAS ID {target}): "
                    f"expected one database row, found {cursor.rowcount}."
                )

    def record_dd_calibrators(self, field: dict, validation: pathlib.Path, mode: str):
        try:
            with validation.open(newline="") as stream:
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
                    values.append(
                        value if value is not None and math.isfinite(value) else None
                    )
                scores[row["source_id"]] = values
        except FileNotFoundError:
            if mode != "single_target":
                raise
            scores = {}

        phase_scores = [phase for phase, _ in scores.values() if phase is not None]
        phase_min = min(phase_scores, default=None)
        phase_max = max(phase_scores, default=None)
        phase_median = statistics.median(phase_scores) if phase_scores else None

        amp_scores = [amp for _, amp in scores.values() if amp is not None]
        amp_min = min(amp_scores, default=None)
        amp_max = max(amp_scores, default=None)
        amp_median = statistics.median(amp_scores) if amp_scores else None

        self.set_dd_calibrator_scores(
            name=field["target_name"],
            target=field["sas_id_target"],
            n_dd_calibrators=len(scores),
            phase_min=phase_min,
            phase_max=phase_max,
            phase_median=phase_median,
            amp_min=amp_min,
            amp_max=amp_max,
            amp_median=amp_median,
        )

    def set_final_calibrator(self, name, target, final_cal):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set sas_id_calibrator_final={final_cal} where target_name=='{name}' and sas_id_target=='{target}'"
            )

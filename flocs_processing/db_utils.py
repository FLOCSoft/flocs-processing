from datetime import datetime, timezone
from enum import Enum
import functools
import json
from pathlib import Path
import sqlite3
from uuid import uuid4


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

    def record_step(
        self,
        target: str,
        identifier: str,
        status: int,
        run_id: str,
        *,
        execution: dict | None = None,
        metadata: dict | None = None,
        update_only: bool = False,
    ) -> dict:
        """Record step timing and resources while SQL checkpoints remain authoritative."""
        # Store one step file per target alongside the configured SQLite database.
        database = Path(self.DATABASE).resolve()
        path = (
            database.with_name(database.name + ".steps")
            / self.TABLE_NAME
            / str(target)
            / f"{identifier}.json"
        )
        try:
            record = json.loads(path.read_text())
        except FileNotFoundError:
            record = {}
        # Keep history flat: each archived attempt has no nested attempt history.
        previous_attempts = record.pop("previous_attempts", [])
        # Job/metadata updates leave the attempt's status and timing untouched.
        if not update_only:
            now = datetime.now(timezone.utc)
            if status == PIPELINE_STATUS.processing.value:
                # Only starting an actual attempt archives the preceding record.
                if record:
                    previous_attempts.append(record)
                record = {
                    "step_name": identifier,
                    "target_sas_id": str(target),
                    "status_code": status,
                    "workflow_run_id": run_id,
                    "execution": {"step_started_at_utc": now.isoformat()},
                }
            else:
                record["status_code"] = status
                details = record["execution"]
                details["step_ended_at_utc"] = now.isoformat()
                details["step_wall_time_hours"] = (
                    now - datetime.fromisoformat(details["step_started_at_utc"])
                ).total_seconds() / 3600
        record.update(metadata or {})
        record["execution"].update(execution or {})
        record["previous_attempts"] = previous_attempts
        path.parent.mkdir(parents=True, exist_ok=True)
        # Replace atomically so readers always see a complete JSON document.
        temporary = path.with_name(path.name + "." + uuid4().hex + ".tmp")
        try:
            temporary.write_text(json.dumps(record, indent=2) + "\n")
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)
        return record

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
        valid_intent = ["vlbi-widefield", "vlbi-single-target", "%"]
        if intent not in valid_intent:
            raise ValueError(
                f"Cannot query intent {intent}. Valid options are {', '.join(valid_intent)}"
            )
        with sqlite3.connect(self.DATABASE) as db:
            db.row_factory = sqlite3.Row
            cursor = db.cursor()
            columns = "*"
            intent_filter = "" if intent == "%" else f" and intent=='{intent}'"
            if obsid:
                field = cursor.execute(
                    f"select {columns} from {self.TABLE_NAME} where sas_id_target=='{obsid}'"
                    + intent_filter
                    + " order by priority desc"
                ).fetchall()
            else:
                field = cursor.execute(
                    f"select {columns} from {self.TABLE_NAME} where (status=='not started' or status=='downloaded')"
                    + intent_filter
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

    def set_final_calibrator(self, name, target, final_cal):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set sas_id_calibrator_final={final_cal} where target_name=='{name}' and sas_id_target=='{target}'"
            )

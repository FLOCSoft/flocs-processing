from datetime import datetime, timezone
from enum import Enum
import functools
import sqlite3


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
        *,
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
                    workflow_run_id=:run_id, processing_cluster=:cluster,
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
                f"update {self.TABLE_NAME} set status='{FIELD_STATUS.nothing.value}' where target_name=='{name}' and sas_id_target=='{target}'"
            )

    def set_field_downloading(self, name, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status='{FIELD_STATUS.downloading.value}' where target_name=='{name}' and sas_id_target=='{target}'"
            )

    def set_field_processing(self, name, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status='{FIELD_STATUS.processing.value}' where target_name=='{name}' and sas_id_target=='{target}'"
            )

    def set_field_finished(self, name, target):
        query = f"update {self.TABLE_NAME} set status='{FIELD_STATUS.processing.value}' where target_name=='{name}' and sas_id_target=='{target}'"
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(query)

    def set_field_failed(self, name, target):
        query = f"update {self.TABLE_NAME} set status='{FIELD_STATUS.failed.value}' where target_name=='{name}' and sas_id_target=='{target}'"
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(query)

    def set_status_nothing(self, name, identifier, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status_{identifier}={PIPELINE_STATUS.nothing.value} where target_name=='{name}' and sas_id_target=='{target}'"
            )

    def set_status_failed(self, name, identifier, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status_{identifier}={PIPELINE_STATUS.error.value} where target_name=='{name}' and sas_id_target=='{target}'"
            )

    def set_status_processing(self, name, identifier, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status_{identifier}={PIPELINE_STATUS.processing.value} where target_name=='{name}' and sas_id_target=='{target}'"
            )
            cursor.execute(
                f"update {self.TABLE_NAME} set status='{FIELD_STATUS.processing.value}' where target_name=='{name}' and sas_id_target=='{target}'"
            )

    def set_status_await_approval(self, name, identifier, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status_{identifier}={PIPELINE_STATUS.await_approval.value} where target_name=='{name}' and sas_id_target=='{target}'"
            )

    def set_status_finished(self, name, identifier, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status_{identifier}={PIPELINE_STATUS.finished.value} where target_name=='{name}' and sas_id_target=='{target}'"
            )

    def set_status_downloaded(self, name, identifier, target):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set status_{identifier}={PIPELINE_STATUS.downloaded.value} where target_name=='{name}' and sas_id_target=='{target}'"
            )

    def set_field_downloaded(self, name, target, number_subbands_downloaded=None):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set downloaded=1, number_subbands_downloaded=COALESCE(?, number_subbands_downloaded) where target_name==? and sas_id_target==?",
                (number_subbands_downloaded, name, target),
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

    def set_final_calibrator(self, name, target, final_cal):
        with sqlite3.connect(self.DATABASE) as db:
            cursor = db.cursor()
            cursor.execute(
                f"update {self.TABLE_NAME} set sas_id_calibrator_final={final_cal} where target_name=='{name}' and sas_id_target=='{target}'"
            )

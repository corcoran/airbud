"""Seeds 14 days of demo history, variables and connections through Airflow's ORM.

Runs inside the scheduler container:
    docker compose -p airflow-tui-demo exec -T scheduler python /opt/airflow/seed/seed_history.py

Seeded runs have no creating_job_id; the scheduler always sets one. That is how a re-run finds
and replaces its own rows without touching anything the scheduler created.
"""

import random
import shutil
import socket
import time
import traceback
from datetime import timedelta
from pathlib import Path

from airflow.models import Connection, DagBag, DagRun, TaskInstance, Variable
from airflow.models.renderedtifields import RenderedTaskInstanceFields
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.tasklog import LogTemplate
from airflow.utils import timezone
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunType
from sqlalchemy import delete, func, select, tuple_

DAGS_DIR = "/opt/airflow/dags"
LOGS_DIR = Path("/opt/airflow/logs")
DAYS = 14
HOST = socket.gethostname()
# Typical seconds per task; everything else takes 2.2 s (work(2) plus Airflow overhead).
TYPICAL = {"snapshot": 90.5, "extract": 2.4, "load_rows": 0.2, "process": 1.1, "wait": 31.0}
REAL_FAILURES = {"reports_ingest": "load_rows", "prices_every_5m": "run", "mapped_fanout": "process"}

rng = random.Random(2026)


def stamp(t):
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}+0000"


def real_traceback(fn, *args):
    """Calls fn and returns its traceback without this script's own frame."""
    try:
        fn(*args)
    except Exception as e:  # noqa: BLE001
        return "".join(traceback.format_exception(type(e), e, e.__traceback__.tb_next))
    raise SystemExit(f"{fn} did not fail")


def failure_traces(bag):
    time.sleep = lambda _s: None
    random.random = lambda: 0.0
    mapped = bag.get_dag("mapped_fanout").get_task("process")
    return {
        "reports_ingest": real_traceback(bag.get_dag("reports_ingest").get_task("load_rows").python_callable),
        "prices_every_5m": real_traceback(bag.get_dag("prices_every_5m").get_task("run").python_callable),
        "mapped_fanout": real_traceback(mapped.python_callable, 7),
    }


def clear_previous(session, dag_ids):
    seeded = select(DagRun.dag_id, DagRun.run_id).where(
        DagRun.dag_id.in_(dag_ids), DagRun.run_type == DagRunType.SCHEDULED, DagRun.creating_job_id.is_(None)
    )
    rows = session.execute(seeded).all()
    for model in (RenderedTaskInstanceFields, TaskInstance, DagRun):
        stmt = delete(model).where(tuple_(model.dag_id, model.run_id).in_(seeded))
        session.execute(stmt, execution_options={"synchronize_session": False})
    session.commit()
    for dag_id, run_id in rows:
        shutil.rmtree(LOGS_DIR / f"dag_id={dag_id}" / f"run_id={run_id}", ignore_errors=True)
    print(f"removed {len(rows)} earlier seeded runs")


def pick_intervals(dag, now, scheduler_runs):
    """Complete intervals from the last 14 days (at least 3), ending before the scheduler's first run."""
    earliest = max(now - timedelta(days=35), dag.start_date)
    infos = [i for i in dag.iter_dagrun_infos_between(earliest, now) if i.data_interval.end <= now]
    if scheduler_runs:
        cut = min(r.data_interval_start for r in scheduler_runs)
        infos = [i for i in infos if i.data_interval.end <= cut]
    else:
        infos = infos[:-1]
    window = now.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=DAYS)
    recent = [i for i in infos if i.data_interval.start >= window]
    return recent if len(recent) >= 3 else infos[-3:]


def plan(dag_id, infos, now, scheduler_runs):
    """Returns (failed run indexes, late run indexes, skipped run indexes)."""
    today = now.date()
    day = lambda i: infos[i].data_interval.end.date()  # noqa: E731
    failed, late, skipped = set(), set(), set()
    if dag_id == "reports_ingest":
        days = {r.data_interval_end.date() for r in scheduler_runs if r.state == DagRunState.FAILED}
        days.add(today - timedelta(days=1))
        older = [d for d in sorted({day(i) for i in range(len(infos))}) if d < today - timedelta(days=1)]
        while len(days) < 3 and older:
            days.add(older.pop(rng.randrange(len(older))))
        failed = {i for i in range(len(infos)) if day(i) in days}
    elif dag_id == "prices_every_5m":
        yesterday = [i for i in range(len(infos)) if day(i) == today - timedelta(days=1)]
        failed = set(rng.sample(yesterday, 2))
        recent = [i for i in range(len(infos)) if day(i) == today]
        failed |= set(rng.sample(recent, min(1, len(recent))))
    elif dag_id == "mapped_fanout":
        failed = set(range(len(infos)))
    elif dag_id == "backup_nightly":
        late = set(rng.sample(range(len(infos)), 2))
    elif dag_id == "weather_hourly":
        gap = today - timedelta(days=3)
        skipped = {
            i
            for i, info in enumerate(infos)
            if info.logical_date.date() == gap and info.logical_date.hour in (10, 11, 12)
        }
    elif dag_id == "paused_legacy":
        skipped = {i for i, info in enumerate(infos) if info.data_interval.end > now - timedelta(days=5)}
    return failed, late, skipped


def task_log(ti, dag, run, state, start, end, trace):
    ctx = f"dag_id={ti.dag_id}, task_id={ti.task_id}, run_id={ti.run_id}"
    times = f"execution_date={run.execution_date:%Y%m%dT%H%M%S}, start_date={start:%Y%m%dT%H%M%S}"
    times += f", end_date={end:%Y%m%dT%H%M%S}"
    op = dag.get_task(ti.task_id).task_type
    lines = [
        (start, "INFO", "Starting attempt 1 of 1"),
        (start, "INFO", f"Executing <Task({op}): {ti.task_id}> on {run.execution_date}"),
        (start, "INFO", f"Running <TaskInstance: {ti.dag_id}.{ti.task_id} {ti.run_id} [running]> on host {HOST}"),
    ]
    if ti.task_id == "wait":
        lines.append((start, "INFO", "Pausing task as DEFERRED. Resuming after the trigger fires"))
    if state == TaskInstanceState.FAILED:
        lines.append((end, "ERROR", "Task failed with exception\n" + trace.rstrip()))
        lines.append((end, "INFO", f"Marking task as FAILED. {ctx}, {times}"))
    else:
        lines.append((end, "INFO", "Done. Returned value was: None"))
        lines.append((end, "INFO", f"Marking task as SUCCESS. {ctx}, {times}"))
    lines.append((end, "INFO", f"Task exited with return code {1 if state == TaskInstanceState.FAILED else 0}"))
    return "".join(f"[{stamp(t)}] {{taskinstance.py}} {lvl} - {msg}\n" for t, lvl, msg in lines)


def write_log(ti, text):
    parts = [f"dag_id={ti.dag_id}", f"run_id={ti.run_id}", f"task_id={ti.task_id}"]
    if ti.map_index >= 0:
        parts.append(f"map_index={ti.map_index}")
    path = LOGS_DIR.joinpath(*parts, "attempt=1.log")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def add_run(session, dag, info, failed, late, traces, dag_hash, log_template_id):
    end = info.data_interval.end
    delay = rng.uniform(15 * 60, 50 * 60) if late else rng.uniform(0, 90)
    start = end + timedelta(seconds=delay)
    run = DagRun(
        dag_id=dag.dag_id,
        run_id=DagRun.generate_run_id(DagRunType.SCHEDULED, info.logical_date),
        execution_date=info.logical_date,
        start_date=start,
        queued_at=start - timedelta(seconds=rng.uniform(0.1, 0.9)),
        external_trigger=False,
        state=DagRunState.FAILED if failed else DagRunState.SUCCESS,
        run_type=DagRunType.SCHEDULED,
        dag_hash=dag_hash,
        data_interval=info.data_interval,
    )
    run.log_template_id = log_template_id
    run.consumed_dataset_events = []
    session.add(run)
    session.flush()
    run.dag = dag
    run.verify_integrity(session=session)

    scale = rng.uniform(0.8, 1.2)
    tis = run.get_task_instances(session=session)
    t = start + timedelta(seconds=1.2 * scale)
    logs = []
    for task in dag.topological_sort():
        group = sorted((ti for ti in tis if ti.task_id == task.task_id), key=lambda ti: ti.map_index)
        ends = []
        for ti in group:
            ti_start = t + timedelta(seconds=rng.uniform(0, 1.0) if len(group) > 1 else 0)
            ti_end = ti_start + timedelta(seconds=TYPICAL.get(task.task_id, 2.2) * scale)
            fails = failed and task.task_id == REAL_FAILURES.get(dag.dag_id) and ti.map_index in (-1, 6)
            ti.state = TaskInstanceState.FAILED if fails else TaskInstanceState.SUCCESS
            ti.start_date, ti.end_date = ti_start, ti_end
            ti.queued_dttm = ti_start - timedelta(seconds=rng.uniform(0.2, 1.0))
            ti.duration = (ti_end - ti_start).total_seconds()
            ti.try_number, ti.max_tries = 1, 0
            ti.hostname, ti.unixname, ti.pid = HOST, "airflow", rng.randint(200, 30000)
            ti.task = task
            if task.task_type != "TimeDeltaSensorAsync":
                kwargs = {"item": ti.map_index + 1} if ti.map_index >= 0 else {}
                fields = {"op_args": [], "op_kwargs": kwargs, "templates_dict": None}
                session.add(RenderedTaskInstanceFields(ti, render_templates=False, rendered_fields=fields))
            logs.append((ti, task_log(ti, dag, run, ti.state, ti_start, ti_end, traces.get(dag.dag_id, ""))))
            ends.append(ti_end)
        t = max(ends) + timedelta(seconds=1.5 * scale)
    run.end_date = t - timedelta(seconds=1.1 * scale)
    run.last_scheduling_decision = run.end_date
    for ti, text in logs:
        write_log(ti, text)


def seed_runs(session, bag, traces):
    now = timezone.utcnow()
    dags = [d for _, d in sorted(bag.dags.items()) if d.timetable.can_be_scheduled]
    clear_previous(session, [d.dag_id for d in dags])
    template_id = session.scalar(select(func.max(LogTemplate.id)))
    for dag in dags:
        sched = session.scalars(
            select(DagRun).where(DagRun.dag_id == dag.dag_id, DagRun.creating_job_id.is_not(None))
        ).all()
        infos = pick_intervals(dag, now, sched)
        failed, late, skipped = plan(dag.dag_id, infos, now, sched)
        dag_hash = SerializedDagModel.get_latest_version_hash(dag.dag_id, session=session)
        count = 0
        for i, info in enumerate(infos):
            if i in skipped:
                continue
            add_run(session, dag, info, i in failed, i in late, traces, dag_hash, template_id)
            count += 1
            if count % 200 == 0:
                session.commit()
        session.commit()
        print(f"{dag.dag_id}: {count} runs, {len(failed)} failed, {len(late)} late, {len(skipped)} skipped")


def seed_config(session, today):
    for key, value, as_json, desc in [
        ("reports_sites", ["north", "south", "east", "west"], True, "Sites the report DAGs cover"),
        ("season_end", f"{today.year}-12-31", False, "Last day of the reporting season"),
        ("demo_api_key", "demo-not-a-real-key", False, "Placeholder; not a real key"),
        ("alert_channel", "#data-alerts", False, "Where failure alerts go"),
    ]:
        Variable.set(key, value, description=desc, serialize_json=as_json, session=session)
    conns = [
        Connection(
            conn_id="warehouse",
            conn_type="postgres",
            host="warehouse.demo.example",
            port=5432,
            schema="analytics",
            login="etl_user",
            password="demo-password",
            extra='{"sslmode": "require", "connect_timeout": 10}',
        ),
        Connection(
            conn_id="notify_http",
            conn_type="http",
            host="https://hooks.demo.example",
            extra="X-Demo-Header: not json",
        ),
        Connection(conn_id="aws_default", conn_type="aws", extra='{"region_name": "eu-west-1"}'),
    ]
    session.execute(delete(Connection).where(Connection.conn_id.in_([c.conn_id for c in conns])))
    session.add_all(conns)
    session.commit()


def main():
    bag = DagBag(DAGS_DIR, include_examples=False)
    traces = failure_traces(bag)
    with create_session() as session:
        seed_runs(session, bag, traces)
        seed_config(session, timezone.utcnow().date())
    print("seed done")


if __name__ == "__main__":
    main()

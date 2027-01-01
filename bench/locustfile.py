import os
import random
import time
from itertools import count

import psycopg
from dotenv import load_dotenv
from locust import LoadTestShape, User, between, events, task

load_dotenv()

PORT = int(os.getenv("TARGET_PORT", os.getenv("PRIMARY_PORT", 5433)))
PROFILE = os.getenv("WORKLOAD_PROFILE", "baseline").lower()
DSN = (
    f"host=localhost port={PORT} dbname=app user=postgres "
    f"password={os.getenv('PG_PASSWORD', 'postgres')}"
)

_ryw_account_ids = count(1)


class PgUser(User):
    wait_time = between(0.01, 0.1)

    def on_start(self):
        self.conn = None
        self.conn = psycopg.connect(DSN, autocommit=True)
        self.ryw_account_id = next(_ryw_account_ids)

    def on_stop(self):
        conn = getattr(self, "conn", None)
        if conn is not None:
            conn.close()

    def _timed(self, name, fn):
        t0 = time.perf_counter()
        exc = None
        try:
            fn()
        except Exception as e:
            exc = e

        events.request.fire(
            request_type="PG",
            name=name,
            response_time=(time.perf_counter() - t0) * 1000,
            response_length=0,
            exception=exc,
            context={},
        )

    def point_read(self):
        i = random.randint(1, 1000)
        self._timed(
            "point_read",
            lambda: self.conn.execute(
                "select * from accounts where id=%s", (i,)
            ).fetchone(),
        )

    def report_query(self):
        self._timed(
            "report_query",
            lambda: self.conn.execute(
                "select account_id, sum(amount) from orders "
                "group by account_id order by 2 desc limit 20"
            ).fetchall(),
        )


    def filtered_orders(self):
        account_id = random.randint(1, 1000)
        self._timed(
            "filtered_orders",
            lambda: self.conn.execute(
                "select id, amount from orders "
                "where account_id=%s order by id desc limit 50",
                (account_id,),
            ).fetchall(),
        )

    def account_summary(self):
        account_id = random.randint(1, 1000)
        self._timed(
            "account_summary",
            lambda: self.conn.execute(
                "select account_id, count(*), sum(amount), avg(amount) "
                "from orders where account_id=%s group by account_id",
                (account_id,),
            ).fetchall(),
        )

    def order_id_range(self):
        start_id = random.randint(1, 199000)
        end_id = start_id + 999
        self._timed(
            "order_id_range",
            lambda: self.conn.execute(
                "select id, account_id, amount from orders "
                "where id between %s and %s order by id",
                (start_id, end_id),
            ).fetchall(),
        )

    def account_order_join(self):
        account_id = random.randint(1, 1000)
        self._timed(
            "account_order_join",
            lambda: self.conn.execute(
                "select a.id, a.balance, count(o.id), "
                "coalesce(sum(o.amount), 0) "
                "from accounts a left join orders o "
                "on o.account_id=a.id "
                "where a.id=%s group by a.id, a.balance",
                (account_id,),
            ).fetchall(),
        )

    def write_then_read(self):
        i = self.ryw_account_id
        marker = random.randint(1, 10**9)

        def run():
            self.conn.execute(
                "update accounts set balance=%s where id=%s", (marker, i)
            )
            got = self.conn.execute(
                "select balance from accounts where id=%s", (i,)
            ).fetchone()[0]

            if int(got) != marker:
                raise AssertionError(
                    f"RYW violation: wrote {marker}, read {got}"
                )

        self._timed("write_then_read", run)

    if PROFILE == "point_read":
        @task
        def point_read_workload(self):
            self.point_read()

    elif PROFILE == "read":
        @task
        def read_workload(self):
            self.point_read() if random.random() < 0.8 else self.report_query()

    elif PROFILE == "report":
        @task
        def report_workload(self):
            self.report_query()

    elif PROFILE == "write":
        @task
        def write_workload(self):
            self.write_then_read()

    elif PROFILE == "mixed":
        @task(7)
        def read_workload(self):
            self.point_read()

        @task(3)
        def write_workload(self):
            self.write_then_read()

    elif PROFILE == "bursty":
        @task(7)
        def read_workload(self):
            self.point_read()

        @task(3)
        def write_workload(self):
            self.write_then_read()

    elif PROFILE == "diverse":
        @task(2)
        def point_read_task(self):
            self.point_read()

        @task(2)
        def filtered_orders_task(self):
            self.filtered_orders()

        @task(2)
        def account_summary_task(self):
            self.account_summary()

        @task(1)
        def order_id_range_task(self):
            self.order_id_range()

        @task(1)
        def account_order_join_task(self):
            self.account_order_join()

        @task(1)
        def report_task(self):
            self.report_query()

    elif PROFILE == "baseline":
        @task(8)
        def point_read_task(self):
            self.point_read()

        @task(2)
        def report_query_task(self):
            self.report_query()

        @task(2)
        def write_task(self):
            self.write_then_read()

    else:
        raise ValueError(f"Unknown WORKLOAD_PROFILE: {PROFILE}")


if PROFILE == "bursty":
    class BurstShape(LoadTestShape):
        def tick(self):
            run_time = self.get_run_time()

            if run_time < 10:
                return 5, 5
            if run_time < 20:
                return 50, 45
            if run_time < 30:
                return 5, 45
            if run_time < 40:
                return 50, 45

            return None

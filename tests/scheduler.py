#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""Unit tests for scheduler.py"""

import datetime
import sys
import tempfile
import time

from pydal import DAL, Field
from pydal._globals import THREAD_LOCAL
from pydal.backend_base import BaseAdapter
from pydal.connection import ConnectionPool
from pydal.tools.scheduler import Scheduler, delta, now

from ._compat import unittest


class TestScheduler(unittest.TestCase):
    def tearDown(self):
        # The test creates a DAL with folder= a tempdir that is then
        # deleted; reset the thread-local folder so it cannot poison
        # subsequent tests.
        BaseAdapter.set_folder("")

    @unittest.skipIf(sys.platform == "win32", "signal.SIGCHLD is not available on Windows")
    def test_scheduler(self):
        completed_tasks = []

        def mytask():
            print(f"hello world {datetime.datetime.now()}")
            return "Done!"

        with tempfile.TemporaryDirectory() as tempdir:
            db = DAL("sqlite://store.sqllite", folder=tempdir)
            scheduler = Scheduler(db, sleep_time=1, max_concurrent_runs=1)
            db(db.task_run).delete()
            # a task that says hello
            scheduler.register_task("hello", mytask)
            scheduler.register_task("periodic", mytask)
            # a task that fails if x is 0
            scheduler.register_task("fail", lambda x: 1 / x)
            # task that takes 10 seconds
            scheduler.register_task("long", lambda: time.sleep(10))
            # enqueue a run for the fail task with input x=0 (for indeed fails)
            scheduler.enqueue_run(name="fail", inputs={"x": 0})
            # a run that takes 10s but with timeout of 1s so timeouts
            scheduler.enqueue_run(name="long", timeout=1)
            # a run scheduled to start in 20s
            scheduler.enqueue_run(name="hello", scheduled_for=now() + delta(2))
            # a regular run to start asap
            scheduler.enqueue_run(name="hello")
            # a run that should rerun every 10s
            scheduler.enqueue_run(name="periodic", period=2)
            db.commit()
            scheduler.start()
            while True:
                # do not all more than 3 periodic tasks
                if db(db.task_run.name == "periodic").count() > 3:
                    db(db.task_run.name == "periodic")(
                        db.task_run.status == "queued"
                    ).delete()
                    db.commit()
                    break
                time.sleep(0.1)
            scheduler.stop()
            self.assertEqual(db(db.task_run).count(), 7)
            self.assertEqual(db(db.task_run.status == "queued").count(), 0)
            self.assertEqual(db(db.task_run.status == "timeout").count(), 1)
            self.assertEqual(db(db.task_run.status == "completed").count(), 5)
            self.assertEqual(db(db.task_run.status == "failed").count(), 1)
            # for run in db(db.task_run).select():
            #     print(run.name, run.status, run.log)
            db.close()


@unittest.skipIf(sys.platform == "win32", "signal.SIGCHLD is not available on Windows")
class TestSchedulerConnection(unittest.TestCase):
    """The database may drop the connection while a long task runs."""

    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.db = DAL("sqlite://store.sqlite", folder=self.tempdir.name, pool_size=5)
        self.scheduler = Scheduler(self.db, folder=self.tempdir.name)
        self.db.define_table("thing", Field("name"))
        self.db.commit()

    def tearDown(self):
        self.db.close()
        ConnectionPool.POOLS.pop(self.db._uri, None)
        BaseAdapter.set_folder("")
        self.tempdir.cleanup()

    def run_task(self, task):
        """Runs the task as the child process does, returns its task_run"""
        self.scheduler.register_task("task", task)
        run_id = self.scheduler.enqueue_run("task")
        self.scheduler.safe_exec_child(self.scheduler.next_run())
        return self.db.task_run[run_id]

    def drop_connection(self):
        self.db._adapter.connection.close()

    def test_no_connection_held_during_task(self):
        adapter = self.db._adapter

        def task():
            return getattr(THREAD_LOCAL, adapter._connection_uname_, None) is None

        run = self.run_task(task)
        self.assertEqual((run.status, run.output), ("completed", True))

    def test_connection_lost_after_read(self):
        def task():
            count = self.db(self.db.thing).count()
            self.drop_connection()
            return count

        run = self.run_task(task)
        self.assertEqual((run.status, run.output), ("completed", 0))

    def test_connection_lost_after_commit(self):
        def task():
            self.db.thing.insert(name="a")
            self.db.commit()
            self.drop_connection()

        self.assertEqual(self.run_task(task).status, "completed")
        self.assertEqual(self.db(self.db.thing).count(), 1)

    def test_connection_lost_before_commit(self):
        def task():
            self.db.thing.insert(name="a")
            self.drop_connection()

        run = self.run_task(task)
        self.assertEqual(run.status, "failed")
        self.assertIn("<traceback>", run.log)
        self.assertEqual(self.db(self.db.thing).count(), 0)

    def test_connection_lost_in_failed_task(self):
        def task():
            self.drop_connection()
            return 1 / 0

        run = self.run_task(task)
        self.assertEqual(run.status, "failed")
        self.assertIn("ZeroDivisionError", run.log)

    def test_uncommitted_writes_are_committed(self):
        self.assertEqual(
            self.run_task(lambda: int(self.db.thing.insert(name="a"))).status,
            "completed",
        )
        self.assertEqual(self.db(self.db.thing).count(), 1)

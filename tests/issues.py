# -*- coding: utf-8 -*-
"""
Regression tests for issues reported on GitHub.
"""

import copy
import datetime
import json
import os
import pickle
import shutil
import tempfile

from pydal import DAL, Field, RawSQL
from pydal.backend_base import BaseAdapter
from pydal.backends.db2 import DB2Representer
from pydal.backends.informix import InformixRepresenter
from pydal.backends.oracle import OracleRepresenter

from ._adapt import DEFAULT_URI, IS_POSTGRESQL, IS_SQLITE
from ._compat import unittest
from ._helpers import DALtest


class TestBelongsString(DALtest):
    """#766: a plain string given to belongs() went into the query as SQL."""

    def setUp(self):
        self.db = self.connect()
        self.db.define_table("tt", Field("aa"))
        for value in "abc":
            self.db.tt.insert(aa=value)

    def test_plain_string_is_refused(self):
        tt = self.db.tt
        for value in ("'x') OR (1=1);", "a", "", "SELECT aa FROM tt;"):
            with self.assertRaises(TypeError):
                tt.aa.belongs(value)

    def test_string_from_a_subquery_loses_trust_when_changed(self):
        tt = self.db.tt
        sql = self.db(tt.aa == "a")._select(tt.aa)
        for value in (sql[:-1], sql + " ", str.__str__(sql) + "", "%s" % (sql + "")):
            with self.assertRaises(TypeError):
                tt.aa.belongs(value)
        with self.assertRaises(TypeError):
            tt.aa.belongs(json.loads(json.dumps(sql)))

    def test_select_text_is_accepted(self):
        db, tt = self.db, self.db.tt
        sql = db(tt.aa == "a")._select(tt.aa)
        self.assertIsInstance(sql, str)
        for value in (sql, copy.copy(sql), pickle.loads(pickle.dumps(sql))):
            self.assertEqual(db(tt.aa.belongs(value)).count(), 1)
        self.assertEqual(db(~tt.aa.belongs(sql)).count(), 2)
        self.assertEqual(db(tt.id.belongs(tt.aa == "a")).count(), 1)

    def test_raw_sql_is_accepted(self):
        db, tt = self.db, self.db.tt
        for sql in ("'a','b'", "'a','b';"):
            self.assertEqual(db(tt.aa.belongs(RawSQL(sql))).count(), 2)
            query = str(tt.aa.belongs(RawSQL(sql)))
            self.assertIn("IN ('a','b'))", query)


@unittest.skipUnless(IS_SQLITE, "SQLite has no FOR UPDATE")
class TestSQLiteForUpdate(unittest.TestCase):
    """#568: for_update=True was a syntax error on SQLite."""

    def setUp(self):
        self.folder = tempfile.mkdtemp()
        # the folder is remembered by the thread: do not leave it to other tests
        self.addCleanup(BaseAdapter.set_folder, "")
        self.addCleanup(shutil.rmtree, self.folder)
        self.db = self.connect()
        self.db.tt.insert(aa="1")
        self.db.commit()

    def connect(self):
        db = DAL(
            "sqlite://test.db",
            folder=self.folder,
            driver_args={"timeout": 0.1},
            db_uid=os.urandom(8).hex(),
        )
        self.addCleanup(db.close)
        db.define_table("tt", Field("aa"))
        return db

    def test_select(self):
        db = self.db
        self.assertNotIn("FOR UPDATE", db(db.tt)._select(for_update=True))
        for _ in range(2):  # the second one is inside the transaction
            self.assertEqual(len(db(db.tt).select(for_update=True)), 1)
        db.tt.insert(aa="2")
        self.assertEqual(len(db(db.tt).select(for_update=True)), 2)
        db.rollback()
        self.assertEqual(db(db.tt).count(), 1)
        self.assertEqual(db.tt(1, _for_update=True).aa, "1")
        # a join does not take the same way to SQL
        left = db.tt.with_alias("other")
        rows = db(db.tt).select(left=left.on(left.id == db.tt.id), for_update=True)
        self.assertEqual(len(rows), 1)

    def check_lock(self, select):
        other = self.connect()
        list(select(self.db(self.db.tt), for_update=True))
        with self.assertRaises(Exception) as caught:
            other.tt.insert(aa="2")
        self.assertIn("locked", str(caught.exception))
        other.rollback()
        self.db.commit()
        other.tt.insert(aa="2")
        other.commit()

    def test_select_locks(self):
        self.check_lock(lambda dbset, **kw: dbset.select(**kw))

    def test_iterselect_locks(self):
        self.check_lock(lambda dbset, **kw: dbset.iterselect(**kw))


class TestNoneRepresentation(unittest.TestCase):
    """#550, #511: None was written as the text 'None'."""

    def test_none(self):
        adapter = DAL("sqlite:memory")._adapter
        moment = datetime.datetime(2027, 1, 2, 3, 4, 5)
        for cls in (OracleRepresenter, DB2Representer, InformixRepresenter):
            representer = cls(adapter)
            for kind in ("date", "datetime", "time", "blob", "string", "integer"):
                with self.subTest(cls=cls.__name__, kind=kind):
                    self.assertEqual(representer.represent(None, kind), "NULL")
            self.assertIn("2027-01-02", representer.represent(moment, "datetime"))
            self.assertIn("2027-01-02", representer.represent(moment.date(), "date"))


@unittest.skipUnless(IS_POSTGRESQL or IS_SQLITE, "checked on these only")
class TestNotNullMigration(unittest.TestCase):
    """#675, #356: migrating a NOT NULL field of a table that has rows."""

    def setUp(self):
        self.folder = tempfile.mkdtemp()
        # the folder is remembered by the thread: do not leave it to other tests
        self.addCleanup(BaseAdapter.set_folder, "")
        self.addCleanup(shutil.rmtree, self.folder)
        uri = "sqlite://test.db" if IS_SQLITE else DEFAULT_URI
        self.connect = lambda: DAL(uri, folder=self.folder)
        self.addCleanup(self.drop)

    def drop(self):
        db = self.connect()
        for name in ("nn_child", "nn_parent"):
            db.executesql("DROP TABLE IF EXISTS %s" % name)
        db.commit()
        db.close()

    def migrate(self, *steps):
        """Define the table in each way in turn, with one row from the start."""
        for index, field in enumerate(steps):
            db = self.connect()
            db.define_table("nn_parent", Field("name"))
            db.define_table("nn_child", field())
            if not index:
                parent = db.nn_parent.insert(name="x")
                value = parent if "reference" in db.nn_child.val.type else "1"
                db.nn_child.insert(val=value)
            db.commit()
            value = db(db.nn_child).select().first().val
            if index == len(steps) - 1 and IS_POSTGRESQL:
                with self.assertRaises(Exception) as caught:
                    db.executesql("INSERT INTO nn_child (val) VALUES (NULL)")
                self.assertIn("null value", str(caught.exception))
                db.rollback()
            db.close()
        return value

    def test_type(self):
        value = self.migrate(
            lambda: Field("val", notnull=True),
            lambda: Field("val", "text", notnull=True),
        )
        self.assertEqual(value, "1")

    def test_unique(self):
        value = self.migrate(
            lambda: Field("val", notnull=True, unique=True),
            lambda: Field("val", "text", notnull=True, unique=True),
        )
        self.assertEqual(value, "1")

    def test_becomes_notnull(self):
        value = self.migrate(
            lambda: Field("val"), lambda: Field("val", notnull=True)
        )
        self.assertEqual(value, "1")

    def test_default(self):
        value = self.migrate(
            lambda: Field("val", notnull=True, default="d NOT NULL"),
            lambda: Field("val", "text", notnull=True, default="d NOT NULL"),
        )
        self.assertEqual(value, "1")

    def test_rname(self):
        db = self.connect()
        db.define_table("nn_child", Field("val", notnull=True))
        db.nn_child.insert(val="1")
        db.commit()
        db.close()
        db = self.connect()
        db.define_table("nn_child", Field("val", rname="other", notnull=True, default="d"))
        self.assertEqual(db(db.nn_child).select().first().val, "1")
        db.close()

    @unittest.skipUnless(IS_POSTGRESQL, "SQLite cannot add such a column")
    def test_rname_without_default(self):
        for kind in ("string", "reference nn_parent"):
            for rname in ("val", "other"):
                db = self.connect()
                db.define_table("nn_parent", Field("name"))
                db.define_table("nn_child", Field("val", kind, rname=rname, notnull=True))
                if rname == "val":
                    db.nn_child.insert(val=db.nn_parent.insert(name="x"))
                db.commit()
                self.assertEqual(db(db.nn_child).count(), 1)
                self.assertTrue(db(db.nn_child).select().first().val)
                if rname == "other":
                    db.nn_child.drop()
                    db.nn_parent.drop()
                    db.commit()
                db.close()

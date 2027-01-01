# -*- coding: utf-8 -*-

"""Threads and subqueries, where the AST and legacy paths meet."""

import sys
import threading

from pydal import DAL, Field

from ._adapt import IS_NOSQL
from ._compat import unittest


@unittest.skipIf(IS_NOSQL, "SQL-only")
class TestSubqueryPaths(unittest.TestCase):
    def setUp(self):
        db = self.db = DAL("sqlite:memory")
        db.define_table("person", Field("name"), Field("nickname"))
        db.define_table(
            "pet",
            Field("owner", "reference person"),
            Field("name"),
            Field("age", "integer"),
        )
        db.define_table("house", Field("owner", "reference person"), Field("city"))
        alice = db.person.insert(name="Alice", nickname="Rex")
        bob = db.person.insert(name="Bob", nickname="B")
        db.pet.insert(owner=alice, name="Rex", age=3)
        db.pet.insert(owner=bob, name="Tom", age=1)
        db.house.insert(owner=alice, city="Berlin")
        db.house.insert(owner=bob, city="Rome")

    def tearDown(self):
        self.db.close()

    def test_threads_do_not_share_parameters(self):
        db = self.db
        wrong = []

        def compile_many(name):
            for i in range(1500):
                try:
                    query = (db.pet.name == name) & (db.pet.age == i)
                    sql = db._adapter._select_wcols(query, [db.pet.id])[1]
                    if list(sql.params) != [name, i] or sql.count("?") != 2:
                        wrong.append((name, i, str(sql), sql.params))
                    if "?" in db(query)._select(db.pet.id):
                        wrong.append("_select is not inline")
                except Exception as err:
                    wrong.append(repr(err))

        interval = sys.getswitchinterval()
        sys.setswitchinterval(1e-6)
        try:
            threads = [
                threading.Thread(target=compile_many, args=("t%i" % k,))
                for k in range(4)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        finally:
            sys.setswitchinterval(interval)
        self.assertEqual(wrong[:3], [])

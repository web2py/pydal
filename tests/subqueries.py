# -*- coding: utf-8 -*-

"""Subqueries, custom ops and threads, where the AST and legacy paths meet."""

import sys
import threading

from pydal import DAL, Field
from pydal.objects import Expression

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

    def subqueries(self, query, *fields, **attributes):
        yield self.db(query).nested_select(*fields, **dict(attributes))
        yield self.db(query).subselect(*fields, **dict(attributes))

    def test_multi_table_count(self):
        # count() on two tables takes the legacy path
        db = self.db
        for sub in self.subqueries(db.pet.name == "Rex", db.pet.owner):
            query = (db.person.id == db.house.owner) & db.person.id.belongs(sub)
            self.assertEqual(db(query).count(), 1)
            self.assertEqual(len(db(query).select()), 1)

    def test_multi_table_count_correlated(self):
        db = self.db
        query = (db.pet.owner == db.person.id) & (db.pet.name == db.person.nickname)
        for sub in self.subqueries(query, db.pet.owner):
            outer = (db.person.id == db.house.owner) & db.person.id.belongs(sub)
            self.assertEqual(db(outer).count(), 1)
            self.assertEqual(db(outer)._count().count('FROM "pet"'), 1)
            self.assertEqual(db(outer)._count().count('FROM "pet","person"'), 0)

    def test_join_and_left(self):
        # join= with left= takes the legacy path too
        db = self.db
        for sub in self.subqueries(db.pet.name == "Rex", db.pet.owner):
            rows = db(db.person.id.belongs(sub)).select(
                db.person.name,
                join=db.house.on(db.house.owner == db.person.id),
                left=db.pet.on(db.pet.owner == db.person.id),
            )
            self.assertEqual([r.name for r in rows], ["Alice"])

    def test_nested_select_executes_with_bound_values(self):
        db = self.db
        sub = db(db.pet.name == "Rex").nested_select(db.pet.age)
        self.assertIn("'Rex'", str(sub))
        self.assertEqual(sub().first().age, 3)
        self.assertIn("?", db._lastsql[0])

    def test_same_table(self):
        db = self.db
        for sub in self.subqueries(db.pet.age > 2, db.pet.id):
            query = db.pet.id.belongs(sub)
            self.assertEqual([r.name for r in db(query).select()], ["Rex"])
            self.assertEqual(db(query).count(), 1)
            joined = query & (db.pet.owner == db.person.id)
            self.assertEqual(db(joined).count(), 1)
            self.assertEqual(db(query).update(name="Max"), 1)
            self.assertEqual(db(query).delete(), 1)
            db.rollback()
            self.setUp()
            db = self.db

    def test_dropped_anchor_table(self):
        db = self.db
        for sub in self.subqueries(
            db.pet.age > 2,
            db.pet.id,
            left=db.house.on(db.house.owner == db.pet.owner),
        ):
            with self.assertRaisesRegex(SyntaxError, "correlated=False"):
                db(db.pet.id.belongs(sub)).select()
        for sub in self.subqueries(
            db.pet.age > 2,
            db.pet.id,
            left=db.house.on(db.house.owner == db.pet.owner),
            correlated=False,
        ):
            self.assertEqual(len(db(db.pet.id.belongs(sub)).select()), 1)

    def test_count_on_alias(self):
        db = self.db
        p = db.person.with_alias("p")
        for sub in self.subqueries(db.pet.owner == p.id, db.pet.owner):
            sql = db(p.id.belongs(sub))._count()
            self.assertIn('FROM "pet" WHERE', sql)
            self.assertEqual(db(p.id.belongs(sub)).count(), 2)

    def test_parameter_order(self):
        db = self.db
        for sub in self.subqueries(db.person.name == "Alice", db.person.nickname):
            query = db.pet.name.coalesce("none").belongs(sub)
            self.assertEqual([r.name for r in db(query).select()], ["Rex"])

    def test_tables_in_function_arguments(self):
        db = self.db
        query = db.pet.name.coalesce(db.person.nickname) == "Rex"
        sql = db(query)._select(db.pet.id)
        self.assertRegex(sql, 'FROM ("pet", "person"|"person", "pet") WHERE')
        self.assertEqual(len(db(query).select(db.pet.id)), 2)
        self.assertEqual(
            set(db._adapter.tables((db.pet.age > 1).case(db.house.city, "x"))),
            {"pet", "house"},
        )

    def test_custom_ops_named_as_builtins(self):
        db = self.db

        def upper(first, query_env=None):
            return "my_upper(%s)" % db._adapter.expand(first, query_env=query_env)

        def substring(first, second, query_env=None):
            first = db._adapter.expand(first, query_env=query_env)
            return "substr(%s, %s)" % (first, second)

        expr = Expression(db, upper, db.pet.name, type="string")
        self.assertIn('SELECT my_upper("pet"."name")', db(db.pet)._select(expr))
        expr = Expression(db, substring, db.pet.name, 2, type="string")
        rows = db(db.pet.age == 3).select(expr)
        self.assertEqual(rows.first()[expr], "ex")
        # the built-in ones still compile
        self.assertIn("UPPER", db(db.pet)._select(db.pet.name.upper()))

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

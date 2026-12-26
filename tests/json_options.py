# -*- coding: utf-8 -*-

"""Serializers.json and its json_options."""

import datetime

from pydal import DAL, Field
from pydal.helpers.serializers import Serializers

from ._adapt import DEFAULT_URI, IS_NOSQL, IS_POSTGRESQL, drop
from ._compat import unittest

TEXT = {"agreement": "Клиент подтверждает", "n": 1}


class TestSerializersJsonOptions(unittest.TestCase):
    def tearDown(self):
        Serializers.json_options = {}

    def test_default_escapes_non_ascii(self):
        self.assertEqual(
            Serializers().json(TEXT),
            '{"agreement": "\\u041a\\u043b\\u0438\\u0435\\u043d\\u0442 \\u043f\\u043e\\u0434\\u0442\\u0432\\u0435\\u0440\\u0436\\u0434\\u0430\\u0435\\u0442", "n": 1}',
        )

    def test_options_are_passed_to_dumps(self):
        Serializers.json_options = {"ensure_ascii": False, "separators": (",", ":")}
        self.assertEqual(
            Serializers().json(TEXT), '{"agreement":"Клиент подтверждает","n":1}'
        )

    def test_custom_types_still_encoded(self):
        Serializers.json_options = {"ensure_ascii": False}
        self.assertEqual(
            Serializers().json({"d": datetime.date(2026, 12, 22)}),
            '{"d": "2026-12-22"}',
        )


@unittest.skipIf(IS_NOSQL, "SQL json columns only")
class TestJsonFieldStorage(unittest.TestCase):
    def setUp(self):
        self.db = DAL(DEFAULT_URI, check_reserved=["all"])
        self.db.define_table("tt", Field("body", "json"))

    def tearDown(self):
        Serializers.json_options = {}
        drop(self.db.tt)
        self.db.close()

    def stored(self):
        # the text as stored (drivers such as psycopg2 decode JSON columns)
        cast = "CAST(body AS TEXT)" if IS_POSTGRESQL else "body"
        return self.db.executesql("SELECT %s FROM tt" % cast)[0][0]

    def test_default_stores_escapes(self):
        self.db.tt.insert(body=TEXT)
        self.assertIn("\\u041a", self.stored())
        self.assertEqual(self.db(self.db.tt).select().first().body, TEXT)

    def test_ensure_ascii_false_stores_readable_text(self):
        Serializers.json_options = {"ensure_ascii": False}
        self.db.tt.insert(body=TEXT)
        self.assertIn("Клиент подтверждает", self.stored())
        self.assertEqual(self.db(self.db.tt).select().first().body, TEXT)

"""
MySQLCompiler: MySQL-specific expression compilation.

Mirrors the ``MySQLDialect`` overrides that differ from the base compiler:
string concatenation and epoch.
"""

from __future__ import annotations

from ..backends.mysql import MySQL
from . import compilers
from .sql import SQLCompiler


@compilers.register_for(MySQL)
class MySQLCompiler(SQLCompiler):
    def op_add(self, l, r, opts):
        """Render strings with ``CONCAT``: MySQL reads ``||`` as a logical OR."""
        ltype = opts.get("left_type")
        if ltype is not None and not self._is_numerical_type(ltype):
            return "CONCAT(%s,%s)" % (self.visit(l), self.visit(r))
        return super().op_add(l, r, opts)

    def un_epoch(self, x, _):
        """Render ``UNIX_TIMESTAMP(operand)``: MySQL cannot extract an epoch."""
        return "UNIX_TIMESTAMP(%s)" % self.visit(x)


__all__ = ["MySQLCompiler"]

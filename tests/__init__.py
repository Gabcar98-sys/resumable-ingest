"""Present so that `tests.factories` has exactly one module name.

Without it, pytest imports the helpers as `factories` and mypy sees them as `tests.factories`,
and mypy stops with "source file found twice under different module names".
"""

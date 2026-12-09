"""
findata: Financial Data Platform
"""
__version__ = "0.1.0"

try:
    import pandas.core.arrays.arrow.extension_types  # noqa: F401
except Exception:
    pass

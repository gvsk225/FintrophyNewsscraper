"""Resolve built-in jobs without importing unrelated source dependencies."""

from importlib import import_module

from findata.core.job import Job

_BUILTINS = {
    "nse.security_master": ("findata.jobs.nse_market_data.security_master", "NseSecurityMaster"),
    "nse.equity.eod": ("findata.jobs.nse_market_data.equity_eod", "NseEquityEod"),
    "nse.derivatives.eod": ("findata.jobs.nse_market_data.derivatives_eod", "NseDerivativesEod"),
    "nse.index_master": ("findata.jobs.nse_market_data.index_master", "NseIndexMaster"),
    "nse.index_prices": ("findata.jobs.nse_market_data.index_prices", "NseIndexPrices"),
    "nse.corporate_actions": ("findata.jobs.nse_market_data.corporate_actions", "NseCorporateActions"),
    "market.institutional_flow_daily": ("findata.jobs.common_market_data.institutional_flow", "InstitutionalFlowDaily"),
    "market.fpi_sector_allocation_fortnightly": ("findata.jobs.common_market_data.fpi_sector_allocation", "FpiSectorAllocationJob"),
    "market.bulk_block_deals": ("findata.jobs.common_market_data.bulk_block_deals", "BulkBlockDealsJob"),
    "market.short_selling_daily": ("findata.jobs.common_market_data.short_selling", "ShortSellingJob"),
    "bse.security_master": ("findata.jobs.bse_market_data.security_master", "BseSecurityMaster"),
    "bse.equity.eod": ("findata.jobs.bse_market_data.equity_eod", "BseEquityEod"),
    "bse.corporate_actions": ("findata.jobs.bse_market_data.corporate_actions", "BseCorporateActions"),
    "fund.yahoo.statements": ("findata.jobs.fundamental_analysis.yahoo_statements", "YahooStatementsJob"),
    "fund.screener.financials": ("findata.jobs.fundamental_analysis.screener_statements", "ScreenerStatementsJob"),
    "fund.financials.unified": ("findata.jobs.fundamental_analysis.financials", "FundamentalFinancialsJob"),
    "system.compact_iceberg": ("findata.jobs.iceberg_data.compact_iceberg", "CompactIcebergJob"),
    "system.sync_catalog": ("findata.jobs.iceberg_data.sync_catalog", "SyncCatalogJob"),
    "system.backup_s3": ("findata.jobs.iceberg_data.backup_s3", "BackupS3Job"),
    "system.cleanup_raw": ("findata.jobs.iceberg_data.cleanup_raw", "CleanupRawFilesJob"),
    "amfi.mutual_funds.master": ("findata.jobs.mutual_funds.job", "AmfiMfMasterJob"),
}
_REGISTERED: dict[str, type[Job]] = {}


def register(job_cls: type[Job]) -> type[Job]:
    previous = _REGISTERED.setdefault(job_cls.id, job_cls)
    if previous is not job_cls:
        raise ValueError(f"Duplicate job ID: {job_cls.id}")
    return job_cls


def get_job_class(job_id: str) -> type[Job]:
    if job_id in _REGISTERED:
        return _REGISTERED[job_id]
    if job_id not in _BUILTINS:
        raise KeyError(f"Unknown job {job_id!r}. Available: {list_registered_jobs()}")
    module, class_name = _BUILTINS[job_id]
    job_cls = getattr(import_module(module), class_name)
    if job_cls.id != job_id:
        raise ValueError(f"Job {job_id!r} resolves to class with ID {job_cls.id!r}")
    return register(job_cls)


def list_registered_jobs() -> list[str]:
    return sorted(_BUILTINS.keys() | _REGISTERED.keys())

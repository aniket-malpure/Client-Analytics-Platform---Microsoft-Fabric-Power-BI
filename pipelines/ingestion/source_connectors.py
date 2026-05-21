"""
source_connectors.py
--------------------
Multi-source data connectors for the Client Analytics Platform.
Supports: MySQL (CRM), REST APIs (Sales), SharePoint (Finance), flat CSV files.
All connectors return a pandas DataFrame normalized for Bronze OneLake loading.

Microsoft Fabric context: Designed to run inside Fabric Notebooks (Spark cluster)
or locally via pytest with mocked credentials.
"""

import logging
import time
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Optional

import pandas as pd
import requests
import yaml
from azure.identity import ClientSecretCredential

logger = logging.getLogger(__name__)


# ── Base Connector ────────────────────────────────────────────────────────────

class BaseConnector(ABC):
    """Abstract base class for all source connectors."""

    def __init__(self, source_name: str, config: dict):
        self.source_name = source_name
        self.config = config
        self._ingestion_timestamp = datetime.now(timezone.utc).isoformat()

    @abstractmethod
    def extract(self, **kwargs) -> pd.DataFrame:
        """Extract data from source and return a raw DataFrame."""

    def _add_metadata(self, df: pd.DataFrame) -> pd.DataFrame:
        """Append standard audit columns to every Bronze record."""
        df["_source_name"] = self.source_name
        df["_ingestion_timestamp"] = self._ingestion_timestamp
        df["_ingestion_date"] = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        df["_record_hash"] = pd.util.hash_pandas_object(df, index=False).astype(str)
        return df

    def run(self, **kwargs) -> pd.DataFrame:
        logger.info(f"[{self.source_name}] Starting extraction...")
        start = time.perf_counter()
        df = self.extract(**kwargs)
        df = self._add_metadata(df)
        elapsed = time.perf_counter() - start
        logger.info(f"[{self.source_name}] Extracted {len(df):,} rows in {elapsed:.2f}s")
        return df


# ── MySQL CRM Connector ───────────────────────────────────────────────────────

class MySQLCRMConnector(BaseConnector):
    """
    Connects to the client's CRM MySQL database and extracts specified tables.
    Uses SQLAlchemy + pymysql driver. Falls back gracefully when DB is unreachable.
    """

    def __init__(self, config: dict):
        super().__init__("mysql_crm", config)

    def _build_engine(self):
        try:
            from sqlalchemy import create_engine
            cfg = self.config["sources"]["mysql_crm"]
            conn_str = (
                f"mysql+pymysql://{cfg['username']}:{cfg['password']}"
                f"@{cfg['host']}:{cfg['port']}/{cfg['database']}"
            )
            return create_engine(conn_str, pool_pre_ping=True)
        except Exception as exc:
            raise ConnectionError(f"MySQL connection failed: {exc}") from exc

    def extract(self, tables: Optional[list] = None, incremental_column: str = "updated_at",
                since: Optional[str] = None) -> pd.DataFrame:
        engine = self._build_engine()
        cfg = self.config["sources"]["mysql_crm"]
        target_tables = tables or cfg.get("tables", [])
        frames = []

        for table in target_tables:
            query = f"SELECT * FROM `{table}`"
            if since and incremental_column:
                query += f" WHERE `{incremental_column}` >= '{since}'"
            logger.debug(f"[mysql_crm] Running: {query}")
            df = pd.read_sql(query, engine)
            df["_source_table"] = table
            frames.append(df)
            logger.info(f"[mysql_crm] Table '{table}': {len(df):,} rows")

        engine.dispose()
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


# ── REST API Sales Connector ──────────────────────────────────────────────────

class RESTAPISalesConnector(BaseConnector):
    """
    Pulls paginated sales data from a REST API.
    Supports cursor-based and offset-based pagination.
    Implements retry with exponential backoff on 429/5xx.
    """

    MAX_RETRIES = 3
    BACKOFF_BASE = 2  # seconds

    def __init__(self, config: dict):
        super().__init__("rest_api_sales", config)
        self._cfg = config["sources"]["rest_api_sales"]

    def _get_headers(self) -> dict:
        return {
            "Authorization": f"Bearer {self._cfg['token']}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

    def _fetch_page(self, url: str, params: dict) -> dict:
        for attempt in range(self.MAX_RETRIES):
            try:
                resp = requests.get(url, headers=self._get_headers(), params=params, timeout=30)
                if resp.status_code == 429:
                    wait = self.BACKOFF_BASE ** attempt
                    logger.warning(f"Rate limited. Retrying in {wait}s...")
                    time.sleep(wait)
                    continue
                resp.raise_for_status()
                return resp.json()
            except requests.RequestException as exc:
                if attempt == self.MAX_RETRIES - 1:
                    raise
                logger.warning(f"Request failed (attempt {attempt + 1}): {exc}")
                time.sleep(self.BACKOFF_BASE ** attempt)
        return {}

    def _paginate_cursor(self, base_url: str, path: str) -> list:
        records, cursor = [], None
        while True:
            params = {"cursor": cursor, "limit": 200} if cursor else {"limit": 200}
            page = self._fetch_page(f"{base_url}{path}", params)
            records.extend(page.get("data", []))
            cursor = page.get("next_cursor")
            if not cursor:
                break
        return records

    def _paginate_offset(self, base_url: str, path: str) -> list:
        records, offset, limit = [], 0, 200
        while True:
            params = {"offset": offset, "limit": limit}
            page = self._fetch_page(f"{base_url}{path}", params)
            batch = page.get("data", [])
            records.extend(batch)
            if len(batch) < limit:
                break
            offset += limit
        return records

    def extract(self) -> pd.DataFrame:
        cfg = self._cfg
        base_url = cfg["base_url"]
        frames = []

        for ep in cfg.get("endpoints", []):
            path, pagination = ep["path"], ep.get("pagination", "offset")
            logger.info(f"[rest_api_sales] Fetching endpoint: {path} (pagination={pagination})")
            if pagination == "cursor":
                records = self._paginate_cursor(base_url, path)
            else:
                records = self._paginate_offset(base_url, path)
            df = pd.json_normalize(records)
            df["_source_endpoint"] = path
            frames.append(df)
            logger.info(f"[rest_api_sales] Endpoint '{path}': {len(df):,} records")

        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


# ── SharePoint Finance Connector ──────────────────────────────────────────────

class SharePointFinanceConnector(BaseConnector):
    """
    Reads CSV and Excel files from a SharePoint document library using Microsoft Graph API.
    Authenticates via Azure service principal (client credentials flow).
    """

    GRAPH_BASE = "https://graph.microsoft.com/v1.0"

    def __init__(self, config: dict):
        super().__init__("sharepoint_finance", config)
        self._cfg = config["sources"]["sharepoint_finance"]
        self._azure = config["azure"]

    def _get_token(self) -> str:
        credential = ClientSecretCredential(
            tenant_id=self._azure["tenant_id"],
            client_id=self._cfg["client_id"],
            client_secret=self._cfg["client_secret"],
        )
        token = credential.get_token("https://graph.microsoft.com/.default")
        return token.token

    def _list_files(self, token: str) -> list:
        site_url = self._cfg["site_url"]
        folder = self._cfg["folder_path"].strip("/")
        # Resolve site ID
        site_resp = requests.get(
            f"{self.GRAPH_BASE}/sites/{site_url}",
            headers={"Authorization": f"Bearer {token}"},
        )
        site_resp.raise_for_status()
        site_id = site_resp.json()["id"]

        # List drive root children
        drive_resp = requests.get(
            f"{self.GRAPH_BASE}/sites/{site_id}/drive/root:/{folder}:/children",
            headers={"Authorization": f"Bearer {token}"},
        )
        drive_resp.raise_for_status()
        return drive_resp.json().get("value", [])

    def extract(self) -> pd.DataFrame:
        import fnmatch
        import io

        token = self._get_token()
        files = self._list_files(token)
        patterns = self._cfg.get("file_patterns", ["*.csv"])
        frames = []

        for f in files:
            name = f.get("name", "")
            if not any(fnmatch.fnmatch(name, p) for p in patterns):
                continue
            download_url = f.get("@microsoft.graph.downloadUrl") or f.get("downloadUrl")
            resp = requests.get(download_url, timeout=60)
            resp.raise_for_status()

            if name.endswith(".csv"):
                df = pd.read_csv(io.BytesIO(resp.content))
            elif name.endswith((".xlsx", ".xls")):
                df = pd.read_excel(io.BytesIO(resp.content))
            else:
                logger.warning(f"Unsupported file type: {name}. Skipping.")
                continue

            df["_source_filename"] = name
            frames.append(df)
            logger.info(f"[sharepoint_finance] File '{name}': {len(df):,} rows")

        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


# ── Flat File CSV Connector ───────────────────────────────────────────────────

class FlatFileCSVConnector(BaseConnector):
    """
    Reads all CSV files from a local/network input directory.
    Archives processed files after successful load to prevent re-ingestion.
    """

    def __init__(self, config: dict):
        super().__init__("flat_files", config)
        self._cfg = config["sources"]["flat_files"]

    def extract(self) -> pd.DataFrame:
        import os
        import shutil
        from pathlib import Path

        input_path = Path(self._cfg["input_path"])
        archive_path = Path(self._cfg["archive_path"])
        archive_path.mkdir(parents=True, exist_ok=True)

        csv_files = list(input_path.glob("*.csv"))
        if not csv_files:
            logger.warning(f"[flat_files] No CSV files found in {input_path}")
            return pd.DataFrame()

        frames = []
        for fp in csv_files:
            df = pd.read_csv(
                fp,
                encoding=self._cfg.get("encoding", "utf-8"),
                delimiter=self._cfg.get("delimiter", ","),
            )
            df["_source_filename"] = fp.name
            frames.append(df)
            logger.info(f"[flat_files] File '{fp.name}': {len(df):,} rows")

            # Archive after successful read
            shutil.move(str(fp), archive_path / fp.name)
            logger.debug(f"[flat_files] Archived '{fp.name}' to {archive_path}")

        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


# ── Connector Factory ─────────────────────────────────────────────────────────

class ConnectorFactory:
    """Factory that instantiates the correct connector based on source type."""

    _registry = {
        "mysql": MySQLCRMConnector,
        "rest_api": RESTAPISalesConnector,
        "sharepoint": SharePointFinanceConnector,
        "local_csv": FlatFileCSVConnector,
    }

    @classmethod
    def get(cls, source_name: str, config: dict) -> BaseConnector:
        source_cfg = config["sources"].get(source_name, {})
        source_type = source_cfg.get("type")
        connector_cls = cls._registry.get(source_type)
        if not connector_cls:
            raise ValueError(f"No connector registered for type '{source_type}'")
        return connector_cls(config)


# ── Entrypoint ────────────────────────────────────────────────────────────────

def load_config(path: str = "config/config.yaml") -> dict:
    import os
    with open(path) as f:
        raw = f.read()
    # Resolve env variable substitutions (${VAR})
    import re
    for match in re.findall(r"\$\{(\w+)\}", raw):
        raw = raw.replace(f"${{{match}}}", os.environ.get(match, f"MISSING_{match}"))
    return yaml.safe_load(raw)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    config = load_config()

    for source_name in config["sources"]:
        connector = ConnectorFactory.get(source_name, config)
        df = connector.run()
        print(f"\n[{source_name}] Sample:\n{df.head(2)}\n")

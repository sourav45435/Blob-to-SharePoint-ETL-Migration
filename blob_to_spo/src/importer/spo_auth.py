"""
spo_auth.py
-----------
Handles OAuth 2.0 token acquisition for SharePoint Online using MSAL
(Microsoft Authentication Library).  Supports:
  - Client-credentials flow (app-only, recommended for automation)
  - Cached token refresh to avoid unnecessary round-trips
"""

import time
from typing import Optional

import msal
import requests

from config.settings import SharePointConfig
from config.logging_config import get_logger

logger = get_logger(__name__)

# SharePoint resource scope for app-only access
_SPO_SCOPE_TEMPLATE   = "https://{tenant}.sharepoint.com/.default"
_GRAPH_SCOPE          = "https://graph.microsoft.com/.default"
_LOGIN_AUTHORITY      = "https://login.microsoftonline.com/{tenant_id}"


class SPOAuthClient:
    """
    Thin MSAL wrapper that returns a valid Bearer token for SharePoint REST
    and Migration API calls.  Tokens are cached in memory; the cache is
    checked before every call so expired tokens are refreshed automatically.
    """

    def __init__(self, spo_cfg: SharePointConfig):
        self._cfg = spo_cfg
        self._app: Optional[msal.ConfidentialClientApplication] = None
        self._token_cache: dict[str, dict] = {}   # scope → {token, expires_at}

    # ── MSAL application ───────────────────────────────────────────────────
    def _get_app(self) -> msal.ConfidentialClientApplication:
        if self._app is None:
            authority = _LOGIN_AUTHORITY.format(tenant_id=self._cfg.tenant_id)
            self._app = msal.ConfidentialClientApplication(
                client_id     = self._cfg.client_id,
                client_credential = self._cfg.client_secret,
                authority     = authority,
            )
            logger.debug("MSAL app created for tenant %s.", self._cfg.tenant_id)
        return self._app

    # ── Token acquisition ──────────────────────────────────────────────────
    def get_token(self, scope: Optional[str] = None) -> str:
        """
        Return a valid Bearer token string.  Fetches a new token if the
        cached one has expired or is absent.

        Args:
            scope: OAuth scope.  Defaults to the SharePoint tenant scope.
        """
        if scope is None:
            scope = _SPO_SCOPE_TEMPLATE.format(tenant=self._cfg.tenant_name)

        cached = self._token_cache.get(scope)
        if cached and cached["expires_at"] > time.time() + 60:
            logger.debug("Using cached token for scope %s.", scope)
            return cached["token"]

        logger.info("Acquiring new token for scope %s.", scope)
        app = self._get_app()
        result = app.acquire_token_for_client(scopes=[scope])

        if "access_token" not in result:
            error = result.get("error", "unknown")
            desc  = result.get("error_description", "")
            raise RuntimeError(
                f"Failed to acquire token: {error} — {desc}"
            )

        token      = result["access_token"]
        expires_in = result.get("expires_in", 3600)
        self._token_cache[scope] = {
            "token":      token,
            "expires_at": time.time() + expires_in,
        }
        logger.info("Token acquired (expires in %ds).", expires_in)
        return token

    def get_headers(self, scope: Optional[str] = None) -> dict:
        """Return HTTP headers with a valid Bearer token."""
        return {
            "Authorization": f"Bearer {self.get_token(scope)}",
            "Accept":        "application/json;odata=verbose",
            "Content-Type":  "application/json;odata=verbose",
        }

    def get_xml_headers(self, scope: Optional[str] = None) -> dict:
        """Return HTTP headers suitable for XML / SOAP requests."""
        return {
            "Authorization": f"Bearer {self.get_token(scope)}",
            "Accept":        "application/xml",
            "Content-Type":  "application/xml",
        }

    # ── Connectivity test ──────────────────────────────────────────────────
    def verify_connection(self) -> bool:
        """
        Attempt a lightweight REST call to confirm the credentials are valid
        and the target site is reachable.
        """
        try:
            url = f"{self._cfg.site_url}/_api/web?$select=Title"
            resp = requests.get(url, headers=self.get_headers(), timeout=15)
            resp.raise_for_status()
            title = (
                resp.json()
                .get("d", {})
                .get("Title", "<unknown>")
            )
            logger.info("SharePoint connection verified. Site: '%s'.", title)
            return True
        except Exception as exc:
            logger.error("SharePoint connection verification failed: %s", exc)
            return False
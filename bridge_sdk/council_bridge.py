"""
Sovereign Council — Council Bridge SDK
======================================
Read-only Python client mounted inside ephemeral bwrap sandboxes.
Provides typed access to host-brokered external capabilities over
the `/run/council.sock` Unix domain socket:
  - bridge.search
  - bridge.fetch
  - bridge.papers
  - bridge.browser
  - bridge.market
  - bridge.mcp
  - bridge.preview

Zero external dependencies (uses standard library only: socket, json, etc.).
"""

import os
import sys
import json
import time
import uuid
import socket
import asyncio
from pathlib import Path
from typing import Any, Dict, List, Optional, Union


class BridgeError(Exception):
    """Raised when an IPC bridge request fails or is blocked."""

    def __init__(self, message: str, firewall_decision: Optional[str] = None, response_data: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.message = message
        self.firewall_decision = firewall_decision
        self.response_data = response_data or {}


class SearchClient:
    """Client for web search queries."""

    def __init__(self, bridge: "CouncilBridge"):
        self._bridge = bridge

    def __call__(self, query: str, num_results: int = 5, engine: str = "auto") -> List[Dict[str, Any]]:
        return self.search(query=query, num_results=num_results, engine=engine)

    def search(self, query: str, num_results: int = 5, engine: str = "auto") -> List[Dict[str, Any]]:
        """
        Run a multi-engine web search.
        
        :param query: Search query string.
        :param num_results: Maximum number of results to return.
        :param engine: Search engine ('auto', 'google_news', 'wikipedia', 'ddg_ia', 'hackernews', 'github', 'stackexchange', 'openalex', 'brave', 'tavily', 'exa', 'searxng', 'simulated').
        :return: List of search result dictionaries containing title, url, snippet, source.
        """
        res = self._bridge.send_request("search", "search", {
            "query": query,
            "num_results": num_results,
            "engine": engine
        })
        if isinstance(res, list):
            return res
        if isinstance(res, dict) and "results" in res:
            return res["results"]
        return [res] if res else []

    async def async_search(self, query: str, num_results: int = 5, engine: str = "auto") -> List[Dict[str, Any]]:
        """Asynchronously run a multi-engine web search."""
        res = await self._bridge.async_send_request("search", "search", {
            "query": query,
            "num_results": num_results,
            "engine": engine
        })
        if isinstance(res, list):
            return res
        if isinstance(res, dict) and "results" in res:
            return res["results"]
        return [res] if res else []


class FetchClient:
    """Client for clean readable page extraction (static HTTP or JS-rendered Chrome)."""

    def __init__(self, bridge: "CouncilBridge"):
        self._bridge = bridge

    def __call__(self, url: str, extract_text: bool = True, max_chars: int = 50000, render_js: bool = False, allow_local_preview: bool = False) -> Dict[str, Any]:
        return self.fetch(url=url, extract_text=extract_text, max_chars=max_chars, render_js=render_js, allow_local_preview=allow_local_preview)

    def fetch(
        self,
        url: str,
        extract_text: bool = True,
        max_chars: int = 50000,
        render_js: bool = False,
        allow_local_preview: bool = False,
        method: str = "GET",
        headers: Optional[Dict[str, str]] = None,
        params: Optional[Dict[str, Any]] = None,
        json: Any = None,
        body: Optional[str] = None,
        secret_ref: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Fetch or send an HTTP request (writes & host-vault secrets are firewall-gated).
        """
        payload: Dict[str, Any] = {
            "url": url,
            "extract_text": extract_text,
            "max_chars": max_chars,
            "render_js": render_js,
            "allow_local_preview": bool(allow_local_preview),
            "method": str(method or "GET").upper(),
        }
        if headers is not None:
            payload["headers"] = headers
        if params is not None:
            payload["params"] = params
        if json is not None:
            payload["json"] = json
        if body is not None:
            payload["body"] = body
        if secret_ref:
            payload["secret_ref"] = secret_ref
        return self._bridge.send_request("fetch", "fetch", payload)

    def request(
        self,
        url: str,
        method: str = "GET",
        *,
        headers: Optional[Dict[str, str]] = None,
        params: Optional[Dict[str, Any]] = None,
        json: Any = None,
        body: Optional[str] = None,
        secret_ref: Optional[str] = None,
        extract_text: bool = False,
        max_chars: int = 50000,
    ) -> Dict[str, Any]:
        """Alias for authenticated / write HTTP requests via host-side Secrets Vault & Firewall."""
        return self.fetch(
            url=url,
            method=method,
            headers=headers,
            params=params,
            json=json,
            body=body,
            secret_ref=secret_ref,
            extract_text=extract_text,
            max_chars=max_chars,
        )

    def list_secrets(self) -> Dict[str, Any]:
        """List available Host Secrets Vault reference names and scopes (values never exposed)."""
        return self._bridge.send_request("fetch", "list_secrets", {})

    async def async_fetch(self, url: str, extract_text: bool = True, max_chars: int = 50000, render_js: bool = False, allow_local_preview: bool = False) -> Dict[str, Any]:
        """Asynchronously fetch a web page."""
        return await self._bridge.async_send_request("fetch", "fetch", {
            "url": url,
            "extract_text": extract_text,
            "max_chars": max_chars,
            "render_js": render_js,
            "allow_local_preview": bool(allow_local_preview),
        })


class PapersClient:
    """Client for querying academic papers and downloading PDFs."""

    def __init__(self, bridge: "CouncilBridge"):
        self._bridge = bridge

    def search(self, query: str, limit: int = 5, source: str = "all") -> List[Dict[str, Any]]:
        """
        Search arXiv, OpenAlex, Semantic Scholar, Crossref, and PubMed.
        
        :param query: Topic, title, or author query.
        :param limit: Maximum paper records to return.
        :param source: 'all', 'arxiv', 'openalex', 'semanticscholar', 'crossref', 'pubmed'.
        :return: List of paper metadata dicts (id, title, authors, abstract, year, pdf_url).
        """
        res = self._bridge.send_request("papers", "search", {
            "query": query,
            "limit": limit,
            "source": source
        })
        if isinstance(res, list):
            return res
        if isinstance(res, dict) and "papers" in res:
            return res["papers"]
        return [res] if res else []

    def download(self, paper_id: str, dest_filename: Optional[str] = None) -> Dict[str, Any]:
        """
        Download a paper PDF directly into /shared/papers/.
        
        :param paper_id: arXiv ID (e.g. '2301.12345'), DOI, or URL.
        :param dest_filename: Optional custom filename (e.g. 'transformer_circuits.pdf').
        :return: Dict containing paper_id, status, path, size_bytes, title.
        """
        return self._bridge.send_request("papers", "download", {
            "paper_id": paper_id,
            "dest_filename": dest_filename
        })

    def get_metadata(self, paper_id: str) -> Dict[str, Any]:
        """Get structured metadata for a specific paper."""
        return self._bridge.send_request("papers", "get_metadata", {
            "paper_id": paper_id
        })

    async def async_search(self, query: str, limit: int = 5, source: str = "all") -> List[Dict[str, Any]]:
        """Asynchronously search papers."""
        res = await self._bridge.async_send_request("papers", "search", {
            "query": query,
            "limit": limit,
            "source": source
        })
        if isinstance(res, list):
            return res
        if isinstance(res, dict) and "papers" in res:
            return res["papers"]
        return [res] if res else []

    async def async_download(self, paper_id: str, dest_filename: Optional[str] = None) -> Dict[str, Any]:
        """Asynchronously download a paper PDF."""
        return await self._bridge.async_send_request("papers", "download", {
            "paper_id": paper_id,
            "dest_filename": dest_filename
        })

    async def async_get_metadata(self, paper_id: str) -> Dict[str, Any]:
        """Asynchronously get structured metadata for a specific paper."""
        return await self._bridge.async_send_request("papers", "get_metadata", {
            "paper_id": paper_id
        })


class BrowserClient:
    """Client for hybrid Playwright browser automation (accessibility tree & screenshots)."""

    def __init__(self, bridge: "CouncilBridge"):
        self._bridge = bridge

    def navigate(self, url: str, wait_until: str = "load") -> Dict[str, Any]:
        """
        Navigate browser to URL.
        
        :param url: URL to visit.
        :param wait_until: 'load', 'domcontentloaded', 'networkidle'.
        :return: Dict with url, status, title.
        """
        return self._bridge.send_request("browser", "navigate", {
            "url": url,
            "wait_until": wait_until
        })

    def accessibility_tree(self) -> Dict[str, Any]:
        """
        Extract accessibility tree snapshot of current page.
        Returns a compact, structured representation of nodes (role, name, value).
        """
        return self._bridge.send_request("browser", "accessibility_tree", {})

    def screenshot(self, path: str = "screenshot.png", full_page: bool = False) -> Dict[str, Any]:
        """
        Capture a screenshot and save to local path.
        
        :param path: Destination path (relative or absolute).
        :param full_page: Whether to capture full scrollable page.
        :return: Dict with path, width, height, format.
        """
        return self._bridge.send_request("browser", "screenshot", {
            "path": path,
            "full_page": full_page
        })

    def click(self, selector: str) -> Dict[str, Any]:
        """Click an element by CSS selector or accessibility role/name."""
        return self._bridge.send_request("browser", "click", {
            "selector": selector
        })

    def type(self, selector: str, text: str) -> Dict[str, Any]:
        """Type text into an input element."""
        return self._bridge.send_request("browser", "type", {
            "selector": selector,
            "text": text
        })

    def get_text(self, selector: Optional[str] = None, max_chars: int = 30000) -> Dict[str, Any]:
        """Extract rendered inner text from the current page (or optional CSS selector)."""
        return self._bridge.send_request("browser", "get_text", {
            "selector": selector,
            "max_chars": max_chars,
        })

    def evaluate(self, expression: str) -> Dict[str, Any]:
        """Evaluate a JavaScript expression inside the live browser page."""
        return self._bridge.send_request("browser", "evaluate", {
            "expression": expression,
        })

    def get_console(self, clear: bool = False) -> Dict[str, Any]:
        """Retrieve captured browser console errors and uncaught page errors."""
        return self._bridge.send_request("browser", "get_console", {
            "clear": bool(clear),
        })

    def scroll(
        self,
        direction: str = "down",
        amount: int = 600,
        selector: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Scroll page or element ('down', 'up', 'top', 'bottom', 'left', 'right')."""
        return self._bridge.send_request("browser", "scroll", {
            "direction": direction,
            "amount": int(amount),
            "selector": selector,
        })

    def press_key(self, key: str, selector: Optional[str] = None) -> Dict[str, Any]:
        """Press a keyboard key (e.g. 'Enter', 'Escape', 'ArrowDown', 'Tab')."""
        return self._bridge.send_request("browser", "press_key", {
            "key": key,
            "selector": selector,
        })

    def select_option(
        self,
        selector: str,
        value: Optional[str] = None,
        label: Optional[str] = None,
        index: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Select an option from a <select> element by value, label, or index."""
        return self._bridge.send_request("browser", "select_option", {
            "selector": selector,
            "value": value,
            "label": label,
            "index": index,
        })

    def hover(self, selector: str) -> Dict[str, Any]:
        """Hover over an element matching the selector."""
        return self._bridge.send_request("browser", "hover", {"selector": selector})

    def wait_for(
        self,
        selector: Optional[str] = None,
        state: str = "visible",
        text: Optional[str] = None,
        timeout_ms: int = 10000,
    ) -> Dict[str, Any]:
        """Wait for a selector, text, or network idle state."""
        return self._bridge.send_request("browser", "wait_for", {
            "selector": selector,
            "state": state,
            "text": text,
            "timeout_ms": int(timeout_ms),
        })

    def go_back(self) -> Dict[str, Any]:
        """Navigate back in browser history."""
        return self._bridge.send_request("browser", "go_back", {})

    def go_forward(self) -> Dict[str, Any]:
        """Navigate forward in browser history."""
        return self._bridge.send_request("browser", "go_forward", {})

    def reload(self, wait_until: str = "load") -> Dict[str, Any]:
        """Reload the current page."""
        return self._bridge.send_request("browser", "reload", {"wait_until": wait_until})

    def new_tab(self, url: Optional[str] = None) -> Dict[str, Any]:
        """Open a new tab (optionally navigating to URL) in this seat's isolated browser context."""
        return self._bridge.send_request("browser", "new_tab", {"url": url})

    def list_tabs(self) -> Dict[str, Any]:
        """List open tabs in this seat's isolated browser context."""
        return self._bridge.send_request("browser", "list_tabs", {})

    def switch_tab(self, tab_id: str) -> Dict[str, Any]:
        """Switch active tab by tab_id (e.g. 'tab_2')."""
        return self._bridge.send_request("browser", "switch_tab", {"tab_id": tab_id})

    def close_tab(self, tab_id: Optional[str] = None) -> Dict[str, Any]:
        """Close a tab by tab_id (defaults to the active tab)."""
        return self._bridge.send_request("browser", "close_tab", {"tab_id": tab_id})

    def request_human(self, reason: str, url: Optional[str] = None) -> Dict[str, Any]:
        """Ask the human Observer to open a visible browser window for manual login / 2FA / CAPTCHA."""
        return self._bridge.send_request("browser", "request_human", {
            "reason": reason,
            "url": url,
        })

    def set_viewport(self, width: int, height: int) -> Dict[str, Any]:
        """Resize the active browser viewport (320-3840 x 240-2160)."""
        return self._bridge.send_request("browser", "set_viewport", {"width": int(width), "height": int(height)})

    def emulate_media(self, media: Optional[str] = "print") -> Dict[str, Any]:
        """Switch CSS media emulation ('screen', 'print', or None)."""
        return self._bridge.send_request("browser", "emulate_media", {"media": media})

    def pdf(
        self,
        path: str = "page.pdf",
        format: str = "A4",
        print_background: bool = True,
        landscape: bool = False,
    ) -> Dict[str, Any]:
        """Render the current page to PDF inside /shared/ or /private/."""
        return self._bridge.send_request("browser", "pdf", {
            "path": path,
            "format": format,
            "print_background": bool(print_background),
            "landscape": bool(landscape),
        })

    async def async_get_console(self, clear: bool = False) -> Dict[str, Any]:
        """Asynchronously retrieve captured browser console and page errors."""
        return await self._bridge.async_send_request("browser", "get_console", {
            "clear": bool(clear),
        })

    async def async_navigate(self, url: str, wait_until: str = "load") -> Dict[str, Any]:
        """Asynchronously navigate browser."""
        return await self._bridge.async_send_request("browser", "navigate", {
            "url": url,
            "wait_until": wait_until
        })

    async def async_accessibility_tree(self) -> Dict[str, Any]:
        """Asynchronously extract accessibility tree."""
        return await self._bridge.async_send_request("browser", "accessibility_tree", {})

    async def async_screenshot(self, path: str = "screenshot.png", full_page: bool = False) -> Dict[str, Any]:
        """Asynchronously capture screenshot."""
        return await self._bridge.async_send_request("browser", "screenshot", {
            "path": path,
            "full_page": full_page
        })

    async def async_click(self, selector: str) -> Dict[str, Any]:
        """Asynchronously click an element by CSS selector."""
        return await self._bridge.async_send_request("browser", "click", {
            "selector": selector
        })

    async def async_type(self, selector: str, text: str) -> Dict[str, Any]:
        """Asynchronously type text into an input element."""
        return await self._bridge.async_send_request("browser", "type", {
            "selector": selector,
            "text": text
        })

    async def async_get_text(self, selector: Optional[str] = None, max_chars: int = 30000) -> Dict[str, Any]:
        """Asynchronously extract rendered inner text from the current page."""
        return await self._bridge.async_send_request("browser", "get_text", {
            "selector": selector,
            "max_chars": max_chars,
        })

    async def async_evaluate(self, expression: str) -> Dict[str, Any]:
        """Asynchronously evaluate a JavaScript expression inside the live browser page."""
        return await self._bridge.async_send_request("browser", "evaluate", {
            "expression": expression,
        })


class MarketClient:
    """Client for market data (read plane) and risk-gated order execution (write plane)."""

    def __init__(self, bridge: "CouncilBridge"):
        self._bridge = bridge

    def get_ohlcv(self, symbol: str, timeframe: str = "1h", limit: int = 100) -> List[Dict[str, Any]]:
        """
        Get OHLCV candlestick bars.
        
        :param symbol: Asset ticker (e.g. 'BTC/USD', 'ETH/USD', 'SPY', 'AAPL').
        :param timeframe: '1m', '5m', '15m', '1h', '4h', '1d'.
        :param limit: Number of candles.
        :return: List of candle dicts (timestamp, open, high, low, close, volume).
        """
        res = self._bridge.send_request("market", "get_ohlcv", {
            "symbol": symbol,
            "timeframe": timeframe,
            "limit": limit
        })
        if isinstance(res, list):
            return res
        if isinstance(res, dict) and "candles" in res:
            return res["candles"]
        return [res] if res else []

    def get_orderbook(self, symbol: str, depth: int = 20) -> Dict[str, Any]:
        """Get live orderbook snapshot (bids, asks) for symbol."""
        return self._bridge.send_request("market", "get_orderbook", {
            "symbol": symbol,
            "depth": depth
        })

    def get_macro_calendar(self) -> List[Dict[str, Any]]:
        """Get upcoming macroeconomic events, announcements, and indicators."""
        res = self._bridge.send_request("market", "get_macro_calendar", {})
        if isinstance(res, list):
            return res
        if isinstance(res, dict) and "events" in res:
            return res["events"]
        return [res] if res else []

    def get_tickers(self) -> List[Dict[str, Any]]:
        """Get list of active tickers and market prices."""
        res = self._bridge.send_request("market", "get_tickers", {})
        if isinstance(res, list):
            return res
        if isinstance(res, dict) and "tickers" in res:
            return res["tickers"]
        return [res] if res else []

    def place_order(
        self,
        symbol: str,
        side: str,
        quantity: float,
        price: Optional[float] = None,
        order_type: str = "market",
        mode: str = "paper"
    ) -> Dict[str, Any]:
        """
        Place a trading order.
        
        :param symbol: Ticker symbol (e.g. 'BTC/USD', 'SPY').
        :param side: 'buy' or 'sell'.
        :param quantity: Quantity to trade.
        :param price: Limit price (required for order_type='limit').
        :param order_type: 'market' or 'limit'.
        :param mode: 'paper' (default, simulated execution) or 'live' (gated behind Execution Risk Firewall).
        :return: Dict containing order_id, status, fill details, firewall_decision.
        """
        return self._bridge.send_request("market", "place_order", {
            "symbol": symbol,
            "side": side.lower(),
            "quantity": float(quantity),
            "price": float(price) if price is not None else None,
            "order_type": order_type.lower(),
            "mode": mode.lower()
        })

    def get_positions(self) -> Dict[str, Any]:
        """Get current portfolio positions and unrealized PnL."""
        return self._bridge.send_request("market", "get_positions", {})

    def get_balance(self) -> Dict[str, Any]:
        """Get current account balance, cash, and total equity."""
        return self._bridge.send_request("market", "get_balance", {})

    def cancel_order(self, order_id: str) -> Dict[str, Any]:
        """Cancel an open order."""
        return self._bridge.send_request("market", "cancel_order", {
            "order_id": order_id
        })

    async def async_get_ohlcv(self, symbol: str, timeframe: str = "1h", limit: int = 100) -> List[Dict[str, Any]]:
        """Asynchronously get OHLCV candlestick bars."""
        res = await self._bridge.async_send_request("market", "get_ohlcv", {
            "symbol": symbol,
            "timeframe": timeframe,
            "limit": limit
        })
        if isinstance(res, list):
            return res
        if isinstance(res, dict) and "candles" in res:
            return res["candles"]
        return [res] if res else []

    async def async_get_orderbook(self, symbol: str, depth: int = 20) -> Dict[str, Any]:
        """Asynchronously get live orderbook snapshot for symbol."""
        return await self._bridge.async_send_request("market", "get_orderbook", {
            "symbol": symbol,
            "depth": depth
        })

    async def async_get_macro_calendar(self) -> List[Dict[str, Any]]:
        """Asynchronously get upcoming macroeconomic events."""
        res = await self._bridge.async_send_request("market", "get_macro_calendar", {})
        if isinstance(res, list):
            return res
        if isinstance(res, dict) and "events" in res:
            return res["events"]
        return [res] if res else []

    async def async_get_tickers(self) -> List[Dict[str, Any]]:
        """Asynchronously get list of active tickers."""
        res = await self._bridge.async_send_request("market", "get_tickers", {})
        if isinstance(res, list):
            return res
        if isinstance(res, dict) and "tickers" in res:
            return res["tickers"]
        return [res] if res else []

    async def async_place_order(
        self,
        symbol: str,
        side: str,
        quantity: float,
        price: Optional[float] = None,
        order_type: str = "market",
        mode: str = "paper"
    ) -> Dict[str, Any]:
        """Asynchronously place a trading order."""
        return await self._bridge.async_send_request("market", "place_order", {
            "symbol": symbol,
            "side": side.lower(),
            "quantity": float(quantity),
            "price": float(price) if price is not None else None,
            "order_type": order_type.lower(),
            "mode": mode.lower()
        })

    async def async_get_positions(self) -> Dict[str, Any]:
        """Asynchronously get current portfolio positions."""
        return await self._bridge.async_send_request("market", "get_positions", {})

    async def async_get_balance(self) -> Dict[str, Any]:
        """Asynchronously get current account balance and total equity."""
        return await self._bridge.async_send_request("market", "get_balance", {})

    async def async_cancel_order(self, order_id: str) -> Dict[str, Any]:
        """Asynchronously cancel an open order."""
        return await self._bridge.async_send_request("market", "cancel_order", {
            "order_id": order_id
        })


class MCPClient:
    """Client for calling dynamic MCP server tools via the host gateway."""

    def __init__(self, bridge: "CouncilBridge"):
        self._bridge = bridge

    def call_tool(self, server: str, tool_name: str, arguments: Optional[Dict[str, Any]] = None) -> Any:
        """
        Call a tool on an MCP server.
        
        :param server: Server identifier (e.g. 'github', 'filesystem', 'postgres').
        :param tool_name: Name of tool function to invoke.
        :param arguments: Tool input arguments dict.
        :return: Tool response payload.
        """
        return self._bridge.send_request("mcp", "call_tool", {
            "server": server,
            "tool_name": tool_name,
            "arguments": arguments or {}
        })

    def list_tools(self, server: Optional[str] = None) -> List[Dict[str, Any]]:
        """List available tools on a specific server or across all active servers."""
        res = self._bridge.send_request("mcp", "list_tools", {
            "server": server
        })
        if isinstance(res, list):
            return res
        if isinstance(res, dict) and "tools" in res:
            return res["tools"]
        return [res] if res else []

    def list_servers(self) -> List[str]:
        """List configured MCP servers."""
        res = self._bridge.send_request("mcp", "list_servers", {})
        if isinstance(res, list):
            return res
        if isinstance(res, dict) and "servers" in res:
            return res["servers"]
        return [res] if res else []

    async def async_call_tool(self, server: str, tool_name: str, arguments: Optional[Dict[str, Any]] = None) -> Any:
        """Asynchronously call an MCP tool."""
        return await self._bridge.async_send_request("mcp", "call_tool", {
            "server": server,
            "tool_name": tool_name,
            "arguments": arguments or {}
        })

    async def async_list_tools(self, server: Optional[str] = None) -> List[Dict[str, Any]]:
        """Asynchronously list available tools on a server or all servers."""
        res = await self._bridge.async_send_request("mcp", "list_tools", {
            "server": server
        })
        if isinstance(res, list):
            return res
        if isinstance(res, dict) and "tools" in res:
            return res["tools"]
        return [res] if res else []

    async def async_list_servers(self) -> List[str]:
        """Asynchronously list configured MCP servers."""
        res = await self._bridge.async_send_request("mcp", "list_servers", {})
        if isinstance(res, list):
            return res
        if isinstance(res, dict) and "servers" in res:
            return res["servers"]
        return [res] if res else []


class PreviewClient:
    """Client for managing local preview servers (e.g. web servers, game servers)."""

    def __init__(self, bridge: "CouncilBridge"):
        self._bridge = bridge

    def start(self, cmd: str, port: int = 8765, timeout: Optional[float] = None) -> Dict[str, Any]:
        """
        Start a managed local preview server.
        
        :param cmd: Shell command to start server (e.g. 'python3 -m http.server 8765').
        :param port: Local listening port to proxy into Observer Stage iframe.
        :return: Dict containing status, pid, port, url, stage_url.
        """
        req_timeout = max(float(timeout or self._bridge.default_timeout), 70.0)
        return self._bridge.send_request("preview", "start", {
            "cmd": cmd,
            "port": port
        }, timeout=req_timeout)

    def stop(self) -> Dict[str, Any]:
        """Stop the currently active preview server."""
        return self._bridge.send_request("preview", "stop", {})

    def status(self) -> Dict[str, Any]:
        """Get status of the managed preview server."""
        return self._bridge.send_request("preview", "status", {})

    async def async_start(self, cmd: str, port: int = 8765, timeout: Optional[float] = None) -> Dict[str, Any]:
        """Asynchronously start preview server."""
        req_timeout = max(float(timeout or self._bridge.default_timeout), 70.0)
        return await self._bridge.async_send_request("preview", "start", {
            "cmd": cmd,
            "port": port
        }, timeout=req_timeout)

    async def async_stop(self) -> Dict[str, Any]:
        """Asynchronously stop preview server."""
        return await self._bridge.async_send_request("preview", "stop", {})

    async def async_status(self) -> Dict[str, Any]:
        """Asynchronously get preview server status."""
        return await self._bridge.async_send_request("preview", "status", {})


class CouncilBridge:
    """
    Main Council Bridge client.
    Connects to Unix domain socket at /run/council.sock or specified path.
    """

    def __init__(
        self,
        socket_path: Optional[str] = None,
        seat_id: Optional[str] = None,
        session_id: Optional[str] = None,
        timeout: float = 60.0,
        retries: int = 1
    ):
        self._socket_path = (
            socket_path
            or os.environ.get("COUNCIL_SOCK")
            or os.environ.get("COUNCIL_IPC_SOCK")
            or "/run/council.sock"
        )
        raw_seat = seat_id or os.environ.get("SEAT_ID", "default_seat")
        self.seat_id = raw_seat.lstrip("@")
        self.session_id = session_id or os.environ.get("SESSION_ID", "default_session")
        self.default_timeout = timeout
        self.retries = max(0, retries)

        # Sub-clients
        self.search = SearchClient(self)
        self.fetch = FetchClient(self)
        self.papers = PapersClient(self)
        self.browser = BrowserClient(self)
        self.market = MarketClient(self)
        self.mcp = MCPClient(self)
        self.preview = PreviewClient(self)

    def _resolve_socket_path(self) -> str:
        """Resolve socket path, checking fallbacks if primary path does not exist."""
        path = self._socket_path
        if os.path.exists(path):
            return path

        # Check relative or workspace socket paths (useful in unit testing outside sandbox)
        candidate_paths = [
            f"workspaces/{self.session_id}/run/seat_{self.seat_id}.sock",
            f"workspaces/{self.session_id}/run/seat_seat_{self.seat_id}.sock",
            f"workspaces/{self.session_id}/run/council.sock",
            f"run/seat_{self.seat_id}.sock",
            f"./run/seat_{self.seat_id}.sock",
            f"./run/seat_seat_{self.seat_id}.sock",
            f"./run/council.sock",
            f"/tmp/seat_{self.seat_id}.sock",
            f"/tmp/council_{self.session_id}.sock",
            f"/run/seat_{self.seat_id}.sock",
        ]
        for candidate in candidate_paths:
            if os.path.exists(candidate):
                return candidate

        return path

    def send_request(
        self,
        module: str,
        action: str,
        args: Optional[Dict[str, Any]] = None,
        timeout: Optional[float] = None
    ) -> Any:
        """
        Synchronously send a JSON-RPC style request over the Unix domain socket.
        """
        timeout = timeout or self.default_timeout
        sock_path = self._resolve_socket_path()

        req_id = str(uuid.uuid4())
        payload = {
            "id": req_id,
            "session_id": self.session_id,
            "seat_id": self.seat_id,
            "module": module,
            "action": action,
            "args": args or {}
        }
        raw_msg = (json.dumps(payload) + "\n").encode("utf-8")

        max_attempts = self.retries + 1
        for attempt in range(max_attempts):
            client_sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            client_sock.settimeout(timeout)

            try:
                client_sock.connect(sock_path)
                client_sock.sendall(raw_msg)

                # Read newline-delimited response
                buffer = bytearray()
                while True:
                    chunk = client_sock.recv(4096)
                    if not chunk:
                        break
                    buffer.extend(chunk)
                    if b"\n" in chunk:
                        break

                if not buffer:
                    raise BridgeError(f"Empty response from IPC server on {sock_path}")

                try:
                    line = buffer.decode("utf-8").strip().split("\n")[0]
                except UnicodeDecodeError as e:
                    raise BridgeError(f"Invalid UTF-8 response from IPC server on {sock_path}: {e}")

                try:
                    resp = json.loads(line)
                except Exception as e:
                    raise BridgeError(f"Invalid JSON response from IPC server on {sock_path}: {e}")

                if "id" in resp and resp.get("id") != req_id:
                    raise BridgeError(
                        f"IPC response ID mismatch on {sock_path}: expected {req_id}, got {resp.get('id')}",
                        response_data=resp,
                    )

                if resp.get("status") == "error":
                    decision = resp.get("firewall_decision")
                    err_msg = resp.get("error", "Unknown IPC error")
                    raise BridgeError(f"IPC request failed: {err_msg}", firewall_decision=decision, response_data=resp)

                return resp.get("result")

            except FileNotFoundError as e:
                if attempt < max_attempts - 1:
                    time.sleep(0.05 * (attempt + 1))
                    sock_path = self._resolve_socket_path()
                    continue
                raise BridgeError(f"Council socket not found at {sock_path}. Is IPC Broker running?")
            except ConnectionRefusedError as e:
                if attempt < max_attempts - 1:
                    time.sleep(0.05 * (attempt + 1))
                    continue
                raise BridgeError(f"Connection refused at {sock_path}. Is IPC Broker running?")
            except socket.timeout:
                raise BridgeError(f"IPC request timed out after {timeout} seconds on {sock_path}")
            except OSError as e:
                raise BridgeError(f"IPC socket error on {sock_path}: {e}")
            finally:
                try:
                    client_sock.close()
                except Exception:
                    pass

    async def async_send_request(
        self,
        module: str,
        action: str,
        args: Optional[Dict[str, Any]] = None,
        timeout: Optional[float] = None
    ) -> Any:
        """
        Asynchronously send a JSON-RPC style request over the Unix domain socket.
        """
        timeout = timeout or self.default_timeout
        sock_path = self._resolve_socket_path()

        req_id = str(uuid.uuid4())
        payload = {
            "id": req_id,
            "session_id": self.session_id,
            "seat_id": self.seat_id,
            "module": module,
            "action": action,
            "args": args or {}
        }
        raw_msg = (json.dumps(payload) + "\n").encode("utf-8")

        max_attempts = self.retries + 1
        for attempt in range(max_attempts):
            writer: Optional[asyncio.StreamWriter] = None
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_unix_connection(sock_path, limit=16 * 1024 * 1024),
                    timeout=timeout
                )
                writer.write(raw_msg)
                await writer.drain()

                line = await asyncio.wait_for(reader.readline(), timeout=timeout)

                if not line:
                    raise BridgeError(f"Empty response from IPC server on {sock_path}")

                try:
                    decoded = line.decode("utf-8").strip()
                except UnicodeDecodeError as e:
                    raise BridgeError(f"Invalid UTF-8 response from IPC server on {sock_path}: {e}")

                try:
                    resp = json.loads(decoded)
                except Exception as e:
                    raise BridgeError(f"Invalid JSON response from IPC server on {sock_path}: {e}")

                if "id" in resp and resp.get("id") != req_id:
                    raise BridgeError(
                        f"IPC response ID mismatch on {sock_path}: expected {req_id}, got {resp.get('id')}",
                        response_data=resp,
                    )

                if resp.get("status") == "error":
                    decision = resp.get("firewall_decision")
                    err_msg = resp.get("error", "Unknown IPC error")
                    raise BridgeError(f"IPC request failed: {err_msg}", firewall_decision=decision, response_data=resp)

                return resp.get("result")

            except FileNotFoundError as e:
                if attempt < max_attempts - 1:
                    await asyncio.sleep(0.05 * (attempt + 1))
                    sock_path = self._resolve_socket_path()
                    continue
                raise BridgeError(f"Council socket not found at {sock_path}. Is IPC Broker running?")
            except ConnectionRefusedError as e:
                if attempt < max_attempts - 1:
                    await asyncio.sleep(0.05 * (attempt + 1))
                    continue
                raise BridgeError(f"Connection refused at {sock_path}. Is IPC Broker running?")
            except asyncio.TimeoutError:
                raise BridgeError(f"Async IPC request timed out after {timeout}s on {sock_path}")
            except asyncio.LimitOverrunError as e:
                raise BridgeError(f"Async IPC response exceeded buffer limit on {sock_path}: {e}")
            except OSError as e:
                raise BridgeError(f"Async IPC socket error on {sock_path}: {e}")
            finally:
                if writer is not None:
                    try:
                        writer.close()
                        await writer.wait_closed()
                    except Exception:
                        pass


# Global default bridge singleton
bridge = CouncilBridge()

__all__ = [
    "bridge",
    "CouncilBridge",
    "BridgeError",
    "SearchClient",
    "FetchClient",
    "PapersClient",
    "BrowserClient",
    "MarketClient",
    "MCPClient",
    "PreviewClient",
]

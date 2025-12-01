"""
Clean.py - Text cleaning and scraping utilities

This module provides functions for:
- Scraping URLs using Firecrawl API
- Cleaning scraped text (removing ads, formatting issues, etc.)
- Caching scraped results to avoid duplicate requests
"""

import re
import requests
import os
import json
import hashlib
from pathlib import Path

# Configuration
SCRAPE_TIMEOUT = int(os.environ.get("SCRAPE_TIMEOUT", "60"))
CACHE_DIR = os.environ.get("SCRAPE_CACHE_DIR", "data/cache")

# Create cache directory
Path(CACHE_DIR).mkdir(parents=True, exist_ok=True)

# In-memory cache
_cache = {}


def _get_cache_path(url):
    """Get file path for cached URL result"""
    url_hash = hashlib.md5(url.encode()).hexdigest()[:16]
    return os.path.join(CACHE_DIR, f"{url_hash}.json")


def _load_cache(url):
    """Load from memory or file cache"""
    if url in _cache:
        return _cache[url]

    try:
        path = _get_cache_path(url)
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
                _cache[url] = data
                return data
    except:
        pass
    return None


def _save_cache(url, data):
    """Save to both memory and file cache"""
    _cache[url] = data
    try:
        path = _get_cache_path(url)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f)
    except:
        pass


# Precompiled regex patterns for text cleaning
CLEANUP_PATTERNS = [
    (re.compile(r"#### Choose your Ad Blocker.*?Go Back", re.DOTALL), ""),
    (
        re.compile(r"Privacy Preference Center.*?Privacy Preference Center", re.DOTALL),
        "",
    ),
    (re.compile(r"\*\s*### Your Privacy.*?Allow All\n", re.DOTALL), ""),
    (re.compile(r"Read More:.*?\n"), "\n"),
    (re.compile(r"Sponsored Content.*?\n"), "\n"),
    (re.compile(r"\[.*?\]\(.*?\)"), ""),  # Remove markdown links
    (re.compile(r"Ads help fund our journalism\..*", re.DOTALL), ""),
    (re.compile(r"\r"), ""),
    (re.compile(r"\\n"), "\n"),
    (re.compile(r"\s{3,}"), " "),
    (re.compile(r"\n{3,}"), "\n\n"),
]


def clean_text(text):
    """Clean scraped text by removing ads, formatting issues, etc."""
    if not text:
        return ""

    for pattern, replacement in CLEANUP_PATTERNS:
        text = pattern.sub(replacement, text)

    return text.strip()


def scrape_from_url(url, firecrawl_url="http://localhost:3002"):
    """
    Scrape a URL using Firecrawl API.
    Returns the raw API response or None on failure.
    """
    if not url:
        return None

    try:
        response = requests.post(
            f"{firecrawl_url}/v1/scrape",
            headers={"Content-Type": "application/json"},
            json={
                "url": url,
                "formats": ["markdown"],
                "timeout": SCRAPE_TIMEOUT * 1000,
            },
            timeout=SCRAPE_TIMEOUT,
        )
        response.raise_for_status()
        result = response.json()

        if result.get("success") == False:
            print(f"Firecrawl failed for {url[:50]}: {result.get('error')}")
            return None

        return result
    except requests.exceptions.Timeout:
        print(f"Timeout scraping {url[:50]}")
        return None
    except Exception as e:
        print(f"Error scraping {url[:50]}: {e}")
        return None


def scrape_with_metadata(url, firecrawl_url="http://localhost:3002"):
    """
    Scrape URL and return (cleaned_text, tags, title) tuple.
    Uses caching to avoid duplicate requests.
    Never raises exceptions - returns empty values on failure.
    """
    if not url or url.strip() == "":
        return "", [], ""

    # Check cache
    cached = _load_cache(url)
    if cached:
        return (
            cached.get("content", ""),
            cached.get("tags", []),
            cached.get("title", ""),
        )

    # Scrape
    result = scrape_from_url(url, firecrawl_url)
    if result is None:
        _save_cache(url, {"title": "", "content": "", "tags": []})
        return "", [], ""

    try:
        data = result.get("data", {}) or {}
        metadata = data.get("metadata", {}) or {}

        # Extract and clean content
        content = data.get("markdown", "") or ""
        content = clean_text(content)
        if len(content) > 5000:
            content = content[:5000]

        # Extract title
        title = metadata.get("ogTitle", "") or metadata.get("title", "") or ""

        # Extract tags
        tags = metadata.get("article:tag", []) or metadata.get("keywords", []) or []
        if isinstance(tags, str):
            tags = [tags] if tags else []

        # Cache result
        _save_cache(url, {"title": title, "content": content, "tags": tags})

        return content, tags, title
    except Exception as e:
        print(f"Error processing result for {url[:50]}: {e}")
        _save_cache(url, {"title": "", "content": "", "tags": []})
        return "", [], ""


def basic_clean_text(url, firecrawl_url="http://localhost:3002"):
    """Scrape and return cleaned text only"""
    content, _, _ = scrape_with_metadata(url, firecrawl_url)
    return content


def clear_cache():
    """Clear the in-memory cache"""
    global _cache
    _cache = {}

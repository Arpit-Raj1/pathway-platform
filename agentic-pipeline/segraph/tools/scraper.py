import os
import re
import json
import shutil
import tempfile
import requests
from bs4 import BeautifulSoup
from datetime import datetime, timezone
from dateutil import parser
from urllib.parse import urlparse
from ddgs import DDGS
import newspaper
RSS_FEEDS = [
    "https://finance.yahoo.com/news/rss",
    "https://www.livemint.com/rss/news",
    "https://economictimes.indiatimes.com/rssfeedsdefault.cms",
]
HEADERS = {"User-Agent": "Mozilla/5.0"}
OUT_DIR = "./rag_data"


def article_exists(out_dir, url):
    # Checks for duplcates
    for fname in os.listdir(out_dir):
        if not fname.endswith(".json"):
            continue
        try:
            with open(os.path.join(out_dir, fname), "r") as f:
                data = json.load(f)
                if data.get("url") == url:
                    return True
        except Exception:
            continue
    return False


def save_to_dir(articles, out_dir=OUT_DIR):
    # save to dir
    os.makedirs(out_dir, exist_ok=True)
    valid = 0
    for i, article in enumerate(articles):
        if not article.get("text") or not article.get("title"):
            continue
        if article_exists(out_dir, article.get("url", "")):
            print(f"Duplicate article detected {article.get('url')}")
            continue
        # Convert datetime → string
        for k, v in list(article.items()):
            if isinstance(v, datetime):
                article[k] = v.isoformat()

        # Atomic write
        path = os.path.join(out_dir, f"{i:06d}.json")
        with tempfile.NamedTemporaryFile("w", delete=False, dir=out_dir, encoding="utf-8") as tmp:
            json.dump(article, tmp, ensure_ascii=False, separators=(",", ":"))
            tmp.flush()
            os.fsync(tmp.fileno())
        shutil.move(tmp.name, path)
        valid += 1
    print(f"Saved {valid} valid articles to {out_dir}")


def normalize_date(val):
    # Convert to Datetime
    if not val:
        return None
    if isinstance(val, datetime):
        return val
    try:
        return parser.parse(val)
    except Exception:
        return None


# Fetchers
def fetch_news(query, max_results=10, region="in-en"):
    # Fetch news using DDG
    items, ddgs = [], DDGS()
    try:
        for it in ddgs.news(query, max_results=max_results, region=region):
            if it.get("url"):
                items.append({
                    "title": it.get("title", ""),
                    "url": it.get("url"),
                    "date": it.get("date", None),
                    "body": it.get("body", ""),
                    "source": it.get("source", ""),
                    "image": it.get("image", None)
                })
    except Exception as e:
        print(f"Failed to fetch DDG news: {e}")
    return items

def fetch_rss_query(query, max_results=10):
    # Fetch links from rss feeds
    all_results = []
    pattern = re.compile(re.escape(query), re.IGNORECASE)

    for rss_url in RSS_FEEDS:
        print(f"Checking RSS: {rss_url}")
        try:
            res = requests.get(rss_url, headers=HEADERS, timeout=10)
            res.raise_for_status()
            soup = BeautifulSoup(res.content, "xml")
            items = soup.find_all("item")
            print(f"Found {len(items)} items total")

            matched = []
            for entry in items:
                title = entry.title.text.strip() if entry.title else ""
                summary = entry.description.text.strip() if entry.description else ""
                link = entry.link.text.strip() if entry.link else ""
                pub_date = entry.pubDate.text.strip() if entry.pubDate else None

                if pattern.search(title) or pattern.search(summary):
                    matched.append({
                        "title": title,
                        "url": link,
                        "date": pub_date,
                        "body": summary,
                        "source": rss_url,
                        "image": None
                    })
                if len(matched) >= max_results:
                    break

            print(f" {len(matched)} matches for '{query}' in {rss_url}")
            all_results.extend(matched)

        except requests.exceptions.RequestException as e:
            print(f"RSS request failed for {rss_url}: {e}")
        except Exception as e:
            print(f"RSS parsing failed for {rss_url}: {e}")

    return all_results


def fetch_text(url):
    #  Try newspaper4k first fallback to bs
    try:
        art = newspaper.Article(url)
        art.download()
        art.parse()
        return {
            "text": art.text or "",
            "authors": art.authors or [],
            "publish_date": art.publish_date,
            "top_image": art.top_image or None,
            "keywords": getattr(art, "keywords", []) or [],
            "summary": getattr(art, "summary", "") or ""
        }
    except Exception as e:
        print(f"[Newspaper failed for {url}]: {e}")
        return fetch_direct(url)


def fetch_direct(url):
    # Fallback
    try:
        res = requests.get(url, headers=HEADERS, timeout=15)
        res.raise_for_status()
        soup = BeautifulSoup(res.text, "html.parser")
        body = soup.find("body")
        text = body.get_text(separator="\n", strip=True) if body else ""
        return {
            "text": text,
            "authors": [],
            "publish_date": None,
            "top_image": None,
            "keywords": [],
            "summary": ""
        }
    except Exception as e:
        print(f"[Requests failed for {url}]: {e}")
        return {"text": "", "authors": [], "publish_date": None, "top_image": None, "keywords": [], "summary": ""}


# Main scraper
def scrape(query, max_articles=5):
    print(f"\nFetching results for query: {query}")

    # Fetch both DDG and RSS
    ddg_results = fetch_news(query, max_results=max_articles * 2)
    rss_results = fetch_rss_query(query, max_results=max_articles * 2)
    combined = ddg_results + rss_results

    if not combined:
        print("No articles fetched.")
        return []

    print(f"Total fetched before filtering: {len(combined)}")

    articles = []
    for n in combined:
        n["publish_date"] = normalize_date(n.get("date"))
        full = fetch_text(n["url"])
        if not full or not (full.get("text") or "").strip():
            continue
        for k, v in full.items():
            if v is not None:
                n[k] = v
        if (n.get("text") or "").strip():
            articles.append(n)

    # Sort by publish date
    for a in articles:
        dt = a.get("publish_date")
        if isinstance(dt, datetime) and dt.tzinfo is None:
            a["publish_date"] = dt.replace(tzinfo=timezone.utc)

    articles.sort(
        key=lambda x: x.get("publish_date") or datetime(2000, 1, 1, tzinfo=timezone.utc),
        reverse=True,
    )

    save_to_dir(articles)
    return articles[:max_articles]

if __name__ == "__main__":
    q = os.environ.get("QUERY", "Infosys")
    n = int(os.environ.get("MAX_ARTICLES", "10"))
    out = scrape(q, max_articles=n)
    print(f"\n[Collected {len(out)} articles for query: {q}")

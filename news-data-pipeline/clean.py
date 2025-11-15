# can reduce 14k tokens to 5k tokens after cleaning the raw text

import re
import requests

def scrape_from_url(url, firecrawl_url="http://localhost:3002"):
    """Scrape URL using Firecrawl API"""
    try:
        response = requests.post(
            f"{firecrawl_url}/v2/scrape",
            headers={"Content-Type": "application/json"},
            json={"url": url},
            timeout=30
        )
        response.raise_for_status()
        return response.json()
    except Exception as e:
        print(f"Error scraping {url}: {e}")
        return None

# Precompile regex patterns for better performance
PATTERNS = [
    (re.compile(r"(\n|.)*#### Choose your Ad Blocker.*?\nGo Back", re.DOTALL), '\n'),
    (re.compile(r"Privacy Preference Center\s*-+\s*Privacy Preference Center\s*-+"), '\n'),
    (re.compile(r"\*\s*### Your Privacy.*?\nConfirm My Choices\n\nAllow All\n", re.DOTALL), '\n'),
    (re.compile(r"\nRead More:.*"), '\n'),
    (re.compile(r"\nSponsored Content.*"), '\n'),
    (re.compile(r"[•*]\s*([^\n])"), r'\1'),  # Keep content after list markers
    (re.compile(r"[•*]\s*\n"), '\n'),
    (re.compile(r"\r"), ''),
    (re.compile(r"\\n"), '\n'),
    (re.compile(r"\s{2,}"), ' '),  # Multiple spaces to single space
    (re.compile(r"(\n\s*)+\n"), '\n'),
]

FINAL_CLEANUP_PATTERNS = [
    (re.compile(r'\[.*?\]\(.*?\)'), ''),  # Remove markdown links
    (re.compile(r'Most Recent Post|Read more about .*?:|Share This Story'), ''),
    (re.compile(r'\nAds help fund our journalism\.[\s\S]*'), ''),
    (re.compile(r'\n\s*\n\s*\n+'), '\n\n'),  # Multiple newlines to double newline
]

def clean_text(your_text):
    """Optimized text cleaning with precompiled regex patterns"""
    if not your_text:
        return ""
    
    # Apply initial patterns
    for pattern, replacement in PATTERNS:
        your_text = pattern.sub(replacement, your_text)
    
    # Apply final cleanup
    for pattern, replacement in FINAL_CLEANUP_PATTERNS:
        your_text = pattern.sub(replacement, your_text)
    
    return your_text.strip()

def basic_clean_text(url, firecrawl_url="http://localhost:3002"):
    """Scrape and clean text from URL"""
    result = scrape_from_url(url, firecrawl_url)
    if result is None:
        return ""
    
    # Extract markdown from response
    text = result.get("data", {}).get("markdown", "")
    cleaned_text = clean_text(text)
    return cleaned_text

def scrape_with_metadata(url, firecrawl_url="http://localhost:3002"):
    """Scrape URL and return cleaned text, tags, and title"""
    result = scrape_from_url(url, firecrawl_url)
    if result is None:
        return "", [], ""
    
    data = result.get("data", {})
    
    # Extract and clean markdown
    text = data.get("markdown", "")
    cleaned_text = clean_text(text)
    
    # Extract metadata
    metadata = data.get("metadata", {})
    
    # Extract tags from article:tag field
    tags = metadata.get("article:tag", []) if metadata else []
    
    # If no article:tag, try keywords or tags
    if not tags:
        tags = metadata.get("keywords", [])
    if not tags:
        tags = data.get("tags", [])
    
    # Extract title from ogTitle
    title = metadata.get("ogTitle", "") if metadata else ""
    
    # If no ogTitle, try other title fields
    if not title:
        title = metadata.get("title", "")
    
    return cleaned_text, tags, title
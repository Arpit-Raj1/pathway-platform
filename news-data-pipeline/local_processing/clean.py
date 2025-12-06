"""
Clean.py - Text cleaning and scraping utilities

This module provides functions for:
- Scraping URLs using Firecrawl API
- Cleaning scraped text (removing ads, formatting issues, etc.)
- Caching scraped results to avoid duplicate requests
"""

import requests
import os
import json
import hashlib
from pathlib import Path

# Optional Rust-backed regex (flpc) for speed; falls back to stdlib re.
# Note: flpc is optimized for matching, not substitution, so we use it for search only
# and fall back to standard re for substitution operations.
import re  # Always use standard re for substitutions

_USING_FLPC = False
try:
    import flpc  # type: ignore
    _USING_FLPC = True
except Exception:
    pass

# Flag constants (flpc doesn't expose these, so define as no-ops)
re.MULTILINE = 0
re.IGNORECASE = 0
re.DOTALL = 0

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


# Precompiled regex patterns for text cleaning - ROBUST VERSION
# Organized by category for maintainability

# Navigation and Menu patterns
NAV_MENU_PATTERNS = [
    # Common navigation markers
    re.compile(r"^(Home|Menu|Navigation|Nav|Main Menu|Site Map)[\s\|>\-•]+.*$", re.MULTILINE | re.IGNORECASE),
    re.compile(r"(Skip to (main )?content|Jump to navigation).*?\n", re.IGNORECASE),
    re.compile(r"^\s*(Home|About( Us)?|Contact( Us)?|Subscribe|Login|Sign [Uu]p|Register|My Account|Cart|Search)\s*[\|\-•>\n]", re.MULTILINE),
    # Breadcrumb patterns
    re.compile(r"^.*?(?:Home|News|World|Business|Sports|Entertainment)\s*[>»›/]\s*.*?[>»›/].*$", re.MULTILINE),
    # Menu lists (short items separated by pipes or bullets)
    re.compile(r"^(\s*[\w\s]+\s*[\|•·]\s*){3,}[\w\s]+\s*$", re.MULTILINE),
]

# Advertisement and Promotion patterns
AD_PROMO_PATTERNS = [
    # Ad blocker notices
    re.compile(r"#### Choose your Ad Blocker.*?Go Back", re.DOTALL),
    re.compile(r"(Please\s+)?(disable|turn off|whitelist).*?(ad[\-\s]?block|adblocker).*?\n", re.IGNORECASE | re.DOTALL),
    re.compile(r"Ads help fund our journalism\..*", re.DOTALL),
    # Sponsored content
    re.compile(r"(Sponsored|Promoted|Advertisement|Advertorial|Partner Content|Paid Content|AD):?\s*.*?\n", re.IGNORECASE),
    re.compile(r"Sponsored Content.*?\n", re.IGNORECASE),
    re.compile(r"\[?(AD|Advertisement|Sponsored)\]?", re.IGNORECASE),
    # Subscription prompts
    re.compile(r"(Subscribe|Sign up|Get|Join)(\s+now)?(\s+for)?(\s+free)?(\s+to)?(\s+(our|the))?\s+(newsletter|updates|alerts|notifications).*?\n", re.IGNORECASE),
    re.compile(r"(Unlock|Access|Get)\s+(unlimited|full|premium)\s+(access|content|articles?).*?\n", re.IGNORECASE),
    re.compile(r"Already a (subscriber|member)\?.*?\n", re.IGNORECASE),
    # Paywall text
    re.compile(r"(This (article|content) is (for|available to))?\s*(premium|paid|subscribers?|members?)(\s+only)?.*?\n", re.IGNORECASE),
]

# Privacy and Cookie patterns
PRIVACY_COOKIE_PATTERNS = [
    re.compile(r"Privacy Preference Center.*?Privacy Preference Center", re.DOTALL),
    re.compile(r"\*\s*### Your Privacy.*?Allow All\n", re.DOTALL),
    re.compile(r"(We use cookies|This (site|website) uses cookies).*?(Accept|Reject|Manage|Learn more|OK|Got it).*?\n", re.IGNORECASE | re.DOTALL),
    re.compile(r"(Cookie|Privacy)\s*(Policy|Notice|Settings|Preferences).*?(Accept|Reject|Close).*?\n", re.IGNORECASE | re.DOTALL),
    re.compile(r"By (continuing|using|browsing).*?you (agree|consent|accept).*?(cookies|policy|terms).*?\n", re.IGNORECASE | re.DOTALL),
    re.compile(r"GDPR|CCPA|Do Not Sell My (Personal )?(Information|Data)", re.IGNORECASE),
]

# Social Media and Sharing patterns  
SOCIAL_SHARE_PATTERNS = [
    re.compile(r"(Share|Follow|Like|Tweet|Pin|Post)\s*(this|on|us|me)?\s*(on\s+)?(Facebook|Twitter|X|LinkedIn|Instagram|Pinterest|WhatsApp|Reddit|Email|Telegram)[\s\|•]*", re.IGNORECASE),
    re.compile(r"^\s*(Facebook|Twitter|X|LinkedIn|Instagram|Pinterest|WhatsApp|Reddit|Email|Telegram|YouTube|TikTok)\s*$", re.MULTILINE | re.IGNORECASE),
    re.compile(r"(Share|Follow)\s*:?\s*[\s\|•]*(Facebook|Twitter|X|LinkedIn).*?\n", re.IGNORECASE),
    re.compile(r"@\w+\s+(on\s+)?(Twitter|Instagram|X)", re.IGNORECASE),
    re.compile(r"#\w+\s+#\w+\s+#\w+", re.IGNORECASE),  # Multiple hashtags
]

# Footer and Boilerplate patterns
FOOTER_BOILERPLATE_PATTERNS = [
    # Copyright notices
    re.compile(r"(©|Copyright|\(c\))\s*\d{4}.*?(All [Rr]ights [Rr]eserved|Inc\.|LLC|Ltd\.?).*?\n", re.IGNORECASE),
    re.compile(r"All [Rr]ights [Rr]eserved\.?.*?\n"),
    # Terms and policies
    re.compile(r"(Terms (of|and) (Service|Use)|Privacy Policy|Cookie Policy|Disclaimer)\s*[\|•\-]?", re.IGNORECASE),
    # Contact info boilerplate
    re.compile(r"(Contact [Uu]s|Get in [Tt]ouch|Reach [Oo]ut)\s*:?\s*(at|via)?\s*\n", re.IGNORECASE),
    # Newsletter signup at end
    re.compile(r"(Sign up for|Subscribe to|Join) our (daily|weekly|morning|evening)?\s*(newsletter|briefing|digest|roundup).*$", re.IGNORECASE | re.DOTALL),
]

# Related Content patterns
RELATED_CONTENT_PATTERNS = [
    re.compile(r"(Read|See|View)\s*(More|Also|Next|Related)[\s:]+.*?\n", re.IGNORECASE),
    re.compile(r"(Related|Recommended|Popular|Trending|More)\s*(Articles?|Stories|News|Posts|Content)[\s:]*\n", re.IGNORECASE),
    re.compile(r"(You (May|Might) (Also )?(Like|Enjoy)|More (From|Like) This)[\s:]*\n", re.IGNORECASE),
    re.compile(r"(Previous|Next)\s*(Article|Story|Post)[\s:]*.*?\n", re.IGNORECASE),
    re.compile(r"^\s*MORE:\s*.*$", re.MULTILINE),
]

# Author and Metadata patterns (keep author name, remove boilerplate)
AUTHOR_META_PATTERNS = [
    re.compile(r"(By|Written by|Author|Reporter|Correspondent)[\s:]+[A-Z][a-z]+\s+[A-Z][a-z]+(\s*,\s*(Staff|Senior|Contributing)?\s*(Writer|Reporter|Editor|Correspondent))?\s*[\|•\-]?\s*\n", re.IGNORECASE),
    re.compile(r"(Published|Updated|Posted|Modified)[\s:]+\d{1,2}[\/\-\.]\d{1,2}[\/\-\.]\d{2,4}.*?\n", re.IGNORECASE),
    re.compile(r"\d{1,2}\s*(hours?|mins?|minutes?|days?|weeks?)\s*ago", re.IGNORECASE),
]

# Markdown and Formatting cleanup
FORMATTING_PATTERNS = [
    (re.compile(r"\[([^\]]+)\]\([^\)]+\)"), r"\1"),  # Convert markdown links to text
    (re.compile(r"!\[([^\]]*)\]\([^\)]+\)"), ""),  # Remove markdown images
    (re.compile(r"^#{1,6}\s*$", re.MULTILINE), ""),  # Empty headers
    (re.compile(r"\*{2,}"), ""),  # Multiple asterisks
    (re.compile(r"_{2,}"), ""),  # Multiple underscores
    (re.compile(r"`{3,}[\w]*\n"), ""),  # Code block markers
    (re.compile(r"\r"), ""),
    (re.compile(r"\\n"), "\n"),
    (re.compile(r"\t+"), " "),
    (re.compile(r"[ ]{3,}"), " "),  # Multiple spaces
    (re.compile(r"\n{3,}"), "\n\n"),  # Multiple newlines
    (re.compile(r"^\s+$", re.MULTILINE), ""),  # Whitespace-only lines
]

# Video/Media embed patterns
MEDIA_EMBED_PATTERNS = [
    re.compile(r"(Watch|Play|View)\s*(the\s+)?(video|clip|trailer).*?\n", re.IGNORECASE),
    re.compile(r"\[video\]|\[image\]|\[photo\]|\[gallery\]", re.IGNORECASE),
    re.compile(r"(Image|Photo|Video)\s*(credit|source|courtesy)[\s:]+.*?\n", re.IGNORECASE),
    re.compile(r"(Getty|Reuters|AP|AFP|Shutterstock|iStock)\s*(Images?|Photos?)?\s*\n?", re.IGNORECASE),
]

# Comment section patterns
COMMENT_PATTERNS = [
    re.compile(r"(Comments?|Discussion|Join the (conversation|discussion))[\s:]*\n", re.IGNORECASE),
    re.compile(r"(Leave|Post|Add)\s*a?\s*(comment|reply).*?\n", re.IGNORECASE),
    re.compile(r"\d+\s*(comments?|replies|reactions?)", re.IGNORECASE),
    re.compile(r"(Sign in|Log in)\s*to\s*(comment|post|reply)", re.IGNORECASE),
]

# Combine all patterns for cleaning
ALL_REMOVAL_PATTERNS = (
    NAV_MENU_PATTERNS +
    AD_PROMO_PATTERNS +
    PRIVACY_COOKIE_PATTERNS +
    SOCIAL_SHARE_PATTERNS +
    FOOTER_BOILERPLATE_PATTERNS +
    RELATED_CONTENT_PATTERNS +
    AUTHOR_META_PATTERNS +
    MEDIA_EMBED_PATTERNS +
    COMMENT_PATTERNS
)

# Combine all removal regexes into a single pass for speed.
# Only try to combine flags if using standard re module (flpc doesn't support flags)
if _USING_FLPC:
    # For flpc, just use patterns directly without trying to combine flags
    REMOVAL_COMBINED_PATTERN = None
else:
    # Standard re module
    _REMOVAL_FLAGS = 0
    for _p in ALL_REMOVAL_PATTERNS:
        _REMOVAL_FLAGS |= _p.flags
    
    try:
        REMOVAL_COMBINED_PATTERN = re.compile(
            "|".join(f"(?:{_p.pattern})" for _p in ALL_REMOVAL_PATTERNS),
            _REMOVAL_FLAGS,
        )
    except Exception:
        # If combining patterns fails, fall back to None
        REMOVAL_COMBINED_PATTERN = None

# Legacy pattern list for backward compatibility
CLEANUP_PATTERNS = [
    (re.compile(r"#### Choose your Ad Blocker.*?Go Back", re.DOTALL), ""),
    (re.compile(r"Privacy Preference Center.*?Privacy Preference Center", re.DOTALL), ""),
    (re.compile(r"\*\s*### Your Privacy.*?Allow All\n", re.DOTALL), ""),
    (re.compile(r"Read More:.*?\n"), "\n"),
    (re.compile(r"Sponsored Content.*?\n"), "\n"),
    (re.compile(r"\[.*?\]\(.*?\)"), ""),
    (re.compile(r"Ads help fund our journalism\..*", re.DOTALL), ""),
    (re.compile(r"\r"), ""),
    (re.compile(r"\\n"), "\n"),
    (re.compile(r"\s{3,}"), " "),
    (re.compile(r"\n{3,}"), "\n\n"),
]


def clean_text(text):
    """
    Clean scraped text by removing ads, navigation, formatting issues, etc.
    Uses comprehensive regex patterns to remove noise.
    """
    if not text:
        return ""

    # First pass: Apply removal patterns
    if _USING_FLPC:
        # For flpc, apply patterns individually
        for pattern in ALL_REMOVAL_PATTERNS:
            text = pattern.sub("", text)
    else:
        # For standard re module, use combined pattern for speed
        text = REMOVAL_COMBINED_PATTERN.sub("", text)
    
    # Second pass: Apply formatting patterns (with specific replacements)
    for pattern, replacement in FORMATTING_PATTERNS:
        text = pattern.sub(replacement, text)
    
    # Third pass: Clean up any remaining issues
    # Remove lines that are too short (likely menu items or labels)
    lines = text.split('\n')
    cleaned_lines = []
    for line in lines:
        stripped = line.strip()
        # Keep lines that are either empty (paragraph breaks) or substantial
        if not stripped or len(stripped) > 20:
            cleaned_lines.append(line)
        # Also keep shorter lines if they end with sentence punctuation
        elif stripped and stripped[-1] in '.!?':
            cleaned_lines.append(line)
    
    text = '\n'.join(cleaned_lines)
    
    # Final cleanup
    text = re.sub(r'\n{3,}', '\n\n', text)  # Max 2 newlines
    text = re.sub(r'[ ]{2,}', ' ', text)  # Max 1 space
    
    return text.strip()


def clean_text_basic(text):
    """Legacy basic cleaning - uses original CLEANUP_PATTERNS only"""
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

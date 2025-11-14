# can reduce 14k tokens to 5k tokens after cleaning the raw text

import re
import requests

def scrape_from_url(url):
    response = requests.post(
        "http://localhost:3002/v2/scrape",
        headers={"Content-Type": "application/json"},
        json={"url": url}
    )
    response.raise_for_status()
    return response.json()

def clean_text(your_text):
    # 1. Remove specific unwanted sections/headers
    r1 = r"(\n|.)*#### Choose your Ad Blocker.*?\nGo Back"
    r2 = r"Privacy Preference Center\s*-+\s*Privacy Preference Center\s*-+"
    r3 = r"\*\s*### Your Privacy.*?\nConfirm My Choices\n\nAllow All\n"
    r4 = r"\nRead More:.*"
    r5 = r"\nSponsored Content.*"

    # 2. Clean up specific artifacts and characters
    r6 = r"[•*]\s*([^\n])" # List markers followed by content (keep content)
    r7 = r"[•*]\s*\n"      # Isolated list markers on a line
    r8 = r"\r"             # Carriage returns
    r9 = r"\\n"            # Escaped newlines that sometimes appear

    # 3. Standardize and reduce whitespace
    r10 = r"\s{2,}"        # Multiple spaces/tabs
    r11 = r"(\n\s*)+\n"    # Multiple newlines/blank lines
    patterns = [r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11]
    for pattern in patterns:
        your_text = re.sub(pattern, '\n', your_text, flags=re.DOTALL)
        
    cleaned_text = re.sub(r'\[.*?\]\(.*?\)', '', your_text)
    cleaned_text = re.sub(r'Most Recent Post|Read more about .*?:|Share This Story', '', cleaned_text)
    cleaned_text = re.sub(r'\nAds help fund our journalism\.[\s\S]*', '', cleaned_text)
    cleaned_text = re.sub(r'\n\s*\n\s*\n+', '\n\n', cleaned_text)

    return cleaned_text.strip()

def basic_clean_text(url):
    text = scrape_from_url(url)
    cleaned_text = clean_text(text)
    return cleaned_text
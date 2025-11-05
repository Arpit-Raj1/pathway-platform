import re


def clean_text(text: str) -> str:
    """
    Clean text by removing URLs, markdown links, escape characters,
    and non-printable characters.
    
    Args:
        text: Raw text string to clean
        
    Returns:
        Cleaned text string with normalized whitespace
    """
    if not text:
        return ""
    
    # Remove markdown-style links [text](url)
    text = re.sub(r"\[.*?\]\(.*?\)", "", text)
    
    # Remove URLs (http/https and www)
    text = re.sub(r"http\S+|www\.\S+", "", text)
    
    # Remove escape characters (\n, \r, \t)
    text = re.sub(r"\\[nrt]", " ", text)
    
    # Remove non-printable ASCII characters (keep only 0x20-0x7E range)
    text = re.sub(r"[^\x20-\x7E]+", " ", text)
    
    # Normalize whitespace (collapse multiple spaces into one)
    text = re.sub(r"\s+", " ", text)
    
    return text.strip()
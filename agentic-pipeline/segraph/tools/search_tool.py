import re
import time
import json
import requests
from bs4 import BeautifulSoup
from ddgs import DDGS
from typing import List, Dict, Optional
import trafilatura
from langchain.tools import tool


class WebSearchTool:
    def __init__(self, max_results: int = 3, delay: float = 1.0):
        self.max_results = max_results
        self.delay = delay
    
    def fetch_page_content(self, url: str) -> str:
        try:
            downloaded = trafilatura.fetch_url(url)
            if not downloaded:
                return ""
            
            text = trafilatura.extract(downloaded)
            if text and len(text.strip()) > 100:
                time.sleep(self.delay)
                return text
        except:
            pass

        return ""

    
    def search(self, query: str, max_results: Optional[int] = None) -> List[Dict[str, str]]:
        if max_results is None:
            max_results = self.max_results
        
        results_list = []
        ddgs = DDGS()
        
        try:
            results = list(ddgs.text(query, max_results=max_results))
            
            for r in results[:max_results]:
                if isinstance(r, dict) and "href" in r:
                    url = r["href"]
                    title = r.get("title", url)
                    snippet = r.get("body", "")
                    
                    # Fetch full content
                    content = self.fetch_page_content(url)
                    
                    if content:
                        # Clean content
                        lines = content.splitlines()
                        cleaned_lines = [line.strip() for line in lines if len(line.split()) > 5]
                        cleaned_content = "\n".join(cleaned_lines).strip()
                        
                        if cleaned_content and len(cleaned_content) > 100:
                            results_list.append({
                                "title": title,
                                "url": url,
                                "snippet": snippet,
                                "content": cleaned_content
                            })
        except Exception as e:
            print(f"Search failed: {e}")
        
        return results_list
    
    def search_and_summarize(self, query: str, max_results: Optional[int] = None) -> dict:
        results = self.search(query, max_results)
        
        if not results:
            return {"query": query, "results": [], "message": f"No results found for query: {query}"}
        
        formatted_results = []
        for result in results:
            formatted_results.append({
                "title": result["title"],
                "url": result["url"],
                "content": result["content"][:2000]
            })
        
        return {"query": query, "results": formatted_results}


# websearch function (The main function which is used as a tool)
def web_search(query: str, max_results: int = 5) -> dict:
    '''Returns the results of a websearch for a query'''
    tool = WebSearchTool(max_results=max_results)
    return tool.search_and_summarize(query, max_results)

# Example usage
if __name__ == "__main__":
    print("Using WebSearchTool class")
    tool = WebSearchTool(max_results=2)
    results = tool.search("latest AI developments 2024")
    print(f"Found {len(results)} results")
    for r in results:
        print(f"\nTitle: {r['title']}")
        print(f"URL: {r['url']}")
        print(f"Content length: {len(r['content'])} chars")
    
    result_text = web_search("Python web scraping tutorial", max_results=2)
    print(result_text)
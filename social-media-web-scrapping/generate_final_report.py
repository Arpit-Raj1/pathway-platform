"""
Final Report Generator
Reads Gold layer output and generates a hierarchical JSON report organized by:
  Sector -> Companies -> Posts

Output structure:
{
  "sectors": {
    "IT Services": {
      "summary": {...},
      "companies": {
        "IN_INFOSYS": {
          "name": "Infosys Limited",
          "ticker": "INFY",
          "posts": [...]
        }
      }
    }
  }
}
"""
import json
import os
from datetime import datetime
from collections import defaultdict

# Input files (Gold layer outputs)
SECTOR_OUTPUT = os.getenv("GOLD_SECTOR_FILE", "gold_sector_output.jsonl")
COMPANY_OUTPUT = os.getenv("GOLD_COMPANY_FILE", "gold_company_output.jsonl")
SUBREDDIT_OUTPUT = os.getenv("GOLD_SUBREDDIT_FILE", "gold_subreddit_output.jsonl")

# Company data for enrichment
COMPANIES_FILE = os.getenv("COMPANIES_DATA_FILE", "companies_data.json")

# Output file
FINAL_REPORT = os.getenv("FINAL_REPORT_FILE", "final_report.json")


def load_company_lookup():
    """Load company metadata for enrichment."""
    try:
        with open(COMPANIES_FILE, "r") as f:
            data = json.load(f)
        lookup = {}
        for c in data.get("companies", []):
            lookup[c["id"]] = {
                "name": c["name"],
                "ticker": c["ticker"],
                "sector": c["sector"],
                "market": c["market"],
                "description": c.get("description", ""),
                "related_companies": c.get("related_companies", []),
            }
        return lookup
    except Exception as e:
        print(f"[Report] Error loading company data: {e}")
        return {}


def read_jsonl(filepath):
    """Read JSONL file and return list of records."""
    records = []
    try:
        with open(filepath, "r") as f:
            for line in f:
                line = line.strip()
                if line:
                    try:
                        records.append(json.loads(line))
                    except json.JSONDecodeError:
                        continue
    except FileNotFoundError:
        print(f"[Report] File not found: {filepath}")
    return records


def parse_sector_data(record):
    """Parse sector_data JSON string from Gold output."""
    sector_data = record.get("sector_data", "{}")
    if isinstance(sector_data, str):
        try:
            return json.loads(sector_data)
        except:
            return {}
    return sector_data


def generate_report():
    """Generate the final hierarchical report."""
    print("[Report] Loading data...")
    
    company_lookup = load_company_lookup()
    sector_records = read_jsonl(SECTOR_OUTPUT)
    company_records = read_jsonl(COMPANY_OUTPUT)
    subreddit_records = read_jsonl(SUBREDDIT_OUTPUT)
    
    print(f"[Report] Loaded {len(sector_records)} sectors, {len(company_records)} companies, {len(subreddit_records)} subreddits")
    
    # Build hierarchical structure
    report = {
        "generated_at": datetime.utcnow().isoformat(),
        "summary": {
            "total_sectors": 0,
            "total_companies": 0,
            "total_posts": 0,
            "total_engagement": 0,
        },
        "sectors": {},
        "companies_by_id": {},
        "subreddits": {},
    }
    
    # Process sector data
    for record in sector_records:
        sector_data = parse_sector_data(record)
        sector_name = sector_data.get("sector") or record.get("sector", "Unknown")
        
        if not sector_name or sector_name == "Other":
            continue
        
        # Build sector entry
        sector_entry = {
            "name": sector_name,
            "summary": sector_data.get("summary", {
                "total_posts": record.get("post_count", 0),
                "total_companies": 0,
                "avg_score": 0,
                "avg_upvote_ratio": 0,
                "total_engagement": 0,
            }),
            "companies": {},
            "top_posts": [],
        }
        
        # Add companies from sector data
        for company in sector_data.get("companies", []):
            cid = company.get("id", "")
            if cid:
                sector_entry["companies"][cid] = {
                    "id": cid,
                    "name": company.get("name", cid),
                    "ticker": company.get("ticker", ""),
                    "market": company.get("market", ""),
                    "posts": [],
                }
        
        # Add posts from sector data
        for post in sector_data.get("posts", [])[:50]:  # Limit to top 50
            sector_entry["top_posts"].append(post)
            
            # Also add post to relevant companies
            for pc in post.get("primary_companies", []):
                cid = pc.get("id", "")
                if cid in sector_entry["companies"]:
                    sector_entry["companies"][cid]["posts"].append({
                        "title": post.get("title", ""),
                        "permalink": post.get("permalink", ""),
                        "subreddit": post.get("subreddit", ""),
                        "metrics": post.get("metrics", {}),
                    })
        
        report["sectors"][sector_name] = sector_entry
    
    # Process company data (enrich with more details)
    for record in company_records:
        cid = record.get("company_id", "")
        if not cid or cid == "UNKNOWN":
            continue
        
        # Get metadata from lookup
        meta = company_lookup.get(cid, {})
        sector = meta.get("sector") or record.get("sector", "Other")
        
        company_entry = {
            "id": cid,
            "name": meta.get("name") or record.get("company_name", cid),
            "ticker": meta.get("ticker") or record.get("ticker", ""),
            "sector": sector,
            "market": meta.get("market") or record.get("market", ""),
            "description": meta.get("description", ""),
            "related_companies": meta.get("related_companies", []),
            "metrics": {
                "post_count": record.get("post_count", 0),
                "avg_score": round(record.get("avg_score", 0), 2),
                "avg_upvote_ratio": round(record.get("avg_upvote_ratio", 0), 4),
                "total_engagement": record.get("total_engagement", 0),
            },
            "subreddits_mentioned": list(set(record.get("subreddits", [])))[:20],
            "recent_headlines": list(record.get("titles", []))[:20],
            "post_links": [f"https://reddit.com{p}" for p in list(record.get("permalinks", []))[:20]],
        }
        
        report["companies_by_id"][cid] = company_entry
        
        # Update summary
        report["summary"]["total_posts"] += record.get("post_count", 0)
        report["summary"]["total_engagement"] += record.get("total_engagement", 0)
    
    # Process subreddit data
    for record in subreddit_records:
        sub = record.get("subreddit", "")
        if not sub:
            continue
        
        # Get unique sectors and companies mentioned in this subreddit
        sectors_mentioned = list(set(record.get("sectors", [])))[:10]
        companies_mentioned = list(set(record.get("companies", [])))[:20]
        
        report["subreddits"][sub] = {
            "name": sub,
            "metrics": {
                "post_count": record.get("post_count", 0),
                "avg_score": round(record.get("avg_score", 0), 2),
                "avg_upvote_ratio": round(record.get("avg_upvote_ratio", 0), 4),
                "total_engagement": record.get("total_engagement", 0),
            },
            "sectors_discussed": [s for s in sectors_mentioned if s and s != "Other"],
            "companies_discussed": [c for c in companies_mentioned if c and c != "UNKNOWN"],
            "recent_headlines": list(record.get("titles", []))[:10],
        }
    
    # Update summary counts
    report["summary"]["total_sectors"] = len(report["sectors"])
    report["summary"]["total_companies"] = len(report["companies_by_id"])
    
    # Write final report
    print(f"[Report] Writing to {FINAL_REPORT}...")
    with open(FINAL_REPORT, "w") as f:
        json.dump(report, f, indent=2)
    
    print(f"[Report] Done! Generated report with:")
    print(f"  - {report['summary']['total_sectors']} sectors")
    print(f"  - {report['summary']['total_companies']} companies")
    print(f"  - {report['summary']['total_posts']} total posts")
    print(f"  - {len(report['subreddits'])} subreddits")
    
    return report


def print_summary(report):
    """Print a human-readable summary of the report."""
    print("\n" + "=" * 60)
    print("FINAL REPORT SUMMARY")
    print("=" * 60)
    
    for sector_name, sector_data in report["sectors"].items():
        summary = sector_data.get("summary", {})
        print(f"\n[{sector_name}]")
        print(f"  Posts: {summary.get('total_posts', 0)}")
        print(f"  Companies: {len(sector_data.get('companies', {}))}")
        print(f"  Avg Score: {summary.get('avg_score', 0):.1f}")
        print(f"  Total Engagement: {summary.get('total_engagement', 0)}")
        
        # Top companies in sector
        companies = sector_data.get("companies", {})
        if companies:
            print(f"  Companies: {', '.join(list(companies.keys())[:5])}")
        
        # Top headlines
        top_posts = sector_data.get("top_posts", [])[:3]
        if top_posts:
            print("  Top Headlines:")
            for post in top_posts:
                title = post.get("title", "")[:60]
                score = post.get("metrics", {}).get("score", 0)
                print(f"    - [{score}] {title}...")


if __name__ == "__main__":
    report = generate_report()
    print_summary(report)

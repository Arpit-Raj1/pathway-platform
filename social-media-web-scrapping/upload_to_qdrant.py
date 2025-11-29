"""
Qdrant Upload Script (Lightweight - No ML Dependencies)
Uploads the final report data to a single Qdrant collection: vectortest1

Requirements:
- pip install qdrant-client
- Qdrant running at localhost:6333 (or set QDRANT_URL)
"""

import json
import os
import hashlib
from datetime import datetime
from typing import List, Dict, Any

from qdrant_client import QdrantClient
from qdrant_client.http import models
from qdrant_client.http.models import (
    Distance,
    VectorParams,
    PointStruct,
    Filter,
    FieldCondition,
    MatchValue,
)

# ============================================
# CONFIGURATION
# ============================================

QDRANT_URL = os.getenv("hhttps://09dcd496-eee3-4cac-82ec-59cdb3731ac2.us-east4-0.gcp.cloud.qdrant.io", "localhost")
QDRANT_PORT = "6333"
QDRANT_API_KEY = os.getenv("eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJhY2Nlc3MiOiJtIiwiZXhwIjoxNzY3MDA4NTEwfQ.50s0d7KlTBNHgQZsE9Q65iC82U8dZmUmjxoDKJrp-uw", None)# For Qdrant Cloud

FINAL_REPORT_FILE = os.getenv("FINAL_REPORT_FILE", "final_report.json")

COLLECTION_NAME = "vectortest1"
VECTOR_DIM = 256


# ============================================
# LIGHTWEIGHT EMBEDDING (Hash-based - No ML)
# ============================================

class LightweightEmbedder:
    """
    Fast, lightweight text embeddings using feature hashing.
    No ML models needed - pure Python.
    ~0.5ms per embedding vs 50-200ms for sentence-transformers.
    """
    
    def __init__(self, dim: int = 256):
        self.dim = dim
        self.stopwords = {
            'the', 'a', 'an', 'is', 'are', 'was', 'were', 'be', 'been',
            'being', 'have', 'has', 'had', 'do', 'does', 'did', 'will',
            'would', 'could', 'should', 'may', 'might', 'must', 'shall',
            'can', 'need', 'dare', 'ought', 'used', 'to', 'of', 'in',
            'for', 'on', 'with', 'at', 'by', 'from', 'as', 'into',
            'through', 'during', 'before', 'after', 'above', 'below',
            'between', 'under', 'again', 'further', 'then', 'once',
            'here', 'there', 'when', 'where', 'why', 'how', 'all',
            'each', 'few', 'more', 'most', 'other', 'some', 'such',
            'no', 'nor', 'not', 'only', 'own', 'same', 'so', 'than',
            'too', 'very', 'just', 'and', 'but', 'if', 'or', 'because',
            'until', 'while', 'this', 'that', 'these', 'those', 'it',
        }
    
    def _tokenize(self, text: str) -> List[str]:
        """Simple tokenization."""
        import re
        text = text.lower()
        tokens = re.findall(r'\b[a-z]{2,}\b', text)
        return [t for t in tokens if t not in self.stopwords]
    
    def _hash_token(self, token: str) -> int:
        """Hash a token to a bucket index."""
        h = hashlib.md5(token.encode()).hexdigest()
        return int(h, 16) % self.dim
    
    def embed(self, text: str) -> List[float]:
        """Generate a sparse-ish vector using feature hashing."""
        if not text:
            return [0.0] * self.dim
        
        tokens = self._tokenize(text)
        if not tokens:
            return [0.0] * self.dim
        
        # Feature hashing with TF weighting
        vector = [0.0] * self.dim
        token_counts = {}
        for token in tokens:
            token_counts[token] = token_counts.get(token, 0) + 1
        
        for token, count in token_counts.items():
            idx = self._hash_token(token)
            # Use sign from secondary hash to reduce collisions
            sign = 1 if int(hashlib.sha256(token.encode()).hexdigest(), 16) % 2 == 0 else -1
            vector[idx] += sign * (1 + count * 0.5)
        
        # L2 normalize
        magnitude = sum(v * v for v in vector) ** 0.5
        if magnitude > 0:
            vector = [v / magnitude for v in vector]
        
        return vector


# ============================================
# QDRANT CLIENT SETUP
# ============================================

def get_qdrant_client() -> QdrantClient:
    """Create Qdrant client."""
    if QDRANT_API_KEY:
        return QdrantClient(url=QDRANT_URL, api_key=QDRANT_API_KEY)
    else:
        return QdrantClient(host=QDRANT_URL, port=QDRANT_PORT)


def create_collection(client: QdrantClient):
    """Create single vectortest1 collection."""
    existing = {c.name for c in client.get_collections().collections}
    
    if COLLECTION_NAME in existing:
        print(f"[Qdrant] Collection '{COLLECTION_NAME}' exists, recreating...")
        client.delete_collection(COLLECTION_NAME)
    
    print(f"[Qdrant] Creating collection: {COLLECTION_NAME}")
    client.create_collection(
        collection_name=COLLECTION_NAME,
        vectors_config=VectorParams(
            size=VECTOR_DIM,
            distance=Distance.COSINE,
        ),
    )
    
    # Create payload indexes for filtering
    client.create_payload_index(COLLECTION_NAME, "type", models.PayloadSchemaType.KEYWORD)
    client.create_payload_index(COLLECTION_NAME, "sector", models.PayloadSchemaType.KEYWORD)
    client.create_payload_index(COLLECTION_NAME, "company_id", models.PayloadSchemaType.KEYWORD)
    client.create_payload_index(COLLECTION_NAME, "ticker", models.PayloadSchemaType.KEYWORD)
    client.create_payload_index(COLLECTION_NAME, "subreddit", models.PayloadSchemaType.KEYWORD)
    client.create_payload_index(COLLECTION_NAME, "score", models.PayloadSchemaType.INTEGER)
    
    print(f"[Qdrant] Collection '{COLLECTION_NAME}' created with indexes")


def generate_point_id(text: str) -> int:
    """Generate a unique integer ID from text."""
    h = hashlib.md5(text.encode()).hexdigest()
    return int(h[:16], 16)


# ============================================
# UPLOAD FUNCTION - ALL DATA TO SINGLE COLLECTION
# ============================================

def upload_all_data(
    client: QdrantClient,
    embedder: LightweightEmbedder,
    report: Dict[str, Any]
):
    """
    Upload all data to single 'vectortest1' collection.
    Each point has a 'type' field: 'sector', 'company', or 'post'
    """
    points = []
    
    # -----------------------------------------
    # 1. UPLOAD SECTORS
    # -----------------------------------------
    print("[Qdrant] Processing sectors...")
    for sector_name, sector_data in report.get("sectors", {}).items():
        summary = sector_data.get("summary", {})
        companies = list(sector_data.get("companies", {}).keys())
        company_names = [
            sector_data["companies"][c].get("name", c) 
            for c in companies[:10]
        ]
        headlines = [p.get("title", "") for p in sector_data.get("top_posts", [])[:5]]
        
        embed_text = f"{sector_name}. Companies: {', '.join(company_names)}. Headlines: {' '.join(headlines)}"
        vector = embedder.embed(embed_text)
        
        payload = {
            "type": "sector",
            "sector": sector_name,
            "total_posts": summary.get("total_posts", 0),
            "total_companies": len(companies),
            "avg_score": summary.get("avg_score", 0),
            "avg_upvote_ratio": summary.get("avg_upvote_ratio", 0),
            "total_engagement": summary.get("total_engagement", 0),
            "company_ids": companies[:50],
            "company_names": company_names,
            "top_headlines": headlines[:10],
            "uploaded_at": datetime.utcnow().isoformat(),
        }
        
        points.append(PointStruct(
            id=generate_point_id(f"sector_{sector_name}"),
            vector=vector,
            payload=payload,
        ))
    
    print(f"[Qdrant] Prepared {len(points)} sector points")
    
    # -----------------------------------------
    # 2. UPLOAD COMPANIES
    # -----------------------------------------
    print("[Qdrant] Processing companies...")
    company_count = 0
    for company_id, company_data in report.get("companies_by_id", {}).items():
        headlines = company_data.get("recent_headlines", [])[:10]
        subreddits = company_data.get("subreddits_mentioned", [])[:5]
        
        embed_text = (
            f"{company_data.get('name', company_id)}. "
            f"Ticker: {company_data.get('ticker', '')}. "
            f"Sector: {company_data.get('sector', '')}. "
            f"{company_data.get('description', '')}. "
            f"Headlines: {' '.join(headlines)}"
        )
        vector = embedder.embed(embed_text)
        
        metrics = company_data.get("metrics", {})
        
        payload = {
            "type": "company",
            "company_id": company_id,
            "name": company_data.get("name", company_id),
            "ticker": company_data.get("ticker", ""),
            "sector": company_data.get("sector", "Other"),
            "market": company_data.get("market", ""),
            "description": company_data.get("description", ""),
            "related_companies": company_data.get("related_companies", []),
            "post_count": metrics.get("post_count", 0),
            "avg_score": metrics.get("avg_score", 0),
            "avg_upvote_ratio": metrics.get("avg_upvote_ratio", 0),
            "total_engagement": metrics.get("total_engagement", 0),
            "subreddits_mentioned": subreddits,
            "recent_headlines": headlines,
            "post_links": company_data.get("post_links", [])[:10],
            "uploaded_at": datetime.utcnow().isoformat(),
        }
        
        points.append(PointStruct(
            id=generate_point_id(f"company_{company_id}"),
            vector=vector,
            payload=payload,
        ))
        company_count += 1
    
    print(f"[Qdrant] Prepared {company_count} company points")
    
    # -----------------------------------------
    # 3. UPLOAD POSTS
    # -----------------------------------------
    print("[Qdrant] Processing posts...")
    seen_permalinks = set()
    post_count = 0
    
    for sector_name, sector_data in report.get("sectors", {}).items():
        for post in sector_data.get("top_posts", []):
            permalink = post.get("permalink", "")
            if not permalink or permalink in seen_permalinks:
                continue
            seen_permalinks.add(permalink)
            
            title = post.get("title", "")
            metrics = post.get("metrics", {})
            primary_companies = post.get("primary_companies", [])
            affected_companies = post.get("affected_companies", [])
            
            embed_text = f"{title}. Sector: {sector_name}."
            vector = embedder.embed(embed_text)
            
            payload = {
                "type": "post",
                "title": title,
                "permalink": permalink,
                "full_url": f"https://reddit.com{permalink}",
                "subreddit": post.get("subreddit", ""),
                "sector": sector_name,
                "score": metrics.get("score", 0),
                "upvote_ratio": metrics.get("upvote_ratio", 0),
                "num_comments": metrics.get("num_comments", 0),
                "primary_company_ids": [c.get("id", "") for c in primary_companies],
                "primary_company_names": [c.get("name", "") for c in primary_companies],
                "affected_company_ids": [c.get("id", "") for c in affected_companies],
                "affected_company_names": [c.get("name", "") for c in affected_companies],
                "uploaded_at": datetime.utcnow().isoformat(),
            }
            
            points.append(PointStruct(
                id=generate_point_id(f"post_{permalink}"),
                vector=vector,
                payload=payload,
            ))
            post_count += 1
    
    print(f"[Qdrant] Prepared {post_count} post points")
    
    # -----------------------------------------
    # 4. BATCH UPLOAD ALL POINTS
    # -----------------------------------------
    print(f"\n[Qdrant] Uploading {len(points)} total points to '{COLLECTION_NAME}'...")
    
    batch_size = 100
    for i in range(0, len(points), batch_size):
        batch = points[i:i + batch_size]
        client.upsert(collection_name=COLLECTION_NAME, points=batch)
        print(f"[Qdrant] Uploaded batch {i // batch_size + 1}/{(len(points) - 1) // batch_size + 1}")
    
    print(f"[Qdrant] Upload complete: {len(points)} points")


# ============================================
# SEARCH FUNCTIONS
# ============================================

def search(
    client: QdrantClient,
    embedder: LightweightEmbedder,
    query: str,
    type_filter: str = None,
    sector_filter: str = None,
    limit: int = 10
) -> List[Dict]:
    """
    Search vectortest1 collection.
    
    Args:
        query: Search text
        type_filter: 'sector', 'company', or 'post'
        sector_filter: Filter by sector name
        limit: Max results
    """
    vector = embedder.embed(query)
    
    must_conditions = []
    if type_filter:
        must_conditions.append(
            FieldCondition(key="type", match=MatchValue(value=type_filter))
        )
    if sector_filter:
        must_conditions.append(
            FieldCondition(key="sector", match=MatchValue(value=sector_filter))
        )
    
    filter_obj = Filter(must=must_conditions) if must_conditions else None
    
    results = client.search(
        collection_name=COLLECTION_NAME,
        query_vector=vector,
        query_filter=filter_obj,
        limit=limit,
    )
    
    return [{"similarity": r.score, **r.payload} for r in results]


def get_by_sector(client: QdrantClient, sector: str, limit: int = 100) -> Dict[str, List]:
    """Get all items in a sector, grouped by type."""
    results = client.scroll(
        collection_name=COLLECTION_NAME,
        scroll_filter=Filter(
            must=[FieldCondition(key="sector", match=MatchValue(value=sector))]
        ),
        limit=limit,
    )
    
    grouped = {"sector": [], "companies": [], "posts": []}
    for point in results[0]:
        item_type = point.payload.get("type", "")
        if item_type == "sector":
            grouped["sector"].append(point.payload)
        elif item_type == "company":
            grouped["companies"].append(point.payload)
        elif item_type == "post":
            grouped["posts"].append(point.payload)
    
    return grouped


def get_company_details(client: QdrantClient, company_id: str) -> Dict:
    """Get company and all its posts."""
    results = client.scroll(
        collection_name=COLLECTION_NAME,
        scroll_filter=Filter(
            should=[
                FieldCondition(key="company_id", match=MatchValue(value=company_id)),
                FieldCondition(key="primary_company_ids", match=MatchValue(value=company_id)),
            ]
        ),
        limit=100,
    )
    
    company_info = None
    posts = []
    
    for point in results[0]:
        if point.payload.get("type") == "company":
            company_info = point.payload
        elif point.payload.get("type") == "post":
            posts.append(point.payload)
    
    return {"company": company_info, "posts": posts}


# ============================================
# MAIN
# ============================================

def main():
    """Main upload function."""
    print("=" * 50)
    print("QDRANT UPLOAD - vectortest1")
    print("=" * 50)
    
    # Load final report
    if not os.path.exists(FINAL_REPORT_FILE):
        print(f"[Error] Report file not found: {FINAL_REPORT_FILE}")
        print("[Error] Run generate_final_report.py first")
        return
    
    with open(FINAL_REPORT_FILE, "r") as f:
        report = json.load(f)
    
    sectors_count = len(report.get("sectors", {}))
    companies_count = len(report.get("companies_by_id", {}))
    print(f"[Qdrant] Loaded report: {sectors_count} sectors, {companies_count} companies")
    
    # Initialize lightweight embedder (no ML)
    print("[Qdrant] Using lightweight hash-based embeddings (no ML)")
    embedder = LightweightEmbedder(dim=VECTOR_DIM)
    
    # Connect to Qdrant
    print(f"[Qdrant] Connecting to {QDRANT_URL}:{QDRANT_PORT}...")
    client = get_qdrant_client()
    
    # Create collection
    create_collection(client)
    
    # Upload all data
    upload_all_data(client, embedder, report)
    
    # Summary
    print("\n" + "=" * 50)
    print("UPLOAD COMPLETE")
    print("=" * 50)
    print(f"Collection: {COLLECTION_NAME}")
    print(f"Vector dimensions: {VECTOR_DIM}")
    print(f"Embedding method: Hash-based (no ML dependencies)")
    
    # Example searches
    print("\n[Example Searches]")
    
    # Search all
    print("\n1. Search 'technology earnings':")
    results = search(client, embedder, "technology earnings", limit=3)
    for r in results:
        print(f"   [{r['type']}] {r.get('name') or r.get('title') or r.get('sector', '')[:50]} (sim: {r['similarity']:.3f})")
    
    # Search companies only
    print("\n2. Search companies 'cloud computing':")
    results = search(client, embedder, "cloud computing", type_filter="company", limit=3)
    for r in results:
        print(f"   {r.get('name', '')} ({r.get('ticker', '')}) - {r.get('sector', '')} (sim: {r['similarity']:.3f})")
    
    # Search posts only
    print("\n3. Search posts 'stock price':")
    results = search(client, embedder, "stock price", type_filter="post", limit=3)
    for r in results:
        print(f"   {r.get('title', '')[:60]}... (sim: {r['similarity']:.3f})")


if __name__ == "__main__":
    main()

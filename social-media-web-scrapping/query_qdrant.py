"""
Qdrant Query Utility: Search and retrieve data from the social media analytics vector DB
Supports semantic search, filtering by type/sector/company, and structured queries
"""

import os
import json
import hashlib
import argparse
from typing import List, Dict, Any, Optional

from qdrant_client import QdrantClient
from qdrant_client.http.models import (
    Filter,
    FieldCondition,
    MatchValue,
    MatchAny,
    Range,
)

# ============================================
# CONFIGURATION
# ============================================

QDRANT_HOST = os.getenv("QDRANT_HOST", "localhost")
QDRANT_PORT = int(os.getenv("QDRANT_PORT", "6333"))
QDRANT_API_KEY = os.getenv("QDRANT_API_KEY", None)
QDRANT_URL = os.getenv("QDRANT_URL", None)

COLLECTION_NAME = os.getenv("QDRANT_COLLECTION", "social_media_analytics")
VECTOR_DIM = 256


# ============================================
# LIGHTWEIGHT EMBEDDER (Same as pipeline)
# ============================================


class LightweightEmbedder:
    """Hash-based embeddings for query vectors."""

    def __init__(self, dim: int = 256):
        self.dim = dim
        self.stopwords = {
            "the",
            "a",
            "an",
            "is",
            "are",
            "was",
            "were",
            "be",
            "been",
            "being",
            "have",
            "has",
            "had",
            "do",
            "does",
            "did",
            "will",
            "would",
            "could",
            "should",
            "may",
            "might",
            "must",
            "shall",
            "can",
            "need",
            "dare",
            "ought",
            "used",
            "to",
            "of",
            "in",
            "for",
            "on",
            "with",
            "at",
            "by",
            "from",
            "as",
            "into",
            "through",
            "during",
            "before",
            "after",
            "above",
            "below",
            "between",
            "under",
            "again",
            "further",
            "then",
            "once",
            "here",
            "there",
            "when",
            "where",
            "why",
            "how",
            "all",
            "each",
            "few",
            "more",
            "most",
            "other",
            "some",
            "such",
            "no",
            "nor",
            "not",
            "only",
            "own",
            "same",
            "so",
            "than",
            "too",
            "very",
            "just",
            "and",
            "but",
            "if",
            "or",
            "because",
            "until",
            "while",
            "this",
            "that",
            "these",
            "those",
            "it",
        }

    def _tokenize(self, text: str) -> List[str]:
        import re

        text = text.lower()
        tokens = re.findall(r"\b[a-z]{2,}\b", text)
        return [t for t in tokens if t not in self.stopwords]

    def _hash_token(self, token: str) -> int:
        h = hashlib.md5(token.encode()).hexdigest()
        return int(h, 16) % self.dim

    def embed(self, text: str) -> List[float]:
        if not text:
            return [0.0] * self.dim

        tokens = self._tokenize(text)
        if not tokens:
            return [0.0] * self.dim

        vector = [0.0] * self.dim
        token_counts = {}
        for token in tokens:
            token_counts[token] = token_counts.get(token, 0) + 1

        for token, count in token_counts.items():
            idx = self._hash_token(token)
            sign = (
                1
                if int(hashlib.sha256(token.encode()).hexdigest(), 16) % 2 == 0
                else -1
            )
            vector[idx] += sign * (1 + count * 0.5)

        magnitude = sum(v * v for v in vector) ** 0.5
        if magnitude > 0:
            vector = [v / magnitude for v in vector]

        return vector


# ============================================
# QDRANT QUERY CLIENT
# ============================================


class QdrantQueryClient:
    """Client for querying the social media analytics Qdrant collection."""

    def __init__(self):
        self.embedder = LightweightEmbedder(dim=VECTOR_DIM)
        self.client = self._connect()

    def _connect(self) -> QdrantClient:
        """Connect to Qdrant."""
        if QDRANT_URL:
            print(f"[Qdrant] Connecting to cloud: {QDRANT_URL}")
            return QdrantClient(url=QDRANT_URL, api_key=QDRANT_API_KEY)
        else:
            print(f"[Qdrant] Connecting to local: {QDRANT_HOST}:{QDRANT_PORT}")
            return QdrantClient(host=QDRANT_HOST, port=QDRANT_PORT)

    def get_collection_info(self) -> Dict[str, Any]:
        """Get collection statistics."""
        try:
            info = self.client.get_collection(COLLECTION_NAME)
            return {
                "name": COLLECTION_NAME,
                "points_count": info.points_count,
                "vectors_count": info.vectors_count,
                "status": info.status.name,
                "vector_size": info.config.params.vectors.size,
                "distance": info.config.params.vectors.distance.name,
            }
        except Exception as e:
            return {"error": str(e)}

    # ----------------------------------------
    # SEMANTIC SEARCH
    # ----------------------------------------

    def search(
        self,
        query: str,
        type_filter: Optional[str] = None,
        sector_filter: Optional[str] = None,
        company_filter: Optional[str] = None,
        min_score: Optional[int] = None,
        limit: int = 10,
    ) -> List[Dict[str, Any]]:
        """
        Semantic search across all data types.

        Args:
            query: Natural language search query
            type_filter: Filter by 'sector', 'company', or 'post'
            sector_filter: Filter by sector name
            company_filter: Filter by company_id
            min_score: Minimum engagement score (for posts)
            limit: Maximum results to return

        Returns:
            List of matching results with similarity scores
        """
        vector = self.embedder.embed(query)
        filter_conditions = []

        if type_filter:
            filter_conditions.append(
                FieldCondition(key="type", match=MatchValue(value=type_filter))
            )
        if sector_filter:
            filter_conditions.append(
                FieldCondition(key="sector", match=MatchValue(value=sector_filter))
            )
        if company_filter:
            filter_conditions.append(
                FieldCondition(key="company_id", match=MatchValue(value=company_filter))
            )
        if min_score is not None:
            filter_conditions.append(
                FieldCondition(key="score", range=Range(gte=min_score))
            )

        query_filter = Filter(must=filter_conditions) if filter_conditions else None

        results = self.client.query_points(
            collection_name=COLLECTION_NAME,
            query=vector,
            query_filter=query_filter,
            limit=limit,
        ).points

        return [
            {"similarity": round(r.score, 4), "id": r.id, **r.payload} for r in results
        ]

    # ----------------------------------------
    # TYPE-SPECIFIC QUERIES
    # ----------------------------------------

    def search_sectors(
        self,
        query: str,
        limit: int = 5,
    ) -> List[Dict[str, Any]]:
        """Search for sectors matching the query."""
        return self.search(query, type_filter="sector", limit=limit)

    def search_companies(
        self,
        query: str,
        sector: Optional[str] = None,
        limit: int = 10,
    ) -> List[Dict[str, Any]]:
        """Search for companies matching the query."""
        return self.search(
            query, type_filter="company", sector_filter=sector, limit=limit
        )

    def search_posts(
        self,
        query: str,
        sector: Optional[str] = None,
        min_score: Optional[int] = None,
        limit: int = 20,
    ) -> List[Dict[str, Any]]:
        """Search for posts matching the query."""
        return self.search(
            query,
            type_filter="post",
            sector_filter=sector,
            min_score=min_score,
            limit=limit,
        )

    # ----------------------------------------
    # STRUCTURED QUERIES (No vector search)
    # ----------------------------------------

    def get_all_sectors(self) -> List[Dict[str, Any]]:
        """Get all sector summaries."""
        results, _ = self.client.scroll(
            collection_name=COLLECTION_NAME,
            scroll_filter=Filter(
                must=[FieldCondition(key="type", match=MatchValue(value="sector"))]
            ),
            limit=100,
        )
        return [r.payload for r in results]

    def get_sector_details(self, sector_name: str) -> Dict[str, Any]:
        """Get detailed information about a specific sector."""
        # Get sector summary
        sector_results, _ = self.client.scroll(
            collection_name=COLLECTION_NAME,
            scroll_filter=Filter(
                must=[
                    FieldCondition(key="type", match=MatchValue(value="sector")),
                    FieldCondition(key="sector", match=MatchValue(value=sector_name)),
                ]
            ),
            limit=1,
        )

        # Get companies in sector
        company_results, _ = self.client.scroll(
            collection_name=COLLECTION_NAME,
            scroll_filter=Filter(
                must=[
                    FieldCondition(key="type", match=MatchValue(value="company")),
                    FieldCondition(key="sector", match=MatchValue(value=sector_name)),
                ]
            ),
            limit=100,
        )

        # Get top posts in sector
        post_results, _ = self.client.scroll(
            collection_name=COLLECTION_NAME,
            scroll_filter=Filter(
                must=[
                    FieldCondition(key="type", match=MatchValue(value="post")),
                    FieldCondition(key="sector", match=MatchValue(value=sector_name)),
                ]
            ),
            limit=50,
        )

        return {
            "sector": sector_results[0].payload if sector_results else None,
            "companies": [r.payload for r in company_results],
            "top_posts": sorted(
                [r.payload for r in post_results],
                key=lambda x: x.get("total_engagement", 0),
                reverse=True,
            )[:20],
        }

    def get_company_details(self, company_id: str) -> Dict[str, Any]:
        """Get detailed information about a specific company."""
        # Get company info
        company_results, _ = self.client.scroll(
            collection_name=COLLECTION_NAME,
            scroll_filter=Filter(
                must=[
                    FieldCondition(key="type", match=MatchValue(value="company")),
                    FieldCondition(
                        key="company_id", match=MatchValue(value=company_id)
                    ),
                ]
            ),
            limit=1,
        )

        # Get posts mentioning this company
        post_results, _ = self.client.scroll(
            collection_name=COLLECTION_NAME,
            scroll_filter=Filter(
                must=[FieldCondition(key="type", match=MatchValue(value="post"))],
                should=[
                    FieldCondition(
                        key="primary_company_ids", match=MatchAny(any=[company_id])
                    ),
                    FieldCondition(
                        key="related_company_ids", match=MatchAny(any=[company_id])
                    ),
                ],
            ),
            limit=50,
        )

        return {
            "company": company_results[0].payload if company_results else None,
            "posts": sorted(
                [r.payload for r in post_results],
                key=lambda x: x.get("total_engagement", 0),
                reverse=True,
            ),
        }

    def get_top_posts(
        self,
        sector: Optional[str] = None,
        limit: int = 20,
    ) -> List[Dict[str, Any]]:
        """Get top posts by engagement, optionally filtered by sector."""
        filter_conditions = [FieldCondition(key="type", match=MatchValue(value="post"))]
        if sector:
            filter_conditions.append(
                FieldCondition(key="sector", match=MatchValue(value=sector))
            )

        results, _ = self.client.scroll(
            collection_name=COLLECTION_NAME,
            scroll_filter=Filter(must=filter_conditions),
            limit=200,  # Get more to sort
        )

        posts = [r.payload for r in results]
        posts.sort(key=lambda x: x.get("total_engagement", 0), reverse=True)
        return posts[:limit]

    def get_posts_by_subreddit(
        self,
        subreddit: str,
        limit: int = 20,
    ) -> List[Dict[str, Any]]:
        """Get posts from a specific subreddit."""
        # Normalize subreddit name
        if not subreddit.startswith("r/"):
            subreddit = f"r/{subreddit}"

        results, _ = self.client.scroll(
            collection_name=COLLECTION_NAME,
            scroll_filter=Filter(
                must=[
                    FieldCondition(key="type", match=MatchValue(value="post")),
                    FieldCondition(key="subreddit", match=MatchValue(value=subreddit)),
                ]
            ),
            limit=limit,
        )

        return sorted(
            [r.payload for r in results],
            key=lambda x: x.get("total_engagement", 0),
            reverse=True,
        )

    # ----------------------------------------
    # UTILITY METHODS
    # ----------------------------------------

    def count_by_type(self) -> Dict[str, int]:
        """Count points by type."""
        counts = {}
        for item_type in ["sector", "company", "post"]:
            results, _ = self.client.scroll(
                collection_name=COLLECTION_NAME,
                scroll_filter=Filter(
                    must=[FieldCondition(key="type", match=MatchValue(value=item_type))]
                ),
                limit=1,
                with_payload=False,
                with_vectors=False,
            )
            # Use count endpoint for accurate count
            count = self.client.count(
                collection_name=COLLECTION_NAME,
                count_filter=Filter(
                    must=[FieldCondition(key="type", match=MatchValue(value=item_type))]
                ),
            )
            counts[item_type] = count.count
        return counts


# ============================================
# CLI INTERFACE
# ============================================


def print_results(results: List[Dict], title: str = "Results"):
    """Pretty print search results."""
    print(f"\n{'='*60}")
    print(f" {title}")
    print(f"{'='*60}")

    if not results:
        print("  No results found.")
        return

    for i, r in enumerate(results, 1):
        item_type = r.get("type", "unknown")
        similarity = r.get("similarity", "N/A")

        print(f"\n[{i}] Type: {item_type} | Similarity: {similarity}")

        if item_type == "sector":
            print(f"    Sector: {r.get('sector', 'N/A')}")
            print(
                f"    Posts: {r.get('total_posts', 0)} | Companies: {r.get('total_companies', 0)}"
            )
            print(f"    Engagement: {r.get('total_engagement', 0)}")
            if r.get("top_headlines"):
                print(f"    Headlines: {r.get('top_headlines', [])[:3]}")

        elif item_type == "company":
            print(f"    Company: {r.get('name', 'N/A')} ({r.get('ticker', 'N/A')})")
            print(f"    Sector: {r.get('sector', 'N/A')}")
            print(
                f"    Posts: {r.get('post_count', 0)} | Avg Score: {r.get('avg_score', 0)}"
            )
            if r.get("description"):
                print(f"    Description: {r.get('description', '')[:100]}...")

        elif item_type == "post":
            print(f"    Title: {r.get('title', 'N/A')[:80]}...")
            print(
                f"    Subreddit: {r.get('subreddit', 'N/A')} | Sector: {r.get('sector', 'N/A')}"
            )
            print(
                f"    Score: {r.get('score', 0)} | Comments: {r.get('num_comments', 0)}"
            )
            print(f"    URL: {r.get('url', 'N/A')}")

    print(f"\n{'='*60}\n")


def main():
    parser = argparse.ArgumentParser(description="Query Qdrant Social Media Analytics")
    subparsers = parser.add_subparsers(dest="command", help="Available commands")

    # Search command
    search_parser = subparsers.add_parser("search", help="Semantic search")
    search_parser.add_argument("query", help="Search query")
    search_parser.add_argument(
        "--type", choices=["sector", "company", "post"], help="Filter by type"
    )
    search_parser.add_argument("--sector", help="Filter by sector")
    search_parser.add_argument("--limit", type=int, default=10, help="Max results")

    # Sectors command
    subparsers.add_parser("sectors", help="List all sectors")

    # Sector details command
    sector_parser = subparsers.add_parser("sector", help="Get sector details")
    sector_parser.add_argument("name", help="Sector name")

    # Company details command
    company_parser = subparsers.add_parser("company", help="Get company details")
    company_parser.add_argument("id", help="Company ID")

    # Top posts command
    top_parser = subparsers.add_parser("top", help="Get top posts")
    top_parser.add_argument("--sector", help="Filter by sector")
    top_parser.add_argument("--limit", type=int, default=10, help="Max results")

    # Stats command
    subparsers.add_parser("stats", help="Collection statistics")

    args = parser.parse_args()

    client = QdrantQueryClient()

    if args.command == "search":
        results = client.search(
            query=args.query,
            type_filter=args.type,
            sector_filter=args.sector,
            limit=args.limit,
        )
        print_results(results, f"Search: '{args.query}'")

    elif args.command == "sectors":
        results = client.get_all_sectors()
        print_results(results, "All Sectors")

    elif args.command == "sector":
        data = client.get_sector_details(args.name)
        if data["sector"]:
            print_results([data["sector"]], f"Sector: {args.name}")
            print_results(data["companies"][:5], f"Top Companies in {args.name}")
            print_results(data["top_posts"][:5], f"Top Posts in {args.name}")
        else:
            print(f"Sector '{args.name}' not found.")

    elif args.command == "company":
        data = client.get_company_details(args.id)
        if data["company"]:
            print_results([data["company"]], f"Company: {args.id}")
            print_results(data["posts"][:10], f"Posts mentioning {args.id}")
        else:
            print(f"Company '{args.id}' not found.")

    elif args.command == "top":
        results = client.get_top_posts(sector=args.sector, limit=args.limit)
        title = f"Top Posts" + (f" in {args.sector}" if args.sector else "")
        print_results(results, title)

    elif args.command == "stats":
        info = client.get_collection_info()
        counts = client.count_by_type()
        print("\n" + "=" * 60)
        print(" Collection Statistics")
        print("=" * 60)
        print(f"  Collection: {info.get('name', 'N/A')}")
        print(f"  Status: {info.get('status', 'N/A')}")
        print(f"  Total Points: {info.get('points_count', 0)}")
        print(f"  Vector Size: {info.get('vector_size', 0)}")
        print(f"  Distance Metric: {info.get('distance', 'N/A')}")
        print(f"\n  Points by Type:")
        print(f"    Sectors: {counts.get('sector', 0)}")
        print(f"    Companies: {counts.get('company', 0)}")
        print(f"    Posts: {counts.get('post', 0)}")
        print("=" * 60 + "\n")

    else:
        parser.print_help()


if __name__ == "__main__":
    main()

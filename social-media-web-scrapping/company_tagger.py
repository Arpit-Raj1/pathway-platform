"""
Company Tagger - Categorizes news articles by company mentions and sector relevance.

Uses a hybrid approach:
1. Exact matching on company names and aliases
2. Semantic/BERT-based similarity using sentence-transformers for related company discovery
3. Sector-based similarity for related company discovery
4. Generates filterable tags for vector store queries
"""

import json
import re
from typing import List, Dict, Set, Tuple, Optional
from dataclasses import dataclass, field
import logging
import numpy as np
from sentence_transformers import SentenceTransformer

logger = logging.getLogger(__name__)


@dataclass
class CompanyMatch:
    """Represents a matched company in text"""
    company_id: str
    company_name: str
    ticker: str
    sector: str
    market: str
    match_type: str  # 'exact', 'alias', 'semantic', 'sector_related'
    confidence: float  # 0.0 to 1.0
    matched_text: str  # The text that triggered the match


@dataclass 
class CompanyData:
    """Company information from companies_data.json"""
    id: str
    name: str
    ticker: str
    sector: str
    market: str
    description: str
    aliases: List[str]
    related_companies: List[str]
    
    # Pre-computed for faster matching
    all_searchable_terms: Set[str] = field(default_factory=set)
    
    def __post_init__(self):
        # Build searchable terms set (lowercase for case-insensitive matching)
        self.all_searchable_terms = {term.lower() for term in self.aliases}
        self.all_searchable_terms.add(self.name.lower())
        self.all_searchable_terms.add(self.ticker.lower())


class CompanyTagger:
    """
    Tags news articles with company mentions and sector relevance.
    Uses cosine similarity with sentence-transformers/all-MiniLM-L6-v2 for semantic matching.
    
    Usage:
        tagger = CompanyTagger('companies_data.json')
        matches = tagger.tag_article(title, content)
    """
    
    def __init__(
        self, 
        companies_file: str = 'companies_data.json',
        min_term_length: int = 3,
        embedding_model: str = 'sentence-transformers/all-MiniLM-L6-v2',
        semantic_threshold: float = 0.45,
        semantic_top_k: int = 5,
    ):
        self.min_term_length = min_term_length
        self.embedding_model_name = embedding_model
        self.semantic_threshold = semantic_threshold
        self.semantic_top_k = semantic_top_k
        self.companies: Dict[str, CompanyData] = {}
        self.sector_to_companies: Dict[str, List[str]] = {}
        self.alias_to_company: Dict[str, str] = {}  # lowercase alias -> company_id
        self.company_index: Dict[str, int] = {}
        self.company_embedding_ids: List[str] = []
        self.company_embedding_matrix: Optional[np.ndarray] = None
        self.sector_embeddings: Dict[str, np.ndarray] = {}
        self._embedder: Optional[SentenceTransformer] = None
        
        self._load_companies(companies_file)
        self._build_indices()
        self._build_company_embeddings()
    
    def _load_companies(self, filepath: str):
        """Load companies from JSON file"""
        try:
            with open(filepath, 'r') as f:
                data = json.load(f)
            
            for company_data in data.get('companies', []):
                company = CompanyData(
                    id=company_data['id'],
                    name=company_data['name'],
                    ticker=company_data['ticker'],
                    sector=company_data['sector'],
                    market=company_data['market'],
                    description=company_data.get('description', ''),
                    aliases=company_data.get('aliases', []),
                    related_companies=company_data.get('related_companies', [])
                )
                self.companies[company.id] = company
            
            logger.info(f"Loaded {len(self.companies)} companies from {filepath}")
        except Exception as e:
            logger.error(f"Error loading companies: {e}")
            raise
    
    def _build_indices(self):
        """Build lookup indices for fast matching"""
        for company_id, company in self.companies.items():
            # Sector index
            if company.sector not in self.sector_to_companies:
                self.sector_to_companies[company.sector] = []
            self.sector_to_companies[company.sector].append(company_id)
            
            # Alias index (all searchable terms)
            for term in company.all_searchable_terms:
                if len(term) >= self.min_term_length:
                    self.alias_to_company[term] = company_id
        
        logger.info(
            "Built indices: %s sectors, %s aliases",
            len(self.sector_to_companies),
            len(self.alias_to_company),
        )

    def _load_embedder(self) -> SentenceTransformer:
        """Lazy load the sentence transformer model"""
        if self._embedder is None:
            logger.info("Loading company tagging embedder: %s", self.embedding_model_name)
            self._embedder = SentenceTransformer(self.embedding_model_name)
        return self._embedder

    def _company_to_text(self, company: CompanyData) -> str:
        """Convert company data to text for embedding"""
        alias_text = " ".join(company.aliases)
        return f"{company.name} ({company.ticker}) sector {company.sector}. {company.description} {alias_text}".strip()

    def _build_company_embeddings(self):
        """Pre-compute embeddings for every company for semantic retrieval using cosine similarity."""
        embedder = self._load_embedder()
        embeddings = []
        self.company_embedding_ids = []
        self.company_index = {}
        for company_id, company in self.companies.items():
            text = self._company_to_text(company)
            # normalize_embeddings=True enables cosine similarity via dot product
            vector = embedder.encode(text, normalize_embeddings=True)
            embeddings.append(vector)
            self.company_embedding_ids.append(company_id)
            self.company_index[company_id] = len(self.company_embedding_ids) - 1
        if embeddings:
            self.company_embedding_matrix = np.vstack(embeddings)
            self._build_sector_embeddings()
            logger.info(
                "Prepared semantic embeddings for %s companies (dim=%s)",
                len(self.company_embedding_ids),
                self.company_embedding_matrix.shape[1],
            )
        else:
            self.company_embedding_matrix = None
            logger.warning("No company embeddings were generated")

    def _build_sector_embeddings(self):
        """Build sector embeddings as mean of company embeddings"""
        self.sector_embeddings = {}
        if self.company_embedding_matrix is None:
            return
        for sector, company_ids in self.sector_to_companies.items():
            indices = [self.company_index[cid] for cid in company_ids if cid in self.company_index]
            if not indices:
                continue
            sector_vec = np.mean(self.company_embedding_matrix[indices], axis=0)
            norm = np.linalg.norm(sector_vec)
            if norm == 0:
                continue
            self.sector_embeddings[sector] = sector_vec / norm

    def _encode_text(self, text: str):
        """Encode a single text to a normalized embedding vector for cosine similarity."""
        if not text or not text.strip():
            return None
        embedder = self._load_embedder()
        vector = embedder.encode(text.strip(), normalize_embeddings=True)
        return np.asarray(vector)

    def _encode_texts_batch(self, texts: List[str]) -> List:
        """Batch encode multiple texts at once for efficiency."""
        if not texts:
            return []
        
        # Track which indices have valid text
        valid_pairs: List[Tuple[int, str]] = []
        for idx, text in enumerate(texts):
            if text and text.strip():
                valid_pairs.append((idx, text.strip()))
        
        results: List = [None] * len(texts)
        
        if not valid_pairs:
            return results
        
        embedder = self._load_embedder()
        valid_texts = [t for _, t in valid_pairs]
        
        # Batch encode all valid texts at once with normalized embeddings for cosine similarity
        vectors = embedder.encode(valid_texts, normalize_embeddings=True, batch_size=64)
        
        for i, (orig_idx, _) in enumerate(valid_pairs):
            results[orig_idx] = np.asarray(vectors[i])
        
        return results

    def _find_semantic_matches(
        self,
        text: str,
        exclude_ids: Set[str],
    ) -> List[CompanyMatch]:
        """Use BERT embeddings with cosine similarity to find the closest companies semantically."""
        if self.company_embedding_matrix is None:
            return []
        vector = self._encode_text(text)
        if vector is None:
            return []
        # Cosine similarity via dot product (vectors are normalized)
        similarities = self.company_embedding_matrix @ vector
        top_k = min(self.semantic_top_k, len(similarities))
        if top_k <= 0:
            return []
        top_indices = np.argpartition(-similarities, top_k - 1)[:top_k]
        sorted_indices = sorted(top_indices, key=lambda idx: similarities[idx], reverse=True)
        matches: List[CompanyMatch] = []
        for idx in sorted_indices:
            similarity = float(similarities[idx])
            if similarity < self.semantic_threshold:
                continue
            company_id = self.company_embedding_ids[idx]
            if company_id in exclude_ids:
                continue
            company = self.companies[company_id]
            # Cosine similarity is already in [-1, 1], convert to [0, 1] for confidence
            confidence = (min(max(similarity, -1.0), 1.0) + 1.0) / 2.0
            matches.append(
                CompanyMatch(
                    company_id=company_id,
                    company_name=company.name,
                    ticker=company.ticker,
                    sector=company.sector,
                    market=company.market,
                    match_type='semantic',
                    confidence=confidence,
                    matched_text='semantic_similarity',
                )
            )
        return matches

    def _find_semantic_matches_with_vector(
        self,
        vector,  # Pre-computed embedding vector
        exclude_ids: Set[str],
    ) -> List[CompanyMatch]:
        """Find semantic matches using a pre-computed vector with cosine similarity."""
        if self.company_embedding_matrix is None or vector is None:
            return []
        
        # Cosine similarity via dot product (vectors are normalized)
        similarities = self.company_embedding_matrix @ vector
        top_k = min(self.semantic_top_k, len(similarities))
        if top_k <= 0:
            return []
        
        top_indices = np.argpartition(-similarities, top_k - 1)[:top_k]
        sorted_indices = sorted(top_indices, key=lambda idx: similarities[idx], reverse=True)
        
        matches: List[CompanyMatch] = []
        for idx in sorted_indices:
            similarity = float(similarities[idx])
            if similarity < self.semantic_threshold:
                continue
            company_id = self.company_embedding_ids[idx]
            if company_id in exclude_ids:
                continue
            company = self.companies[company_id]
            confidence = (min(max(similarity, -1.0), 1.0) + 1.0) / 2.0
            matches.append(
                CompanyMatch(
                    company_id=company_id,
                    company_name=company.name,
                    ticker=company.ticker,
                    sector=company.sector,
                    market=company.market,
                    match_type='semantic',
                    confidence=confidence,
                    matched_text='semantic_similarity',
                )
            )
        return matches
    
    def _find_exact_matches(self, text: str) -> List[CompanyMatch]:
        """Find exact matches of company names/aliases in text"""
        matches = []
        text_lower = text.lower()
        
        for alias, company_id in self.alias_to_company.items():
            # Use word boundary matching to avoid partial matches
            pattern = r'\b' + re.escape(alias) + r'\b'
            if re.search(pattern, text_lower):
                company = self.companies[company_id]
                match_type = 'exact' if alias == company.name.lower() else 'alias'
                
                matches.append(CompanyMatch(
                    company_id=company_id,
                    company_name=company.name,
                    ticker=company.ticker,
                    sector=company.sector,
                    market=company.market,
                    match_type=match_type,
                    confidence=1.0,
                    matched_text=alias
                ))
        
        return matches

    def _find_sector_related(
        self, 
        matched_sectors: Set[str],
        exclude_ids: Set[str]
    ) -> List[CompanyMatch]:
        """Find related companies based on sector"""
        matches = []
        
        for sector in matched_sectors:
            if sector in self.sector_to_companies:
                for company_id in self.sector_to_companies[sector]:
                    if company_id not in exclude_ids:
                        company = self.companies[company_id]
                        matches.append(CompanyMatch(
                            company_id=company_id,
                            company_name=company.name,
                            ticker=company.ticker,
                            sector=company.sector,
                            market=company.market,
                            match_type='sector_related',
                            confidence=0.5,  # Lower confidence for sector-based
                            matched_text=f"sector:{sector}"
                        ))
        
        return matches
    
    def tag_article(
        self, 
        title: str, 
        content: str,
        include_sector_related: bool = True,
        include_semantic: bool = True
    ) -> Dict:
        """
        Tag an article with company mentions.
        
        Args:
            title: Article title
            content: Article content
            include_sector_related: Include companies from same sector
            include_semantic: Include semantic/BERT-based matches using cosine similarity
            
        Returns:
            Dict with company tags and metadata
        """
        full_text = f"{title} {content}"
        all_matches: List[CompanyMatch] = []
        matched_ids: Set[str] = set()
        matched_sectors: Set[str] = set()
        
        # 1. Exact matches (highest priority)
        exact_matches = self._find_exact_matches(full_text)
        for match in exact_matches:
            if match.company_id not in matched_ids:
                all_matches.append(match)
                matched_ids.add(match.company_id)
                matched_sectors.add(match.sector)
        
        # 2. Semantic/BERT matches using cosine similarity
        if include_semantic:
            semantic_matches = self._find_semantic_matches(full_text, matched_ids)
            for match in semantic_matches:
                if match.company_id not in matched_ids:
                    all_matches.append(match)
                    matched_ids.add(match.company_id)
                    matched_sectors.add(match.sector)
        
        # 3. Sector-related companies
        if include_sector_related and matched_sectors:
            sector_matches = self._find_sector_related(matched_sectors, matched_ids)
            all_matches.extend(sector_matches)
        
        # Build result
        return self._build_result(all_matches)

    def tag_articles_batch(
        self,
        articles: List[Tuple[str, str]],  # List of (title, content) pairs
        include_sector_related: bool = True,
        include_semantic: bool = True,
    ) -> List[Dict]:
        """
        Batch tag multiple articles at once for efficiency.
        Uses batch encoding for semantic matching with cosine similarity.
        
        Args:
            articles: List of (title, content) tuples
            include_sector_related: Include companies from same sector
            include_semantic: Include semantic matches using embeddings
            
        Returns:
            List of tag dictionaries, one per article
        """
        if not articles:
            return []
        
        batch_size = len(articles)
        logger.debug(f"Batch tagging {batch_size} articles")
        
        # Prepare full texts for all articles
        full_texts = [f"{title or ''} {content or ''}" for title, content in articles]
        
        # Batch encode all texts at once for semantic matching
        if include_semantic and self.company_embedding_matrix is not None:
            text_vectors = self._encode_texts_batch(full_texts)
        else:
            text_vectors = [None] * batch_size
        
        results = []
        for idx, (title, content) in enumerate(articles):
            full_text = full_texts[idx]
            all_matches: List[CompanyMatch] = []
            matched_ids: Set[str] = set()
            matched_sectors: Set[str] = set()
            
            # 1. Exact matches (highest priority)
            exact_matches = self._find_exact_matches(full_text)
            for match in exact_matches:
                if match.company_id not in matched_ids:
                    all_matches.append(match)
                    matched_ids.add(match.company_id)
                    matched_sectors.add(match.sector)
            
            # 2. Semantic/BERT matches using pre-computed vector
            if include_semantic and text_vectors[idx] is not None:
                semantic_matches = self._find_semantic_matches_with_vector(
                    text_vectors[idx], matched_ids
                )
                for match in semantic_matches:
                    if match.company_id not in matched_ids:
                        all_matches.append(match)
                        matched_ids.add(match.company_id)
                        matched_sectors.add(match.sector)
            
            # 3. Sector-related companies
            if include_sector_related and matched_sectors:
                sector_matches = self._find_sector_related(matched_sectors, matched_ids)
                all_matches.extend(sector_matches)
            
            results.append(self._build_result(all_matches))
        
        logger.debug(f"Batch tagging completed for {batch_size} articles")
        return results
    
    def _build_result(self, matches: List[CompanyMatch]) -> Dict:
        """Build the tagging result dictionary"""
        # Sort by confidence
        matches.sort(key=lambda x: x.confidence, reverse=True)
        
        # Build structured result
        primary_companies = [m for m in matches if m.match_type in ('exact', 'alias', 'semantic')]
        related_companies = [m for m in matches if m.match_type == 'sector_related']
        
        return {
            # For vector store payload - filterable fields
            'company_ids': list(set(m.company_id for m in matches)),
            'company_tickers': list(set(m.ticker for m in matches)),
            'company_names': list(set(m.company_name for m in matches)),
            'sectors': list(set(m.sector for m in matches)),
            'markets': list(set(m.market for m in matches)),
            
            # Primary matches (direct mentions)
            'primary_company_ids': [m.company_id for m in primary_companies],
            'primary_tickers': [m.ticker for m in primary_companies],
            
            # Related companies (same sector)
            'related_company_ids': [m.company_id for m in related_companies],
            
            # Detailed matches for debugging/analysis
            'matches': [
                {
                    'company_id': m.company_id,
                    'ticker': m.ticker,
                    'name': m.company_name,
                    'sector': m.sector,
                    'match_type': m.match_type,
                    'confidence': m.confidence,
                    'matched_text': m.matched_text
                }
                for m in matches
            ],
            
            # Summary stats
            'total_matches': len(matches),
            'primary_match_count': len(primary_companies),
            'has_company_mention': len(primary_companies) > 0
        }


def create_vector_store_filter_payload(tag_result: Dict) -> Dict:
    """
    Convert tagging result to vector store optimized payload fields.
    
    These fields can be used for efficient filtering in vector store queries.
    """
    return {
        # Array fields for filtering with "match any"
        'company_ids': tag_result['company_ids'],
        'company_tickers': tag_result['company_tickers'],
        'sectors': tag_result['sectors'],
        'markets': tag_result['markets'],
        
        # Primary company info for exact matching
        'primary_company_ids': tag_result['primary_company_ids'],
        'primary_tickers': tag_result['primary_tickers'],
        
        # Boolean for quick filtering
        'has_company_mention': tag_result['has_company_mention'],
        
        # Count for relevance scoring
        'company_mention_count': tag_result['primary_match_count'],
    }


# Legacy alias for backward compatibility
create_qdrant_filter_payload = create_vector_store_filter_payload
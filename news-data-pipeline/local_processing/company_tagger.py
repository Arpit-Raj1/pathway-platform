"""
Company Tagger - Categorizes news articles by company mentions and sector relevance.

Uses a two-stage hybrid approach:
1. Lexical candidate generation (exact matching on names, tickers, aliases)
2. Semantic verification (embedding similarity) only on candidates
3. Match-type aware thresholds (generic aliases require higher confidence)
4. Geo-consistency scoring based on article/company country
5. CAMEO category gating for non-business articles
"""

import json
import os
import re
from typing import List, Dict, Set, Optional, Tuple
from dataclasses import dataclass, field
import logging
import numpy as np
from sentence_transformers import SentenceTransformer

logger = logging.getLogger(__name__)

# ============================================================================
# Configuration via environment variables
# ============================================================================
# Semantic thresholds by match type
SEMANTIC_THRESHOLD_EXACT = float(os.getenv("SEMANTIC_THRESHOLD_EXACT", "0.40"))
SEMANTIC_THRESHOLD_ALIAS = float(os.getenv("SEMANTIC_THRESHOLD_ALIAS", "0.50"))
SEMANTIC_THRESHOLD_GENERIC = float(os.getenv("SEMANTIC_THRESHOLD_GENERIC", "0.62"))

# Geo-consistency adjustments
GEO_MATCH_BOOST = float(os.getenv("GEO_MATCH_BOOST", "0.03"))
GEO_MISMATCH_PENALTY = float(os.getenv("GEO_MISMATCH_PENALTY", "-0.08"))

# Result limits
MAX_COMPANIES_PER_ARTICLE = int(os.getenv("MAX_COMPANIES_PER_ARTICLE", "3"))
SEMANTIC_TOP_K = int(os.getenv("SEMANTIC_TOP_K", "5"))

# CAMEO category gating
ENFORCE_CAMEO_GATING = bool(int(os.getenv("ENFORCE_CAMEO_GATING", "1")))
NON_BUSINESS_CATEGORIES = {
    "protest", "protests", "demonstrate", "human rights", "crime", "violence",
    "health", "disaster", "natural disaster", "earthquake", "flood",
    "political", "election", "government", "military", "war", "conflict",
    "sports", "entertainment", "culture"
}

# Financial terms that indicate business context even in non-business categories
FINANCIAL_CONTEXT_TERMS = {
    "stock", "stocks", "share", "shares", "earnings", "revenue", "profit",
    "dividend", "market cap", "ipo", "acquisition", "merger", "quarterly",
    "fiscal", "investor", "investors", "trading", "nasdaq", "nyse", "nse", "bse"
}


@dataclass
class CompanyMatch:
    """Represents a matched company in text"""
    company_id: str
    company_name: str
    ticker: str
    sector: str
    market: str
    country: str
    match_type: str  # 'exact_name', 'exact_ticker', 'alias', 'generic_alias', 'semantic', 'sector_related'
    confidence: float  # 0.0 to 1.0
    matched_text: str  # The text that triggered the match
    raw_similarity: float = 0.0  # Raw embedding similarity score
    geo_adjustment: float = 0.0  # Geo-based score adjustment


@dataclass 
class CompanyData:
    """Company information from companies_data.json"""
    id: str
    name: str
    ticker: str
    sector: str
    market: str
    country: str
    description: str
    aliases: List[str]
    generic_aliases: List[str]
    exclude_terms: List[str]
    industry_keywords: List[str]
    related_companies: List[str]
    
    # Pre-computed for faster matching
    all_searchable_terms: Set[str] = field(default_factory=set)
    generic_terms: Set[str] = field(default_factory=set)
    exclude_patterns: List[re.Pattern] = field(default_factory=list)
    
    def __post_init__(self):
        # Build searchable terms set (lowercase for case-insensitive matching)
        self.all_searchable_terms = {term.lower() for term in self.aliases}
        self.all_searchable_terms.add(self.name.lower())
        self.all_searchable_terms.add(self.ticker.lower())
        
        # Track generic aliases separately
        self.generic_terms = {term.lower() for term in self.generic_aliases}
        
        # Compile exclude term patterns
        self.exclude_patterns = [
            re.compile(r'\b' + re.escape(term.lower()) + r'\b', re.IGNORECASE)
            for term in self.exclude_terms
        ]


@dataclass
class CandidateMatch:
    """Intermediate candidate from lexical matching"""
    company_id: str
    matched_text: str
    match_type: str  # 'exact_name', 'exact_ticker', 'alias', 'generic_alias'
    is_generic: bool


class CompanyTagger:
    """
    Tags news articles with company mentions and sector relevance.
    
    Uses a two-stage approach:
    1. Lexical pre-filtering to find candidates
    2. Semantic verification only on candidates
    
    Usage:
        tagger = CompanyTagger('companies_data.json')
        matches = tagger.tag_article(title, content)
    """
    
    def __init__(
        self,
        companies_file: str = 'companies_data.json',
        min_term_length: int = 2,
        embedding_model: str = 'sentence-transformers/all-MiniLM-L6-v2',
    ):
        self.min_term_length = min_term_length
        self.embedding_model_name = embedding_model
        self.companies: Dict[str, CompanyData] = {}
        self.sector_to_companies: Dict[str, List[str]] = {}
        
        # Alias indices - separate tracking for regular vs generic aliases
        self.alias_to_company: Dict[str, List[str]] = {}  # lowercase alias -> list of company_ids
        self.generic_alias_to_company: Dict[str, List[str]] = {}  # generic aliases
        self.ticker_to_company: Dict[str, str] = {}  # ticker -> company_id (unique)
        self.name_to_company: Dict[str, str] = {}  # full name -> company_id
        
        # Embedding-related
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
                    country=company_data.get('country', ''),
                    description=company_data.get('description', ''),
                    aliases=company_data.get('aliases', []),
                    generic_aliases=company_data.get('generic_aliases', []),
                    exclude_terms=company_data.get('exclude_terms', []),
                    industry_keywords=company_data.get('industry_keywords', []),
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
            
            # Ticker index (exact match, case-insensitive)
            self.ticker_to_company[company.ticker.lower()] = company_id
            
            # Full name index
            self.name_to_company[company.name.lower()] = company_id
            
            # Regular alias index
            for alias in company.aliases:
                alias_lower = alias.lower()
                if len(alias_lower) >= self.min_term_length:
                    if alias_lower not in self.alias_to_company:
                        self.alias_to_company[alias_lower] = []
                    if company_id not in self.alias_to_company[alias_lower]:
                        self.alias_to_company[alias_lower].append(company_id)
            
            # Generic alias index (separate)
            for alias in company.generic_aliases:
                alias_lower = alias.lower()
                if len(alias_lower) >= self.min_term_length:
                    if alias_lower not in self.generic_alias_to_company:
                        self.generic_alias_to_company[alias_lower] = []
                    if company_id not in self.generic_alias_to_company[alias_lower]:
                        self.generic_alias_to_company[alias_lower].append(company_id)
        
        logger.info(
            "Built indices: %s sectors, %s regular aliases, %s generic aliases, %s tickers",
            len(self.sector_to_companies),
            len(self.alias_to_company),
            len(self.generic_alias_to_company),
            len(self.ticker_to_company),
        )

    def _load_embedder(self) -> SentenceTransformer:
        if self._embedder is None:
            logger.info("Loading company tagging embedder: %s", self.embedding_model_name)
            self._embedder = SentenceTransformer(self.embedding_model_name)
        return self._embedder

    def _company_to_text(self, company: CompanyData) -> str:
        alias_text = " ".join(company.aliases)
        return f"{company.name} ({company.ticker}) sector {company.sector}. {company.description} {alias_text}".strip()

    def _build_company_embeddings(self):
        """Pre-compute embeddings for every company for semantic retrieval."""
        embedder = self._load_embedder()
        embeddings = []
        self.company_embedding_ids = []
        self.company_index = {}
        for company_id, company in self.companies.items():
            text = self._company_to_text(company)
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
        """Encode a single text to a normalized embedding vector."""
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
        
        # Batch encode all valid texts at once
        vectors = embedder.encode(valid_texts, normalize_embeddings=True, batch_size=1024)
        
        for i, (orig_idx, _) in enumerate(valid_pairs):
            results[orig_idx] = np.asarray(vectors[i])
        
        return results

    def _find_semantic_matches(
        self,
        text: str,
        exclude_ids: Set[str],
    ) -> List[CompanyMatch]:
        """
        DEPRECATED: Use _find_lexical_candidates + _verify_candidates_semantic instead.
        Kept for backward compatibility.
        """
        if self.company_embedding_matrix is None:
            return []
        vector = self._encode_text(text)
        if vector is None:
            return []
        similarities = self.company_embedding_matrix @ vector
        top_k = min(SEMANTIC_TOP_K, len(similarities))
        if top_k <= 0:
            return []
        top_indices = np.argpartition(-similarities, top_k - 1)[:top_k]
        sorted_indices = sorted(top_indices, key=lambda idx: similarities[idx], reverse=True)
        matches: List[CompanyMatch] = []
        for idx in sorted_indices:
            similarity = float(similarities[idx])
            if similarity < SEMANTIC_THRESHOLD_ALIAS:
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
                    country=company.country,
                    match_type='semantic',
                    confidence=confidence,
                    matched_text='semantic_similarity',
                    raw_similarity=similarity,
                )
            )
        return matches
    
    def _check_exclude_terms(self, company: CompanyData, text: str) -> bool:
        """Check if text contains exclude terms for this company. Returns True if should exclude."""
        for pattern in company.exclude_patterns:
            if pattern.search(text):
                return True
        return False
    
    def _find_lexical_candidates(self, text: str) -> List[CandidateMatch]:
        """
        Stage 1: Find candidate companies via lexical matching.
        Returns candidates with match type info for threshold selection.
        """
        text_lower = text.lower()
        candidates: List[CandidateMatch] = []
        seen_company_ids: Set[str] = set()
        
        # 1. Check exact ticker matches (highest priority)
        for ticker, company_id in self.ticker_to_company.items():
            pattern = r'\b' + re.escape(ticker) + r'\b'
            if re.search(pattern, text_lower, re.IGNORECASE):
                company = self.companies[company_id]
                # Check exclude terms
                if self._check_exclude_terms(company, text_lower):
                    continue
                if company_id not in seen_company_ids:
                    candidates.append(CandidateMatch(
                        company_id=company_id,
                        matched_text=ticker,
                        match_type='exact_ticker',
                        is_generic=False
                    ))
                    seen_company_ids.add(company_id)
        
        # 2. Check exact name matches
        for name, company_id in self.name_to_company.items():
            if company_id in seen_company_ids:
                continue
            pattern = r'\b' + re.escape(name) + r'\b'
            if re.search(pattern, text_lower, re.IGNORECASE):
                company = self.companies[company_id]
                if self._check_exclude_terms(company, text_lower):
                    continue
                candidates.append(CandidateMatch(
                    company_id=company_id,
                    matched_text=name,
                    match_type='exact_name',
                    is_generic=False
                ))
                seen_company_ids.add(company_id)
        
        # 3. Check regular alias matches
        for alias, company_ids in self.alias_to_company.items():
            pattern = r'\b' + re.escape(alias) + r'\b'
            if re.search(pattern, text_lower, re.IGNORECASE):
                for company_id in company_ids:
                    if company_id in seen_company_ids:
                        continue
                    company = self.companies[company_id]
                    if self._check_exclude_terms(company, text_lower):
                        continue
                    candidates.append(CandidateMatch(
                        company_id=company_id,
                        matched_text=alias,
                        match_type='alias',
                        is_generic=False
                    ))
                    seen_company_ids.add(company_id)
        
        # 4. Check generic alias matches (require stricter verification)
        for alias, company_ids in self.generic_alias_to_company.items():
            pattern = r'\b' + re.escape(alias) + r'\b'
            if re.search(pattern, text_lower, re.IGNORECASE):
                for company_id in company_ids:
                    if company_id in seen_company_ids:
                        continue
                    company = self.companies[company_id]
                    if self._check_exclude_terms(company, text_lower):
                        continue
                    candidates.append(CandidateMatch(
                        company_id=company_id,
                        matched_text=alias,
                        match_type='generic_alias',
                        is_generic=True
                    ))
                    seen_company_ids.add(company_id)
        
        logger.debug(f"Found {len(candidates)} lexical candidates")
        return candidates
    
    def _compute_geo_adjustment(self, article_country: str, company_country: str) -> float:
        """Compute geo-based score adjustment."""
        if not article_country or not company_country:
            return 0.0
        if article_country.upper() == company_country.upper():
            return GEO_MATCH_BOOST
        return GEO_MISMATCH_PENALTY
    
    def _get_threshold_for_match_type(self, match_type: str) -> float:
        """Get the appropriate semantic threshold based on match type."""
        if match_type in ('exact_ticker', 'exact_name'):
            return SEMANTIC_THRESHOLD_EXACT
        elif match_type == 'alias':
            return SEMANTIC_THRESHOLD_ALIAS
        elif match_type == 'generic_alias':
            return SEMANTIC_THRESHOLD_GENERIC
        else:
            return SEMANTIC_THRESHOLD_ALIAS
    
    def _has_financial_context(self, text: str) -> bool:
        """Check if text contains financial/business terms."""
        text_lower = text.lower()
        for term in FINANCIAL_CONTEXT_TERMS:
            if term in text_lower:
                return True
        return False
    
    def _is_non_business_category(self, event_category: str) -> bool:
        """Check if event category is non-business."""
        if not event_category:
            return False
        category_lower = event_category.lower()
        for non_biz in NON_BUSINESS_CATEGORIES:
            if non_biz in category_lower:
                return True
        return False
    
    def _verify_candidates_semantic(
        self,
        text: str,
        candidates: List[CandidateMatch],
        article_country: str = "",
        event_category: str = "",
    ) -> List[CompanyMatch]:
        """
        Stage 2: Verify candidates using semantic similarity.
        Applies match-type-aware thresholds and geo adjustments.
        """
        if not candidates or self.company_embedding_matrix is None:
            return []
        
        # Encode the article text
        text_vector = self._encode_text(text)
        if text_vector is None:
            return []
        
        # Check for financial context (relaxes CAMEO gating)
        has_financial = self._has_financial_context(text)
        is_non_business = self._is_non_business_category(event_category)
        
        verified_matches: List[CompanyMatch] = []
        
        for candidate in candidates:
            company = self.companies[candidate.company_id]
            company_idx = self.company_index.get(candidate.company_id)
            
            if company_idx is None:
                continue
            
            # Compute semantic similarity
            company_vector = self.company_embedding_matrix[company_idx]
            similarity = float(np.dot(text_vector, company_vector))
            
            # Get threshold based on match type
            threshold = self._get_threshold_for_match_type(candidate.match_type)
            
            # Apply geo adjustment
            geo_adj = self._compute_geo_adjustment(article_country, company.country)
            effective_score = similarity + geo_adj
            
            # CAMEO gating: for non-business categories with only generic aliases
            if ENFORCE_CAMEO_GATING and is_non_business and candidate.is_generic:
                if not has_financial:
                    # Require exact name/ticker match for non-business articles
                    logger.debug(
                        f"CAMEO gating: Dropping {company.ticker} (generic alias in non-business category)"
                    )
                    continue
            
            # Check against threshold
            if effective_score < threshold:
                logger.debug(
                    f"Below threshold: {company.ticker} score={effective_score:.3f} < {threshold:.3f} "
                    f"(type={candidate.match_type})"
                )
                continue
            
            # Compute final confidence
            confidence = (min(max(effective_score, 0.0), 1.0))
            
            verified_matches.append(CompanyMatch(
                company_id=candidate.company_id,
                company_name=company.name,
                ticker=company.ticker,
                sector=company.sector,
                market=company.market,
                country=company.country,
                match_type=candidate.match_type,
                confidence=confidence,
                matched_text=candidate.matched_text,
                raw_similarity=similarity,
                geo_adjustment=geo_adj,
            ))
        
        # Sort by confidence and limit
        verified_matches.sort(key=lambda x: x.confidence, reverse=True)
        return verified_matches[:MAX_COMPANIES_PER_ARTICLE]
    
    def _find_exact_matches(self, text: str) -> List[CompanyMatch]:
        """
        DEPRECATED: Use _find_lexical_candidates + _verify_candidates_semantic instead.
        Kept for backward compatibility.
        """
        matches = []
        text_lower = text.lower()
        
        # Check all regular aliases
        for alias, company_ids in self.alias_to_company.items():
            pattern = r'\b' + re.escape(alias) + r'\b'
            if re.search(pattern, text_lower):
                for company_id in company_ids:
                    company = self.companies[company_id]
                    match_type = 'exact_name' if alias == company.name.lower() else 'alias'
                    
                    matches.append(CompanyMatch(
                        company_id=company_id,
                        company_name=company.name,
                        ticker=company.ticker,
                        sector=company.sector,
                        market=company.market,
                        country=company.country,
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
                            country=company.country,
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
        include_fuzzy: bool = True,
        article_country: str = "",
        event_category: str = "",
    ) -> Dict:
        """
        Tag an article with company mentions using two-stage approach.
        
        Args:
            title: Article title
            content: Article content
            include_sector_related: Include companies from same sector
            include_fuzzy: Include semantic verification (recommended: True)
            article_country: ISO 2-letter country code of the article (for geo-consistency)
            event_category: CAMEO/GDELT event category (for category gating)
            
        Returns:
            Dict with company tags and metadata
        """
        full_text = f"{title} {content}"
        all_matches: List[CompanyMatch] = []
        matched_ids: Set[str] = set()
        matched_sectors: Set[str] = set()
        
        # Stage 1: Find lexical candidates
        candidates = self._find_lexical_candidates(full_text)
        
        if candidates:
            if include_fuzzy:
                # Stage 2: Verify candidates semantically
                verified = self._verify_candidates_semantic(
                    full_text,
                    candidates,
                    article_country=article_country,
                    event_category=event_category,
                )
                for match in verified:
                    if match.company_id not in matched_ids:
                        all_matches.append(match)
                        matched_ids.add(match.company_id)
                        matched_sectors.add(match.sector)
            else:
                # Skip semantic verification - just use lexical matches
                for candidate in candidates:
                    if candidate.company_id not in matched_ids:
                        company = self.companies[candidate.company_id]
                        all_matches.append(CompanyMatch(
                            company_id=candidate.company_id,
                            company_name=company.name,
                            ticker=company.ticker,
                            sector=company.sector,
                            market=company.market,
                            country=company.country,
                            match_type=candidate.match_type,
                            confidence=0.8 if not candidate.is_generic else 0.5,
                            matched_text=candidate.matched_text,
                        ))
                        matched_ids.add(candidate.company_id)
                        matched_sectors.add(company.sector)
        
        # Sector-related companies (optional, lower priority)
        if include_sector_related and matched_sectors:
            sector_matches = self._find_sector_related(matched_sectors, matched_ids)
            all_matches.extend(sector_matches[:2])  # Limit sector-related to 2
        
        # Build result
        return self._build_result(all_matches)

    def tag_articles_batch(
        self,
        articles: List[Tuple[str, str]],  # List of (title, content) pairs
        include_sector_related: bool = True,
        include_fuzzy: bool = True,
        article_countries: Optional[List[str]] = None,
        event_categories: Optional[List[str]] = None,
    ) -> List[Dict]:
        """
        Batch tag multiple articles at once for efficiency.
        Uses batch encoding for semantic matching with two-stage approach.
        
        Args:
            articles: List of (title, content) tuples
            include_sector_related: Include companies from same sector
            include_fuzzy: Include semantic verification (recommended: True)
            article_countries: Optional list of country codes for each article
            event_categories: Optional list of event categories for each article
            
        Returns:
            List of tag dictionaries, one per article
        """
        if not articles:
            return []
        
        batch_size = len(articles)
        logger.debug(f"Batch tagging {batch_size} articles")
        
        # Prepare full texts for all articles
        full_texts = [f"{title or ''} {content or ''}" for title, content in articles]
        
        # Default empty lists if not provided
        if article_countries is None:
            article_countries = [""] * batch_size
        if event_categories is None:
            event_categories = [""] * batch_size
        
        # Batch encode all texts at once for semantic matching
        if include_fuzzy and self.company_embedding_matrix is not None:
            text_vectors = self._encode_texts_batch(full_texts)
        else:
            text_vectors = [None] * batch_size
        
        results = []
        for idx, (title, content) in enumerate(articles):
            full_text = full_texts[idx]
            article_country = article_countries[idx] if idx < len(article_countries) else ""
            event_category = event_categories[idx] if idx < len(event_categories) else ""
            
            all_matches: List[CompanyMatch] = []
            matched_ids: Set[str] = set()
            matched_sectors: Set[str] = set()
            
            # Stage 1: Find lexical candidates
            candidates = self._find_lexical_candidates(full_text)
            
            if candidates:
                if include_fuzzy and text_vectors[idx] is not None:
                    # Stage 2: Verify candidates semantically with pre-computed vector
                    verified = self._verify_candidates_with_vector(
                        text_vectors[idx],
                        candidates,
                        article_country=article_country,
                        event_category=event_category,
                        full_text=full_text,
                    )
                    for match in verified:
                        if match.company_id not in matched_ids:
                            all_matches.append(match)
                            matched_ids.add(match.company_id)
                            matched_sectors.add(match.sector)
                else:
                    # Skip semantic verification - just use lexical matches
                    for candidate in candidates[:MAX_COMPANIES_PER_ARTICLE]:
                        if candidate.company_id not in matched_ids:
                            company = self.companies[candidate.company_id]
                            all_matches.append(CompanyMatch(
                                company_id=candidate.company_id,
                                company_name=company.name,
                                ticker=company.ticker,
                                sector=company.sector,
                                market=company.market,
                                country=company.country,
                                match_type=candidate.match_type,
                                confidence=0.8 if not candidate.is_generic else 0.5,
                                matched_text=candidate.matched_text,
                            ))
                            matched_ids.add(candidate.company_id)
                            matched_sectors.add(company.sector)
            
            # Sector-related companies (optional)
            if include_sector_related and matched_sectors:
                sector_matches = self._find_sector_related(matched_sectors, matched_ids)
                all_matches.extend(sector_matches[:2])
            
            results.append(self._build_result(all_matches))
        
        logger.debug(f"Batch tagging completed for {batch_size} articles")
        return results

    def _verify_candidates_with_vector(
        self,
        text_vector,  # Pre-computed embedding vector
        candidates: List[CandidateMatch],
        article_country: str = "",
        event_category: str = "",
        full_text: str = "",
    ) -> List[CompanyMatch]:
        """
        Verify candidates using a pre-computed text vector.
        Used in batch processing for efficiency.
        """
        if self.company_embedding_matrix is None or text_vector is None:
            return []
        
        # Check for financial context (relaxes CAMEO gating)
        has_financial = self._has_financial_context(full_text) if full_text else False
        is_non_business = self._is_non_business_category(event_category)
        
        verified_matches: List[CompanyMatch] = []
        
        for candidate in candidates:
            company = self.companies[candidate.company_id]
            company_idx = self.company_index.get(candidate.company_id)
            
            if company_idx is None:
                continue
            
            # Compute semantic similarity
            company_vector = self.company_embedding_matrix[company_idx]
            similarity = float(np.dot(text_vector, company_vector))
            
            # Get threshold based on match type
            threshold = self._get_threshold_for_match_type(candidate.match_type)
            
            # Apply geo adjustment
            geo_adj = self._compute_geo_adjustment(article_country, company.country)
            effective_score = similarity + geo_adj
            
            # CAMEO gating
            if ENFORCE_CAMEO_GATING and is_non_business and candidate.is_generic:
                if not has_financial:
                    continue
            
            # Check against threshold
            if effective_score < threshold:
                continue
            
            # Compute final confidence
            confidence = (min(max(effective_score, 0.0), 1.0))
            
            verified_matches.append(CompanyMatch(
                company_id=candidate.company_id,
                company_name=company.name,
                ticker=company.ticker,
                sector=company.sector,
                market=company.market,
                country=company.country,
                match_type=candidate.match_type,
                confidence=confidence,
                matched_text=candidate.matched_text,
                raw_similarity=similarity,
                geo_adjustment=geo_adj,
            ))
        
        # Sort by confidence and limit
        verified_matches.sort(key=lambda x: x.confidence, reverse=True)
        return verified_matches[:MAX_COMPANIES_PER_ARTICLE]

    def _find_semantic_matches_with_vector(
        self,
        vector,  # Pre-computed embedding vector
        exclude_ids: Set[str],
    ) -> List[CompanyMatch]:
        """
        DEPRECATED: Use _verify_candidates_with_vector instead.
        Find semantic matches using a pre-computed vector.
        """
        if self.company_embedding_matrix is None or vector is None:
            return []
        
        similarities = self.company_embedding_matrix @ vector
        top_k = min(SEMANTIC_TOP_K, len(similarities))
        if top_k <= 0:
            return []
        
        top_indices = np.argpartition(-similarities, top_k - 1)[:top_k]
        sorted_indices = sorted(top_indices, key=lambda idx: similarities[idx], reverse=True)
        
        matches: List[CompanyMatch] = []
        for idx in sorted_indices:
            similarity = float(similarities[idx])
            if similarity < SEMANTIC_THRESHOLD_ALIAS:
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
                    country=company.country,
                    match_type='semantic',
                    confidence=confidence,
                    matched_text='semantic_similarity',
                    raw_similarity=similarity,
                )
            )
        return matches
    
    def _build_result(self, matches: List[CompanyMatch]) -> Dict:
        """Build the tagging result dictionary"""
        # Sort by confidence
        matches.sort(key=lambda x: x.confidence, reverse=True)
        
        # Build structured result - update match types for new system
        primary_match_types = {'exact_name', 'exact_ticker', 'alias', 'generic_alias', 'semantic'}
        primary_companies = [m for m in matches if m.match_type in primary_match_types]
        related_companies = [m for m in matches if m.match_type == 'sector_related']
        
        return {
            # For Qdrant payload - filterable fields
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


def create_qdrant_filter_payload(tag_result: Dict) -> Dict:
    """
    Convert tagging result to Qdrant-optimized payload fields.
    
    These fields can be used for efficient filtering in Qdrant queries.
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
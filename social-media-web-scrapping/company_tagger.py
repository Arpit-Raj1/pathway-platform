"""
Company Tagger - Categorizes news articles by company mentions and sector relevance.

Uses a hybrid approach:
1. Exact/fuzzy matching on company names and aliases
2. Sector-based similarity for related company discovery
3. Generates filterable tags for Qdrant queries
"""

import json
import re
from typing import List, Dict, Set, Tuple, Optional
from dataclasses import dataclass, field
from rapidfuzz import fuzz, process
import logging

logger = logging.getLogger(__name__)


@dataclass
class CompanyMatch:
    """Represents a matched company in text"""
    company_id: str
    company_name: str
    ticker: str
    sector: str
    market: str
    match_type: str  # 'exact', 'alias', 'fuzzy', 'sector_related'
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
    
    Usage:
        tagger = CompanyTagger('companies_data.json')
        matches = tagger.tag_article(title, content)
    """
    
    def __init__(
        self, 
        companies_file: str = 'companies_data.json',
        fuzzy_threshold: float = 85.0,
        min_term_length: int = 3
    ):
        self.fuzzy_threshold = fuzzy_threshold
        self.min_term_length = min_term_length
        self.companies: Dict[str, CompanyData] = {}
        self.sector_to_companies: Dict[str, List[str]] = {}
        self.alias_to_company: Dict[str, str] = {}  # lowercase alias -> company_id
        self.all_aliases: List[str] = []  # For fuzzy matching
        
        self._load_companies(companies_file)
        self._build_indices()
    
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
                    self.all_aliases.append(term)
        
        logger.info(f"Built indices: {len(self.sector_to_companies)} sectors, {len(self.alias_to_company)} aliases")
    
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
    
    def _find_fuzzy_matches(
        self, 
        text: str, 
        exclude_ids: Set[str]
    ) -> List[CompanyMatch]:
        """Find fuzzy matches for potential company mentions"""
        matches = []
        
        # Extract potential company name candidates (capitalized words, 2-4 word phrases)
        # This helps avoid matching random words
        candidates = self._extract_candidates(text)
        
        for candidate in candidates:
            if len(candidate) < self.min_term_length:
                continue
                
            # Find best fuzzy match
            result = process.extractOne(
                candidate.lower(),
                self.all_aliases,
                scorer=fuzz.ratio
            )
            
            if result and result[1] >= self.fuzzy_threshold:
                matched_alias, score, _ = result
                company_id = self.alias_to_company[matched_alias]
                
                if company_id not in exclude_ids:
                    company = self.companies[company_id]
                    matches.append(CompanyMatch(
                        company_id=company_id,
                        company_name=company.name,
                        ticker=company.ticker,
                        sector=company.sector,
                        market=company.market,
                        match_type='fuzzy',
                        confidence=score / 100.0,
                        matched_text=candidate
                    ))
        
        return matches
    
    def _extract_candidates(self, text: str) -> List[str]:
        """Extract potential company name candidates from text"""
        candidates = []
        
        # Single capitalized words (potential tickers or short names)
        single_caps = re.findall(r'\b[A-Z]{2,6}\b', text)
        candidates.extend(single_caps)
        
        # Capitalized phrases (2-4 words)
        cap_phrases = re.findall(r'\b(?:[A-Z][a-z]+\s+){1,3}[A-Z][a-z]+\b', text)
        candidates.extend(cap_phrases)
        
        # Known patterns like "XYZ Ltd", "ABC Inc", "DEF Corporation"
        corp_patterns = re.findall(
            r'\b[A-Z][a-zA-Z]+(?:\s+[A-Z][a-zA-Z]+)*\s+(?:Ltd|Inc|Corp|Corporation|Limited|Technologies|Bank|Motors)\b',
            text
        )
        candidates.extend(corp_patterns)
        
        return list(set(candidates))
    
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
        include_fuzzy: bool = True
    ) -> Dict:
        """
        Tag an article with company mentions.
        
        Args:
            title: Article title
            content: Article content
            include_sector_related: Include companies from same sector
            include_fuzzy: Include fuzzy matches
            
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
        
        # 2. Fuzzy matches
        if include_fuzzy:
            fuzzy_matches = self._find_fuzzy_matches(full_text, matched_ids)
            for match in fuzzy_matches:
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
    
    def _build_result(self, matches: List[CompanyMatch]) -> Dict:
        """Build the tagging result dictionary"""
        # Sort by confidence
        matches.sort(key=lambda x: x.confidence, reverse=True)
        
        # Build structured result
        primary_companies = [m for m in matches if m.match_type in ('exact', 'alias')]
        fuzzy_companies = [m for m in matches if m.match_type == 'fuzzy']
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
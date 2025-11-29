"""
Lightweight Company Inference Service
Uses TF-IDF + fuzzy matching for fast company identification.
No heavy ML models - sub-10ms inference time.
"""
import os
import json
import re
import numpy as np
from typing import Optional
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import uvicorn

# Lightweight dependencies only
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity

# Optional: rapidfuzz for even faster fuzzy matching
try:
    from rapidfuzz import fuzz, process
    RAPIDFUZZ_AVAILABLE = True
except ImportError:
    RAPIDFUZZ_AVAILABLE = False
    print("[Info] rapidfuzz not installed. Using basic matching.")

app = FastAPI(
    title="Company Inference Service (Lightweight)",
    description="Fast company identification using TF-IDF + fuzzy matching",
    version="2.0.0"
)


# -----------------------------------------
# CONFIGURATION
# -----------------------------------------
COMPANIES_DATA_PATH = os.getenv("COMPANIES_DATA_PATH", "scripts/companies_data.json")
TOP_K_PRIMARY = int(os.getenv("TOP_K_PRIMARY", "3"))
TOP_K_AFFECTED = int(os.getenv("TOP_K_AFFECTED", "5"))
FUZZY_THRESHOLD = int(os.getenv("FUZZY_THRESHOLD", "80"))  # 0-100 score
TFIDF_THRESHOLD = float(os.getenv("TFIDF_THRESHOLD", "0.15"))


# -----------------------------------------
# DATA MODELS
# -----------------------------------------
class InferenceRequest(BaseModel):
    text: str


class InferenceResponse(BaseModel):
    primary: list[str]
    affected: list[str]
    confidence_scores: Optional[dict] = None


# -----------------------------------------
# LIGHTWEIGHT COMPANY INDEX
# -----------------------------------------
class LightweightCompanyIndex:
    def __init__(self):
        self.companies: dict[str, dict] = {}
        self.company_ids: list[str] = []
        
        # Keyword matching
        self.alias_to_company: dict[str, str] = {}  # exact alias -> company_id
        self.all_aliases: list[str] = []  # for fuzzy matching
        self.alias_to_id_map: dict[str, str] = {}  # alias -> company_id for fuzzy
        
        # TF-IDF for semantic matching
        self.tfidf_vectorizer: Optional[TfidfVectorizer] = None
        self.tfidf_matrix: Optional[np.ndarray] = None
        
        # Sector groupings for affected companies
        self.sector_to_companies: dict[str, list[str]] = {}
        
        self.initialized = False
    
    def load_companies(self, path: str):
        """Load company data from JSON."""
        if not os.path.exists(path):
            print(f"[Index] Companies file not found at {path}, using defaults")
            self._load_defaults()
            return
        
        try:
            with open(path, "r") as f:
                data = json.load(f)
            self.companies = {c["id"]: c for c in data.get("companies", [])}
            self.company_ids = list(self.companies.keys())
            print(f"[Index] Loaded {len(self.companies)} companies")
        except Exception as e:
            print(f"[Index] Error loading: {e}, using defaults")
            self._load_defaults()
    
    def _load_defaults(self):
        """Minimal default companies for testing."""
        defaults = [
            {"id": "IN_INFOSYS", "name": "Infosys", "ticker": "INFY", "sector": "IT Services",
             "description": "Indian IT services company", "aliases": ["Infosys", "INFY", "Infy"],
             "related_companies": ["IN_TCS", "IN_WIPRO", "IN_HCLTECH"]},
            {"id": "IN_TCS", "name": "Tata Consultancy Services", "ticker": "TCS", "sector": "IT Services",
             "description": "Indian IT consulting company", "aliases": ["TCS", "Tata Consultancy"],
             "related_companies": ["IN_INFOSYS", "IN_WIPRO"]},
            {"id": "IN_WIPRO", "name": "Wipro", "ticker": "WIPRO", "sector": "IT Services",
             "description": "Indian IT services company", "aliases": ["Wipro", "WIPRO"],
             "related_companies": ["IN_INFOSYS", "IN_TCS"]},
            {"id": "IN_RELIANCE", "name": "Reliance Industries", "ticker": "RELIANCE", "sector": "Conglomerate",
             "description": "Indian conglomerate oil telecom retail", "aliases": ["Reliance", "RIL"],
             "related_companies": ["IN_ADANI"]},
            {"id": "IN_HDFC", "name": "HDFC Bank", "ticker": "HDFCBANK", "sector": "Banking",
             "description": "Indian private bank", "aliases": ["HDFC", "HDFC Bank"],
             "related_companies": ["IN_ICICI", "IN_SBI"]},
            {"id": "US_AAPL", "name": "Apple", "ticker": "AAPL", "sector": "Technology",
             "description": "iPhone Mac technology company", "aliases": ["Apple", "AAPL"],
             "related_companies": ["US_MSFT", "US_GOOGL"]},
            {"id": "US_TSLA", "name": "Tesla", "ticker": "TSLA", "sector": "Automotive",
             "description": "Electric vehicles EV company", "aliases": ["Tesla", "TSLA"],
             "related_companies": ["US_RIVN", "US_F"]},
            {"id": "US_NVDA", "name": "NVIDIA", "ticker": "NVDA", "sector": "Semiconductors",
             "description": "GPU AI chips semiconductors", "aliases": ["NVIDIA", "NVDA"],
             "related_companies": ["US_AMD", "US_INTC"]},
        ]
        self.companies = {c["id"]: c for c in defaults}
        self.company_ids = list(self.companies.keys())
    
    def build_alias_index(self):
        """Build exact + fuzzy alias matching index."""
        for company_id, company in self.companies.items():
            # Exact match index (case-insensitive)
            for alias in company.get("aliases", []):
                self.alias_to_company[alias.lower()] = company_id
                self.all_aliases.append(alias.lower())
                self.alias_to_id_map[alias.lower()] = company_id
            
            # Also add ticker and name
            ticker = company.get("ticker", "").lower()
            if ticker:
                self.alias_to_company[ticker] = company_id
                self.all_aliases.append(ticker)
                self.alias_to_id_map[ticker] = company_id
            
            name = company.get("name", "").lower()
            if name:
                self.alias_to_company[name] = company_id
                self.all_aliases.append(name)
                self.alias_to_id_map[name] = company_id
            
            # Sector grouping
            sector = company.get("sector", "Other")
            if sector not in self.sector_to_companies:
                self.sector_to_companies[sector] = []
            self.sector_to_companies[sector].append(company_id)
        
        print(f"[Index] Built alias index with {len(self.alias_to_company)} entries")
    
    def build_tfidf_index(self):
        """Build TF-IDF index from company descriptions."""
        documents = []
        for company_id in self.company_ids:
            company = self.companies[company_id]
            # Combine searchable text
            doc = f"{company.get('name', '')} {company.get('description', '')} " \
                  f"{' '.join(company.get('aliases', []))} {company.get('sector', '')}"
            documents.append(doc.lower())
        
        self.tfidf_vectorizer = TfidfVectorizer(
            ngram_range=(1, 2),  # unigrams + bigrams
            max_features=5000,
            stop_words='english'
        )
        self.tfidf_matrix = self.tfidf_vectorizer.fit_transform(documents)
        print(f"[Index] Built TF-IDF index: {self.tfidf_matrix.shape}")
    
    def initialize(self):
        """Initialize all indexes."""
        self.load_companies(COMPANIES_DATA_PATH)
        self.build_alias_index()
        self.build_tfidf_index()
        self.initialized = True
        print("[Index] Initialization complete")
    
    def extract_words(self, text: str) -> list[str]:
        """Extract meaningful words/tokens from text."""
        # Remove special chars, keep alphanumeric
        text = re.sub(r'[^\w\s]', ' ', text.lower())
        words = text.split()
        # Filter very short words
        return [w for w in words if len(w) >= 2]
    
    def exact_match(self, text: str) -> list[tuple[str, float]]:
        """Fast exact alias matching."""
        text_lower = text.lower()
        found = []
        seen = set()
        
        for alias, company_id in self.alias_to_company.items():
            if alias in text_lower and company_id not in seen:
                found.append((company_id, 1.0))  # Perfect match score
                seen.add(company_id)
        
        return found
    
    def fuzzy_match(self, text: str) -> list[tuple[str, float]]:
        """Fuzzy matching using rapidfuzz (if available)."""
        if not RAPIDFUZZ_AVAILABLE or not self.all_aliases:
            return []
        
        found = []
        seen = set()
        words = self.extract_words(text)
        
        # Check each word against aliases
        for word in words:
            if len(word) < 3:
                continue
            
            # Find best fuzzy match
            matches = process.extract(
                word, 
                self.all_aliases, 
                scorer=fuzz.ratio,
                limit=3
            )
            
            for match_alias, score, _ in matches:
                if score >= FUZZY_THRESHOLD:
                    company_id = self.alias_to_id_map.get(match_alias)
                    if company_id and company_id not in seen:
                        found.append((company_id, score / 100.0))
                        seen.add(company_id)
        
        return found
    
    def tfidf_match(self, text: str) -> list[tuple[str, float]]:
        """TF-IDF similarity matching."""
        if self.tfidf_vectorizer is None or self.tfidf_matrix is None:
            return []
        
        try:
            query_vec = self.tfidf_vectorizer.transform([text.lower()])
            similarities = cosine_similarity(query_vec, self.tfidf_matrix).flatten()
            
            # Get top matches above threshold
            found = []
            top_indices = similarities.argsort()[::-1][:TOP_K_PRIMARY * 2]
            
            for idx in top_indices:
                score = similarities[idx]
                if score >= TFIDF_THRESHOLD:
                    company_id = self.company_ids[idx]
                    found.append((company_id, float(score)))
            
            return found
        except Exception as e:
            print(f"[Index] TF-IDF error: {e}")
            return []
    
    def get_related_companies(self, primary_ids: list[str]) -> list[str]:
        """Get affected companies based on explicit relations + same sector."""
        related = set()
        sectors_seen = set()
        
        for company_id in primary_ids:
            if company_id not in self.companies:
                continue
            
            company = self.companies[company_id]
            
            # Explicit relations
            related.update(company.get("related_companies", []))
            
            # Same sector companies
            sector = company.get("sector")
            if sector and sector not in sectors_seen:
                sectors_seen.add(sector)
                sector_companies = self.sector_to_companies.get(sector, [])
                related.update(sector_companies)
        
        # Remove primary companies
        related -= set(primary_ids)
        
        return list(related)[:TOP_K_AFFECTED]
    
    def infer(self, text: str) -> InferenceResponse:
        """Main inference: find primary + affected companies."""
        if not self.initialized:
            self.initialize()
        
        if not text or len(text.strip()) < 3:
            return InferenceResponse(primary=[], affected=[])
        
        # Collect matches from all methods
        all_matches: dict[str, float] = {}
        
        # 1. Exact matching (fastest, highest confidence)
        for company_id, score in self.exact_match(text):
            all_matches[company_id] = max(all_matches.get(company_id, 0), score)
        
        # 2. Fuzzy matching (fast, good for typos)
        for company_id, score in self.fuzzy_match(text):
            # Boost score slightly less than exact
            all_matches[company_id] = max(all_matches.get(company_id, 0), score * 0.9)
        
        # 3. TF-IDF matching (semantic, catches context)
        for company_id, score in self.tfidf_match(text):
            # TF-IDF scores are typically lower
            all_matches[company_id] = max(all_matches.get(company_id, 0), score * 0.8)
        
        # Sort by score and take top K
        sorted_matches = sorted(all_matches.items(), key=lambda x: x[1], reverse=True)
        primary = [cid for cid, _ in sorted_matches[:TOP_K_PRIMARY]]
        confidence = {cid: round(score, 3) for cid, score in sorted_matches[:TOP_K_PRIMARY]}
        
        # Get affected companies
        affected = self.get_related_companies(primary)
        
        return InferenceResponse(
            primary=primary,
            affected=affected,
            confidence_scores=confidence
        )


# Global instance
index = LightweightCompanyIndex()


# -----------------------------------------
# API ENDPOINTS
# -----------------------------------------
@app.on_event("startup")
async def startup():
    index.initialize()


@app.get("/")
async def root():
    return {
        "service": "Company Inference (Lightweight)",
        "status": "healthy",
        "companies": len(index.companies),
        "fuzzy_enabled": RAPIDFUZZ_AVAILABLE
    }


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/infer", response_model=InferenceResponse)
async def infer_companies(request: InferenceRequest):
    """Infer companies from text. Sub-10ms response time."""
    if not request.text:
        return InferenceResponse(primary=[], affected=[])
    
    return index.infer(request.text)


@app.get("/companies")
async def list_companies():
    return {"count": len(index.companies), "companies": list(index.companies.values())}


@app.get("/companies/{company_id}")
async def get_company(company_id: str):
    if company_id not in index.companies:
        raise HTTPException(status_code=404, detail="Not found")
    return index.companies[company_id]


if __name__ == "__main__":
    import uvicorn
    port = int(os.getenv("MODEL_SERVICE_PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)

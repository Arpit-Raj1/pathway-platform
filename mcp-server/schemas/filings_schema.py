import pathway as pw

class FilingSearchSchema(pw.Schema):
    """
    Semantic search over Indian Corporate Filings (NSE/BSE Listed Companies).
    
    PURPOSE:
    --------
    Search and retrieve corporate filing documents from NIFTY 50 companies including:
    - Financial Results (Quarterly/Annual)
    - Board Meeting Outcomes
    - Dividend Announcements
    - Investor Presentations
    - Acquisition/Merger Updates
    - Credit Rating Changes
    - Press Releases
    
    SEARCH BEHAVIOR:
    ----------------
    1. Semantic Search: The 'query' uses embeddings to find relevant content
       - Example: "revenue growth guidance" finds filings discussing revenue forecasts
       - Example: "capex plans" finds capital expenditure information
       - Example: "debt reduction strategy" finds filings about debt management
    
    2. Metadata Filtering: Use 'metadata_filter' for precise filtering by:
       - Stock symbol (e.g., RELIANCE, TCS, ADANIENT)
       - Filing type (Financial Result, Outcome of Board Meeting, etc.)
       - Date patterns (year or month)
    
    METADATA FILTER SYNTAX (JMESPath):
    -----------------------------------
    CRITICAL: Use JMESPath expressions for filtering. Common patterns:
    
    Stock Filtering:
      stock == `ADANIENT`
      stock == `TCS` || stock == `INFY`
    
    Filing Type Filtering:
      contains(filing_type_lower, 'financial result')
      contains(filing_type_lower, 'board meeting')
      contains(filing_type_lower, 'dividend')
    
    Date Filtering (IMPORTANT - dates are strings, use contains):
      contains(date, `2024`)           # All filings from 2024
      contains(date, `2024-10`)        # October 2024 filings
      contains(date, `2024-Q4`)        # Q4 2024 (if applicable)
    
    Combined Filters (AND):
      stock == `RELIANCE` && contains(date, `2024`)
      stock == `TCS` && contains(filing_type_lower, 'financial')
      contains(date, `2024`) && contains(filing_type_lower, 'dividend')
    
    Combined Filters (OR):
      stock == `TCS` || stock == `INFY` || stock == `WIPRO`
      contains(filing_type_lower, 'financial') || contains(filing_type_lower, 'board')
    
    Complex Filters:
      stock == `ADANIENT` && (contains(filing_type_lower, 'financial') || contains(filing_type_lower, 'board')) && contains(date, `2024`)
    
    DO NOT USE (will fail):
      date >= `2024-01-01`  # >= only works with numbers, not strings
      date <= `2024-12-31`  # <= only works with numbers, not strings
    
    AVAILABLE STOCKS (NIFTY 50):
    ----------------------------
    ADANIENT, ADANIPORTS, APOLLOHOSP, ASIANPAINT, AXISBANK, BAJAJ-AUTO, BAJFINANCE, 
    BAJAJFINSV, BEL, BHARTIARTL, CIPLA, COALINDIA, DRREDDY, EICHERMOT, GRASIM, 
    HCLTECH, HDFCBANK, HDFCLIFE, HINDALCO, HINDUNILVR, ICICIBANK, ITC, INFY, 
    INDIGO, JSWSTEEL, JIOFIN, KOTAKBANK, LT, M&M, MARUTI, MAXHEALTH, NTPC, 
    NESTLEIND, ONGC, POWERGRID, RELIANCE, SBILIFE, SBIN, SUNPHARMA, TCS, 
    TATACONSUM, TATASTEEL, TECHM, TITAN, TRENT, ULTRACEMCO, WIPRO
    
    COMMON FILING TYPES:
    --------------------
    - "Financial Result" or "Financial Results"
    - "Outcome of Board Meeting"
    - "Dividend"
    - "Investor Presentation"
    - "Acquisition" or "Amalgamation"
    - "Credit Rating"
    - "Press Release"
    - "Analysts/Institutional Investor Meet"
    - "Earnings Call" or "Conference Call"
    
    EXAMPLE QUERIES:
    ----------------
    1. Simple semantic search:
       query="quarterly revenue and margins", k=5
    
    2. Search with stock filter:
       query="capex plans", k=5, 
       metadata_filter="stock == `RELIANCE`"
    
    3. Search specific filing type:
       query="dividend announcement", k=5,
       metadata_filter="contains(filing_type_lower, 'dividend')"
    
    4. Search recent filings:
       query="financial performance", k=10,
       metadata_filter="contains(date, `2024`)"
    
    5. Search specific company and year:
       query="debt reduction strategy", k=5,
       metadata_filter="stock == `ADANIENT` && contains(date, `2024`)"
    
    6. Search multiple companies:
       query="revenue guidance", k=5,
       metadata_filter="stock == `TCS` || stock == `INFY` || stock == `WIPRO`"
    
    7. Search financial results for company:
       query="ebitda margins and operating metrics", k=5,
       metadata_filter="stock == `RELIANCE` && contains(filing_type_lower, 'financial')"
    
    8. Search all board meetings in a period:
       query="board decisions and approvals", k=10,
       metadata_filter="contains(filing_type_lower, 'board') && contains(date, `2024-10`)"
    
    METADATA FIELDS AVAILABLE:
    --------------------------
    - stock: Company stock symbol (uppercase)
    - filing_id: Unique filing identifier
    - date: Filing date (YYYY-MM-DD format)
    - filing_type: Original filing category name
    - timestamp_iso: ISO timestamp
    - source_pdf: URL to PDF document
    - categories: JSON array of filing categories
    - full_data: Complete filing data as JSON
    - stock_lower: Lowercase stock symbol (for fuzzy matching)
    - filing_type_lower: Lowercase filing type (for fuzzy matching)
    - filing_type_variants: Multiple format variants for matching
    - date_year: Extracted year from date
    - combined_search: Combined searchable text
    
    TIPS:
    -----
    - Use broad semantic queries for discovery
    - Use metadata_filter for precise filtering by stock/type/date
    - Use contains() for partial string matching (case-insensitive via _lower fields)
    - Increase k for broader results (default 5, try 10-20 for comprehensive searches)
    - For date ranges, use multiple contains() with OR
    - Always use backticks for string literals in JMESPath: `RELIANCE` not "RELIANCE"
    """
    
    query: str = pw.column_definition(
        description=(
            "Semantic search query describing the information you need. "
            "Examples: 'revenue growth guidance', 'capex plans', 'debt levels', "
            "'acquisition announcements', 'margin improvement', 'dividend policy', "
            "'segment performance', 'operational metrics', 'credit rating changes'"
        )
    )
    
    k: int = pw.column_definition(
        default_value=5,
        description=(
            "Number of filing chunks to retrieve (1-50). "
            "Use 5-10 for focused results, 15-30 for comprehensive analysis. "
            "Each chunk contains relevant excerpts from filing documents."
        )
    )
    
    metadata_filter: str | None = pw.column_definition(
        default_value=None,
        description=(
            "JMESPath expression to filter results by metadata. "
            "Filter by stock (stock == `RELIANCE`), "
            "filing type (contains(filing_type_lower, 'financial')), "
            "or date (contains(date, `2024`) or contains(date, `2024-10`)). "
            "Combine with && (AND) or || (OR). "
            "IMPORTANT: Use contains() for dates, NOT >= or <=. "
            "Always use backticks for strings: `RELIANCE` not \"RELIANCE\". "
            "Leave empty/null for no filtering."
        )
    )
from typing import Optional
import pathway as pw


class GDELTEventSchema(pw.Schema):
    """
    Schema for GDELT 2.0 Event Database
    Based on: https://blog.gdeltproject.org/gdelt-2-0-our-global-world-in-realtime/
    """
    # Event identification
    GLOBALEVENTID: int
    SQLDATE: int
    MonthYear: int
    Year: int
    FractionDate: float
    
    # Actor 1 (source actor)
    Actor1Code: Optional[str]
    Actor1Name: Optional[str]
    Actor1CountryCode: Optional[str]
    Actor1KnownGroupCode: Optional[str]
    Actor1EthnicCode: Optional[str]
    Actor1Religion1Code: Optional[str]
    Actor1Religion2Code: Optional[str]
    Actor1Type1Code: Optional[str]
    Actor1Type2Code: Optional[str]
    Actor1Type3Code: Optional[str]
    
    # Actor 2 (target actor)
    Actor2Code: Optional[str]
    Actor2Name: Optional[str]
    Actor2CountryCode: Optional[str]
    Actor2KnownGroupCode: Optional[str]
    Actor2EthnicCode: Optional[str]
    Actor2Religion1Code: Optional[str]
    Actor2Religion2Code: Optional[str]
    Actor2Type1Code: Optional[str]
    Actor2Type2Code: Optional[str]
    Actor2Type3Code: Optional[str]
    
    # Event action
    IsRootEvent: int
    EventCode: str
    EventBaseCode: str
    EventRootCode: str
    QuadClass: int
    GoldsteinScale: float
    NumMentions: int
    NumSources: int
    NumArticles: int
    AvgTone: float
    
    # Actor 1 geography
    Actor1Geo_Type: Optional[int]
    Actor1Geo_FullName: Optional[str]
    Actor1Geo_CountryCode: Optional[str]
    Actor1Geo_ADM1Code: Optional[str]
    Actor1Geo_ADM2Code: Optional[str]
    Actor1Geo_Lat: Optional[float]
    Actor1Geo_Long: Optional[float]
    Actor1Geo_FeatureID: Optional[str]
    
    # Actor 2 geography
    Actor2Geo_Type: Optional[int]
    Actor2Geo_FullName: Optional[str]
    Actor2Geo_CountryCode: Optional[str]
    Actor2Geo_ADM1Code: Optional[str]
    Actor2Geo_ADM2Code: Optional[str]
    Actor2Geo_Lat: Optional[float]
    Actor2Geo_Long: Optional[float]
    Actor2Geo_FeatureID: Optional[str]
    
    # Action geography
    ActionGeo_Type: Optional[int]
    ActionGeo_FullName: Optional[str]
    ActionGeo_CountryCode: Optional[str]
    ActionGeo_ADM1Code: Optional[str]
    ActionGeo_ADM2Code: Optional[str]
    ActionGeo_Lat: Optional[float]
    ActionGeo_Long: Optional[float]
    ActionGeo_FeatureID: Optional[str]
    
    # Additional metadata
    DATEADDED: int
    SOURCEURL: Optional[str]


class ProcessedEventSchema(pw.Schema):
    """Simplified schema for processed events"""
    event_id: int
    event_date: str
    event_code: str
    event_description: str
    actor1_country: Optional[str]
    actor2_country: Optional[str]
    goldstein_scale: float
    avg_tone: float
    num_mentions: int
    num_articles: int
    latitude: Optional[float]
    longitude: Optional[float]
    country_code: Optional[str]
    source_url: Optional[str]
    timestamp_added: str


class EnrichedEventSchema(pw.Schema):
    """Enriched schema with aggregations and analysis"""
    event_id: int
    event_date: str
    event_code: str
    event_category: str  # Verbal Cooperation, Material Conflict, etc.
    actor1_country: Optional[str]
    actor2_country: Optional[str]
    goldstein_scale: float
    avg_tone: float
    sentiment_category: str  # Positive, Neutral, Negative
    num_mentions: int
    num_articles: int
    latitude: Optional[float]
    longitude: Optional[float]
    country_code: Optional[str]
    region: Optional[str]
    source_url: Optional[str]
    timestamp_added: str
    article_title: Optional[str]
    article_context: Optional[str]
    article_tags: Optional[str]

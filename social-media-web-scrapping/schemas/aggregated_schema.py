import pathway as pw


class PostData(pw.Schema):
    post_id: str
    title: str
    score: int
    upvote_ratio: float
    num_comments: int
    created_utc: str
    selftext: str


class CommentData(pw.Schema):
    post_id: str
    comment_id: str
    body: str
    score: int
    created_utc: str


class CompanyData(pw.Schema):
    company: str
    posts: tuple  # tuple of PostData
    comments: tuple  # tuple of CommentData
    post_count: int
    comment_count: int


class AggregatedCompanyDataSchema(pw.Schema):
    main_company: str
    timestamp: str
    companies_analyzed: list[str]
    total_posts: int
    total_comments: int
    company_data: tuple  
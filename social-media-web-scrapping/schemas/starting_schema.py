import pathway as pw


class StartingSchema(pw.Schema):
    main_company: str
    timestamp: str
    companies_analyzed: list[str]
    total_posts: int
    total_comments: int
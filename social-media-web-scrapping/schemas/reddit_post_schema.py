import pathway as pw


class RedditPostSchema(pw.Schema):
    main_company: str
    company: str
    post_id: str
    title: str
    score: int
    upvote_ratio: float
    num_comments: int
    created_utc: str
    selftext: str
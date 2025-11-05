import pathway as pw


class RedditCommentSchema(pw.Schema):
    main_company: str
    company: str
    post_id: str
    comment_id: str
    body: str
    score: int
    created_utc: str

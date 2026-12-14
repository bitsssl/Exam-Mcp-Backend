"""教师评分工作台业务错误（Phase C 引入）。

业务错误沿项目约定（ValueError 系）抛出，由 API 层捕获后转
error_response；携带业务码与 HTTP 状态码以保留 404/409 等语义。
"""


class ScoringActionError(ValueError):
    """教师评分业务错误：携带业务码与 HTTP 状态码，由 API 层转 error_response。"""

    def __init__(self, message, *, code=400, http_status_code=400):
        super().__init__(message)
        self.message = message
        self.code = code
        self.http_status_code = http_status_code

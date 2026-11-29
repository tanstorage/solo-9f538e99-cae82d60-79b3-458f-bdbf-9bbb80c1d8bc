"""业务校验异常。"""


class PreheatError(Exception):
    """请求语义不合法（区别于 pydantic 的结构校验）。"""

    def __init__(
        self,
        message: str,
        code: str = "preheat_error",
        status_code: int = 400,
    ):
        super().__init__(message)
        self.code = code
        self.status_code = status_code

"""业务校验异常。"""


class PreheatError(Exception):
    """请求语义不合法（区别于 pydantic 的结构校验）。"""

    def __init__(self, message: str, code: str = "preheat_error"):
        super().__init__(message)
        self.code = code

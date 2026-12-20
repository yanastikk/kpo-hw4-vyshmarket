import json
from dataclasses import dataclass
from uuid import UUID, uuid4

MAX_AMOUNT = 10**12
MAX_BALANCE = 10**15
REQUEST_QUEUE = "payment.requested"
RESULT_QUEUE = "payment.completed"


class InvalidEvent(ValueError):
    pass


def valid_id(value):
    return isinstance(value, str) and 0 < len(value) <= 128 and bool(value.strip()) and value == value.strip()


def valid_amount(value):
    return type(value) is int and 0 < value <= MAX_AMOUNT


def uuid_string(value):
    try:
        return isinstance(value, str) and str(UUID(value)) == value
    except (ValueError, TypeError, AttributeError):
        return False


@dataclass(frozen=True)
class PaymentRequest:
    event_id: str
    order_id: str
    user_id: str
    amount: int

    @classmethod
    def create(cls, order_id, user_id, amount):
        return cls(str(uuid4()), order_id, user_id, amount)

    def to_json(self):
        return json.dumps(vars(self), ensure_ascii=False, sort_keys=True)

    @classmethod
    def parse(cls, body):
        try:
            event = cls(**json.loads(body))
        except (ValueError, TypeError, UnicodeError) as exc:
            raise InvalidEvent("invalid message format") from exc
        event.validate()
        return event

    def validate(self):
        if not (uuid_string(self.event_id) and uuid_string(self.order_id)
                and valid_id(self.user_id) and valid_amount(self.amount)):
            raise InvalidEvent("invalid message fields")


@dataclass(frozen=True)
class PaymentResult(PaymentRequest):
    status: str
    reason: str | None

    @classmethod
    def from_request(cls, request, status, reason=None):
        return cls(str(uuid4()), request.order_id, request.user_id,
                   request.amount, status, reason)

    def validate(self):
        super().validate()
        if self.status == "FINISHED" and self.reason is None:
            return
        if self.status == "CANCELLED" and self.reason in ("ACCOUNT_NOT_FOUND", "INSUFFICIENT_FUNDS"):
            return
        raise InvalidEvent("invalid payment result")

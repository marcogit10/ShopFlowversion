from pydantic import BaseModel, Field

class SagaContext(BaseModel):
    items: list[dict] = Field(default_factory=list)
    order_total: str | None = None

    reservation_id: str | None = None
    reservation_ids: list[str] | None = None
    payment_id: str | None = None

    model_config = {

        "extra": "allow",
    }

    @classmethod
    def from_dict(cls, raw: dict) -> "SagaContext":
        return cls.model_validate(raw)

    def to_dict(self) -> dict:
        return self.model_dump(exclude_none=True)

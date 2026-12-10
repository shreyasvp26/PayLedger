from uuid import UUID
from pydantic import BaseModel, Field, HttpUrl


class CreateAccountRequest(BaseModel):
    owner_name: str = Field(..., min_length=1, max_length=100)
    initial_balance: int = Field(default=0, ge=0)  # In paise/cents (no floats!)


class TransferRequest(BaseModel):
    from_account_id: UUID
    to_account_id: UUID
    amount: int = Field(..., gt=0)  # Must be strictly positive integer
    description: str | None = None


class CreateWebhookRequest(BaseModel):
    account_id: UUID
    url: HttpUrl

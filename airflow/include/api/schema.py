
from pydantic import BaseModel, Field, field_validator, EmailStr
from typing import Literal
from uuid import UUID
from datetime import date, datetime




class Product(BaseModel):
    product_id: int = Field(ge=0, le=39)
    fruit: Literal["Apple", "Banana", "Orange", "Strawberry", "Mango", "Blueberry", "Peach", "Pineapple"]
    category: Literal["Juice", "Jam", "Dried Snacks", "Smoothie", "Gummies"]
    price: float = Field(gt=0)
    created_at: datetime



class Customer(BaseModel):
    customer_id: UUID
    name: str
    email: EmailStr
    state: str
    signup_date: date
    created_at: datetime
    updated_at: datetime
    batch_id: UUID

    @field_validator("name")
    @classmethod
    def validate_2w_in_name(cls, v):
        if len(v.split(" ")) != 2:
            raise ValueError("Name must contain exactly 2 words.")
        return v
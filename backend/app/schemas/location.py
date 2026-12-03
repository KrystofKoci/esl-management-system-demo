from pydantic import BaseModel, Field, field_validator

from app.schemas.store import _reject_blank

# max_length odpovídá délkám sloupců (app/models/store.py): departments/aisles
# name 255, shelves name 100, shelf_positions label 50 — delší hodnota by jinak
# skončila na raw DB DataError/500 místo 422.
DEPARTMENT_NAME_MAX = 255
AISLE_NAME_MAX = 255
SHELF_NAME_MAX = 100
POSITION_LABEL_MAX = 50


class LocationRename(BaseModel):
    """PATCH body pro Department/Aisle (sdílejí `name`, 255 znaků)."""
    name: str = Field(max_length=DEPARTMENT_NAME_MAX)

    @field_validator("name")
    @classmethod
    def _name_not_blank(cls, v: str) -> str:
        return _reject_blank(v, "Název nesmí být prázdný")


class ShelfRename(BaseModel):
    name: str = Field(max_length=SHELF_NAME_MAX)

    @field_validator("name")
    @classmethod
    def _name_not_blank(cls, v: str) -> str:
        return _reject_blank(v, "Název nesmí být prázdný")


class ShelfPositionRename(BaseModel):
    label: str = Field(max_length=POSITION_LABEL_MAX)

    @field_validator("label")
    @classmethod
    def _label_not_blank(cls, v: str) -> str:
        return _reject_blank(v, "Popisek pozice nesmí být prázdný")

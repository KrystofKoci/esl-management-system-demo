from pydantic import BaseModel, Field, field_validator, model_validator


def _reject_blank(v: str, message: str) -> str:
    v = v.strip()
    if not v:
        raise ValueError(message)
    return v


def _check_gps(lat: float | None, lng: float | None) -> None:
    if lat is not None and not -90 <= lat <= 90:
        raise ValueError("gps_lat musí být v rozsahu -90 až 90")
    if lng is not None and not -180 <= lng <= 180:
        raise ValueError("gps_lng musí být v rozsahu -180 až 180")


# max_length odpovídá délkám sloupců `stores` (app/models/store.py) — delší
# hodnota by jinak skončila na raw DB DataError/500 místo 422.
class StoreCreate(BaseModel):
    external_id: str | None = Field(default=None, max_length=100)
    name: str = Field(max_length=255)
    address: str = Field(default="", max_length=255)
    city: str = Field(default="", max_length=120)
    region: str | None = Field(default=None, max_length=120)   # 8A-2B-9B: volitelný; prázdné = Nezařazeno
    postal_code: str = Field(default="", max_length=20)
    gps_lat: float | None = None
    gps_lng: float | None = None

    @field_validator("name")
    @classmethod
    def _name_not_blank(cls, v: str) -> str:
        return _reject_blank(v, "Název prodejny nesmí být prázdný")

    @model_validator(mode="after")
    def _gps_in_range(self):
        _check_gps(self.gps_lat, self.gps_lng)
        return self


# Sloupce `stores`, které jsou v DB NOT NULL (a1b2c3d4e5f6) — explicitní `null`
# v PATCH by jinak prošel až na raw IntegrityError/500. Nullable sloupce
# (external_id, gps_lat, gps_lng) se naopak `null` smí vymazat.
_STORE_NOT_NULL_FIELDS = ("name", "address", "city", "postal_code", "is_active")


class StoreUpdate(BaseModel):
    external_id: str | None = Field(default=None, max_length=100)
    name: str | None = Field(default=None, max_length=255)
    address: str | None = Field(default=None, max_length=255)
    city: str | None = Field(default=None, max_length=120)
    region: str | None = Field(default=None, max_length=120)   # nullable: `null` region vymaže
    postal_code: str | None = Field(default=None, max_length=20)
    gps_lat: float | None = None
    gps_lng: float | None = None
    is_active: bool | None = None

    @field_validator("name")
    @classmethod
    def _name_not_blank(cls, v: str | None) -> str | None:
        return v if v is None else _reject_blank(v, "Název prodejny nesmí být prázdný")

    @model_validator(mode="after")
    def _no_null_for_required_and_gps_in_range(self):
        for field in _STORE_NOT_NULL_FIELDS:
            if field in self.model_fields_set and getattr(self, field) is None:
                raise ValueError(f"Pole '{field}' nesmí být null")
        _check_gps(self.gps_lat, self.gps_lng)
        return self


class StoreOut(BaseModel):
    id: str
    external_id: str | None
    name: str
    address: str
    city: str
    region: str | None = None
    postal_code: str
    gps_lat: float | None
    gps_lng: float | None
    is_active: bool
    # 8A-2B-8: odvozený health prodejny (status + počty gateway online / degraded / offline / unknown); jen čtení.
    hardware_health: dict | None = None
    # 8A-2B-11: režim prodejny vůči hardware (LIVE / SHADOW / PAUSED); mění se jen přes /api/stores/{id}/dispatch-mode.
    dispatch_mode: str = "LIVE"
    dispatch_mode_changed_at: str | None = None

    class Config:
        from_attributes = True

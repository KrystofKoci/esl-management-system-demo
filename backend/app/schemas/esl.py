import uuid

from pydantic import BaseModel, Field, field_validator

# SEC-PROD-4: meze proti nepřiměřenému renderu (CPU/RAM). Reálné ESL displeje: 1.5"–13.3"
# (typicky 152×152 až 1600×1200 px); 2560 px nechává rezervu pro velkoformátové cenovky.
DISPLAY_MIN_PX = 16
DISPLAY_MAX_PX = 2560
MAX_TEMPLATE_ELEMENTS = 100
MAX_FONT_SIZE = 300
MAX_STATIC_TEXT = 500


class ESLDeviceCreate(BaseModel):
    hardware_id: str
    manufacturer: str = "simulator"
    model: str = "SIM-1"
    adapter_type: str = "simulator"
    display_width: int = Field(default=296, ge=DISPLAY_MIN_PX, le=DISPLAY_MAX_PX)
    display_height: int = Field(default=128, ge=DISPLAY_MIN_PX, le=DISPLAY_MAX_PX)
    display_colors: list[str] = Field(default_factory=lambda: ["black", "white"])
    capabilities: dict = Field(default_factory=lambda: {
        "display": True, "colors": ["black", "white"], "qr": True,
        "barcode": True, "nfc": False, "led": False,
        "temperature_sensor": False, "battery": True, "ota": False,
    })
    # 8A-1B: typované UUID — neplatná hodnota = řízená 422 validace (dřív `uuid.UUID(str)` v routě = 500).
    store_id: uuid.UUID | None = None

    @field_validator("store_id", mode="before")
    @classmethod
    def _blank_store_id_means_not_supplied(cls, value):
        # Zpětná kompatibilita: dřívější `if payload.store_id:` bralo "" jako "nezadáno" (storeless).
        return None if isinstance(value, str) and not value.strip() else value


class ESLDeviceOut(BaseModel):
    id: str
    hardware_id: str
    manufacturer: str
    model: str
    adapter_type: str
    status: str
    battery_percentage: int | None
    last_seen: str | None = None
    store_id: str | None
    assigned_product_id: str | None
    desired_price: float | None
    actual_price: float | None
    sync_status: str
    last_error: str | None = None
    capabilities: dict
    # SEC-SIM-1: jen v detailu (GET /api/esl/{id}); list vrací vždy False.
    can_simulate: bool = False
    simulator_available: bool = False
    # E2E-2: read-only souhrn přiřazení — jen v detailu (GET /api/esl/{id}); list vrací None.
    store_name: str | None = None
    product_name: str | None = None
    shelf_position_id: str | None = None
    location_path: str | None = None
    template_mode: str | None = None            # AUTO (bez assigned_template) | FIXED
    render_template_name: str | None = None     # šablona posledního renderu
    render_template_role: str | None = None     # BASIC | PROMO | CUSTOM
    render_template_version: int | None = None
    # PERF-2B: souhrn přiřazeného produktu i v seznamu/lookupu (product_name výše) — UI už nedělá
    # GET /api/products/{id} pro každý řádek. Jen pole, která UI zobrazuje, žádný celý Product.
    product_ean: str | None = None
    # 8A-2B-5: autoritativní stav obsahu displeje (otisky jsou technický důkaz, ne tajemství).
    # sync_status / actual_price výše jsou jen kompatibilní projekce.
    display_sync_state: str = "UNKNOWN"
    desired_fingerprint: str | None = None
    desired_version: int = 0
    desired_changed_at: str | None = None
    confirmed_fingerprint: str | None = None
    confirmed_at: str | None = None
    confirmation_level: str = "NONE"
    # 8A-2B-6: administrativní stav vůči hardware (app/hardware/device_lifecycle.py). Nové zařízení
    # asynchronního providera se z registrace vrací jako PROVISIONING a do ACTIVE přejde později.
    lifecycle_status: str = "ACTIVE"
    # 8A-2B-11B: výjimky zákonných náležitostí cenovky (REFERENCE_MISSING = chybí podklad pro oznámení slevy,
    # UNIT_PRICE_MISSING = chybí údaj pro jednotkovou cenu, PRODUCE_INFO_MISSING = chybí údaj o původu / jakosti).
    price_compliance_issues: list[str] = []
    # 8A-2B-9: proč zařízení čeká — otevřená hardware operace v RETRY_WAIT / WAITING_CONNECTIVITY
    # ({kind, status, normalized_failure, failure_code, next_attempt_at, attempt_count, max_attempts}).
    # Jen v seznamu s `with_waiting=true`; jinak None.
    waiting_operation: dict | None = None

    class Config:
        from_attributes = True


class ESLDevicePage(BaseModel):
    """PERF-2B: stránka GET /api/esl — stejná konvence jako notifikace / events page."""
    items: list[ESLDeviceOut]
    total: int
    limit: int
    offset: int


class ESLAssignRequest(BaseModel):
    product_id: str
    # Typované UUID: neplatná hodnota = řízená 422 validace (dřív `uuid.UUID(str)` v routě = 500).
    template_id: uuid.UUID | None = None
    shelf_position_id: str | None = None

    @field_validator("template_id", mode="before")
    @classmethod
    def _blank_template_id_means_not_supplied(cls, value):
        # Zpětná kompatibilita: dřívější `if payload.template_id:` bralo "" jako "nezadáno".
        return None if isinstance(value, str) and not value.strip() else value


class ESLTemplateCreate(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    display_width: int = Field(default=296, ge=DISPLAY_MIN_PX, le=DISPLAY_MAX_PX)
    display_height: int = Field(default=128, ge=DISPLAY_MIN_PX, le=DISPLAY_MAX_PX)


class TemplateElement(BaseModel):
    type: str = Field(max_length=32)  # PRICE | PRODUCT_NAME | UNIT_PRICE | PROMOTION_PRICE | IMAGE | QR | BARCODE | TEXT | DATE | LOGO
    x: int = Field(ge=0, le=DISPLAY_MAX_PX)
    y: int = Field(ge=0, le=DISPLAY_MAX_PX)
    width: int = Field(ge=1, le=DISPLAY_MAX_PX)
    height: int = Field(ge=1, le=DISPLAY_MAX_PX)
    font: str = Field(default="default", max_length=64)
    size: int = Field(default=12, ge=1, le=MAX_FONT_SIZE)
    alignment: str = Field(default="left", max_length=16)
    data_binding: str | None = Field(default=None, max_length=100)  # např. "Product.currentPrice"
    visibility_condition: str | None = Field(default=None, max_length=100)  # např. "promotion.exists"
    static_text: str | None = Field(default=None, max_length=MAX_STATIC_TEXT)


class ESLTemplateVersionCreate(BaseModel):
    elements: list[TemplateElement] = Field(max_length=MAX_TEMPLATE_ELEMENTS)
    publish: bool = False

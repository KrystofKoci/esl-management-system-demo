// PROMO-3A6A: Campaign types — 1:1 s backend/app/schemas/campaign.py.
// Persisted vs. derived status (viz backend/app/services/campaign_service.py
// ::derived_campaign_status): DRAFT a CANCELLED se ukládají do DB beze změny;
// SCHEDULED se v DB neliší od ACTIVE/ENDED — ty jsou VÝHRADNĚ odvozené backendem
// z (persisted_status, starts_at, ends_at, now) při každém GET. Frontend
// `derived_status` pole nikdy sám nedopočítává (zadání PROMO-3A6A bod 8).
export type CampaignPersistedStatus = "DRAFT" | "SCHEDULED" | "CANCELLED";
export type CampaignDerivedStatus = "DRAFT" | "SCHEDULED" | "ACTIVE" | "ENDED" | "CANCELLED";
export type CampaignBackground = "WHITE" | "YELLOW" | "RED";

// GET /api/promotions/campaigns (list) i základ GET /{id} (detail) —
// odpovídá `CampaignOut` v app/schemas/campaign.py. List response NEobsahuje
// `stores`/`items` (jen počty) — viz `CampaignDetailOut` níže pro plný obsah.
export interface Campaign {
  id: string;
  name: string;
  persisted_status: CampaignPersistedStatus;
  derived_status: CampaignDerivedStatus;
  starts_at: string;
  ends_at: string;
  background: CampaignBackground;
  template_id: string | null;
  template_name: string | null;
  display_options: Record<string, unknown>;
  store_count: number;
  item_count: number;
  created_at: string;
  created_by: string | null;
  scheduled_at: string | null;
  scheduled_by: string | null;
  cancelled_at: string | null;
  cancelled_by: string | null;
  version: number;
}

// GET /api/promotions/campaigns/{id} — odpovídá `CampaignDetailOut` (rozšiřuje
// CampaignOut o `stores`/`items`, viz app/schemas/campaign.py).
export interface CampaignStore {
  store_id: string;
  name: string;
}

export interface CampaignItem {
  product_id: string;
  product_name: string;
  promo_price: number;
}

export interface CampaignDetail extends Campaign {
  stores: CampaignStore[];
  items: CampaignItem[];
}

// POST /api/promotions/campaigns/{id}/preview — odpovídá `CampaignPreviewOut`.
export interface CampaignTemplateSelection {
  mode: "FIXED" | "AUTO";
  template_id: string | null;
  template_name: string | null;
  valid: boolean;
}

export interface CampaignSamplePrice {
  product_id: string;
  product_name: string;
  base_price: number;
  promo_price: number;
  discount_percent: number | null;
}

export interface CampaignPreview {
  campaign_id: string;
  derived_status: CampaignDerivedStatus;
  affected_stores_count: number;
  affected_products_count: number;
  affected_devices_count: number;
  devices_supporting_background: number;
  devices_needing_background_fallback: number;
  validation_warnings: string[];
  template_selected: CampaignTemplateSelection;
  sample_prices: CampaignSamplePrice[];
}

// PROMO-3A6B: request payload pro PATCH /api/promotions/campaigns/{id} —
// odpovídá `CampaignUpdate` v app/schemas/campaign.py. Všechna pole jsou
// volitelná (partial update); `stores`/`items`, pokud přítomná, NAHRAZUJÍ
// celý seznam (ne add/remove verb) — viz backend komentář u CampaignUpdate.
export interface CampaignItemInput {
  product_id: string;
  promo_price: number;
}

export interface CampaignUpdatePayload {
  name?: string;
  starts_at?: string;
  ends_at?: string;
  background?: CampaignBackground;
  template_id?: string | null;
  display_options?: Record<string, unknown>;
  stores?: string[];
  items?: CampaignItemInput[];
  expected_version?: number;
}

// POST /api/promotions/campaigns/{id}/clone — odpovídá `CampaignCloneRequest`.
export interface CampaignCloneRequestPayload {
  name?: string | null;
}

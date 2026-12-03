const COLORS: Record<string, string> = {
  ONLINE: "bg-green-100 text-green-700",
  IN_SYNC: "bg-green-100 text-green-700",
  OFFLINE: "bg-gray-100 text-gray-600",
  LOW_BATTERY: "bg-amber-100 text-amber-700",
  ERROR: "bg-red-100 text-red-700",
  OUT_OF_SYNC: "bg-red-100 text-red-700",
  UPDATING: "bg-blue-100 text-blue-700",
  UNKNOWN: "bg-gray-100 text-gray-500",
  SUCCESS: "bg-green-100 text-green-700",
  FAILED: "bg-red-100 text-red-700",
  QUEUED: "bg-gray-100 text-gray-600",
  PROCESSING: "bg-blue-100 text-blue-700",
  RETRYING: "bg-amber-100 text-amber-700",
  // PROMO-3A6A: Campaign derived_status (viz backend derived_campaign_status) —
  // DRAFT/CANCELLED jsou persisted statusy, ACTIVE/SCHEDULED/ENDED jsou
  // backend-derived (nikdy se nepočítají na frontendu).
  DRAFT: "bg-gray-100 text-gray-600",
  SCHEDULED: "bg-blue-100 text-blue-700",
  ACTIVE: "bg-green-100 text-green-700",
  ENDED: "bg-gray-100 text-gray-500",
  CANCELLED: "bg-red-100 text-red-700",
  // STORE-UI-2: Store.is_active=false (ACTIVE výše sdílí zelenou).
  INACTIVE: "bg-gray-100 text-gray-500",
};

export default function StatusBadge({ status }: { status: string }) {
  const classes = COLORS[status] || "bg-gray-100 text-gray-600";
  return (
    <span className={`inline-block rounded-full px-2.5 py-0.5 text-xs font-medium ${classes}`}>
      {status}
    </span>
  );
}

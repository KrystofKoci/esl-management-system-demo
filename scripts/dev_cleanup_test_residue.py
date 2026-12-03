"""
8A-2B-8P: úklid testovacích residuí v DEV databázi. Jen DEV — nikdy produkce, nikdy bench / test / E2E.

    docker compose exec -T backend python - --dry-run [--write-ids SOUBOR] < scripts/dev_cleanup_test_residue.py
    docker compose exec -T backend python - --dry-run --ids-file SOUBOR    < scripts/dev_cleanup_test_residue.py
    docker compose exec -T backend python - --apply   --ids-file SOUBOR    < scripts/dev_cleanup_test_residue.py

    # 8A-2B-9: jeden nebo víc explicitních tenantů (demo topologie `demo-retail-*`, nebo libovolný jiný s potvrzením slugu)
    docker compose exec -T backend python - --dry-run --tenant-id UUID [--confirm-slug SLUG] < scripts/dev_cleanup_test_residue.py
    docker compose exec -T backend python - --apply   --tenant-id UUID [--confirm-slug SLUG] < scripts/dev_cleanup_test_residue.py

SOUBOR je cesta v kontejneru (./backend je připojený na /app), řádek = `tenant_id<TAB>slug`.
`--tenant-id` maže stejným postupem jako seznam z inventury; tenant, jehož slug nesedí na testovací ani demo vzor,
se smaže jen s `--confirm-slug` rovným jeho slugu (ochrana proti překlepu v UUID).

--dry-run   Inventura v READ ONLY transakci: testovací tenanty (slug podle vzorů, které zakládaly testy před
            oddělením testovací DB), počty řádků po tabulkách, co zůstává, kontroly vazeb. Nic nemění.
            `--write-ids` zapíše seznam tenant_id = inventuru pro `--apply`.
--apply     Smaže řádky VÝHRADNĚ podle tenant_id ze souboru inventury: jedna transakce, děti před rodiči (pořadí
            z cizích klíčů v katalogu). Idempotentní — tenant, který už neexistuje, se přeskočí.

Pojistky (fail closed, cokoliv z toho = nic se nesmaže):
  * ENVIRONMENT=development, databáze `esl_management` na hostu `db`,
  * každý mazaný tenant musí mít testovací slug; `demo` a vše, co na vzor nesedí, se nemaže nikdy,
  * žádný řádek mimo seznam nesmí odkazovat na mazaný řádek,
  * před COMMIT: počty řádků ostatních tenantů beze změny, žádný sirotčí cizí klíč, žádná cross-tenant vazba.
"""
import argparse
import hashlib
import re
import sys
from datetime import datetime, timezone

from sqlalchemy import text
from sqlalchemy.engine import make_url

from app.core.config import settings
from app.db.session import engine

TEST_SLUG = re.compile(
    r"^(test|rbac-test|um-test|rbac-other|tplsec-other|um-other|campaign-other|promo-other|pricing-other|other-tenant|"
    r"promo-sync|timeline-other|actor-other|life-other|pji-other|other)-[0-9a-f]{8}$")
# 8A-2B-9: tenant demo topologie (scripts/seed_demo_topology.py) — smí se mazat stejným skriptem podle tenant_id.
DEMO_SLUG = re.compile(r"^demo-retail-[a-z0-9][a-z0-9-]*$")
PROTECTED = ("demo",)
IDS = "(SELECT id FROM _cleanup_ids)"


def slug_group(slug: str, confirmed: set) -> str | None:
    """Proč se tenant smí smazat: testovací vzor, demo topologie, nebo výslovně potvrzený slug. None = nesmí."""
    if slug in PROTECTED:
        return None
    match = TEST_SLUG.match(slug)
    if match:
        return f"{match.group(1)}-<hex8>"
    if DEMO_SLUG.match(slug):
        return "demo-retail-*"
    return f"potvrzeno: {slug}" if slug in confirmed else None


def say(message: str = "") -> None:
    print(f"[cleanup] {message}" if message else "", flush=True)


def refuse(message: str) -> None:
    print(f"[cleanup] ODMÍTNUTO: {message}", file=sys.stderr, flush=True)
    sys.exit(3)


def q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def scalar(conn, sql: str) -> int:
    return conn.execute(text(sql)).scalar()


def catalog(conn) -> tuple[set, list]:
    tenant_tables = {row[0] for row in conn.execute(text(
        "SELECT c.table_name FROM information_schema.columns c JOIN information_schema.tables t USING (table_schema, table_name) "
        "WHERE c.table_schema = 'public' AND c.column_name = 'tenant_id' AND t.table_type = 'BASE TABLE'"))}
    fks = conn.execute(text("""
        SELECT c.conname AS name, c.conrelid::regclass::text AS child, c.confrelid::regclass::text AS parent,
               (SELECT array_agg(a.attname::text ORDER BY k.ord) FROM unnest(c.conkey) WITH ORDINALITY k(attnum, ord)
                  JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum) AS child_cols,
               (SELECT array_agg(a.attname::text ORDER BY k.ord) FROM unnest(c.confkey) WITH ORDINALITY k(attnum, ord)
                  JOIN pg_attribute a ON a.attrelid = c.confrelid AND a.attnum = k.attnum) AS parent_cols
        FROM pg_constraint c WHERE c.contype = 'f' AND c.connamespace = 'public'::regnamespace ORDER BY 2, 1""")).all()
    return tenant_tables, fks


def join_on(fk) -> str:
    return " AND ".join(f"c.{q(child)} = p.{q(parent)}" for child, parent in zip(fk.child_cols, fk.parent_cols))


class Plan:
    """Které tabulky se mažou, jakou podmínkou a v jakém pořadí."""

    def __init__(self, tenant_tables: set, fks: list):
        self.tenant_tables, self.fks = tenant_tables, fks
        # Tabulky bez tenant_id, které visí na tenantových řádcích (role_permissions, user_stores).
        self.links: dict = {}
        for fk in fks:
            if fk.child not in tenant_tables and fk.child != "tenants" and fk.parent in tenant_tables and len(fk.child_cols) == 1:
                self.links.setdefault(fk.child, []).append(fk)
        self.tables = self._order()

    def scope(self, table: str, alias: str = "", *, inside: bool = True) -> str:
        """Podmínka "řádek patří mazaným tenantům" (inside=False: prokazatelně patří jinému tenantu)."""
        prefix = f"{alias}." if alias else ""
        member = "IN" if inside else "NOT IN"
        if table == "tenants":
            return f"{prefix}id {member} {IDS}"
        if table in self.tenant_tables:
            return f"{prefix}tenant_id {member} {IDS}"
        return "(" + " OR ".join(
            f"{prefix}{q(fk.child_cols[0])} IN (SELECT {q(fk.parent_cols[0])} FROM {q(fk.parent)} WHERE tenant_id {member} {IDS})"
            for fk in self.links[table]) + ")"

    def _order(self) -> list:
        nodes = self.tenant_tables | set(self.links) | {"tenants"}
        children = {node: set() for node in nodes}
        for fk in self.fks:
            if fk.child in nodes and fk.parent in nodes and fk.child != fk.parent:
                children[fk.parent].add(fk.child)
        order, done = [], set()
        while len(done) < len(nodes):
            ready = sorted(node for node in nodes - done if children[node] <= done)
            if not ready:
                refuse(f"cyklus v cizích klíčích: {sorted(nodes - done)}")
            order += ready
            done |= set(ready)
        return order


def integrity(conn, plan: Plan) -> tuple[int, int]:
    """(sirotčí cizí klíče, cross-tenant vazby) přes VŠECHNY cizí klíče schématu — dotazem, ne předpokladem."""
    orphans = cross = 0
    for fk in plan.fks:
        filled = " AND ".join(f"c.{q(col)} IS NOT NULL" for col in fk.child_cols)
        orphans += scalar(conn, f"SELECT count(*) FROM {q(fk.child)} c WHERE {filled} AND NOT EXISTS "
                                f"(SELECT 1 FROM {q(fk.parent)} p WHERE {join_on(fk)})")
        if fk.child in plan.tenant_tables and fk.parent in plan.tenant_tables:
            cross += scalar(conn, f"SELECT count(*) FROM {q(fk.child)} c JOIN {q(fk.parent)} p ON {join_on(fk)} "
                                  f"WHERE c.tenant_id <> p.tenant_id")
    return orphans, cross


def external_references(conn, plan: Plan) -> list:
    """Řádky MIMO seznam, které odkazují na mazaný řádek (nesmí existovat)."""
    found = []
    for fk in plan.fks:
        if fk.parent in plan.tables and fk.child not in plan.tables:
            refuse(f"tabulka {fk.child} odkazuje na {fk.parent}, ale plán mazání ji nezná ({fk.name})")
        if fk.parent not in plan.tables or fk.parent == "tenants":
            continue
        count = scalar(conn, f"SELECT count(*) FROM {q(fk.child)} c JOIN {q(fk.parent)} p ON {join_on(fk)} "
                             f"WHERE {plan.scope(fk.parent, 'p')} AND NOT {plan.scope(fk.child, 'c')}")
        if count:
            found.append((fk.name, fk.child, fk.parent, count))
    for table in plan.links:   # vazební řádek mezi mazaným a ponechaným tenantem
        count = scalar(conn, f"SELECT count(*) FROM {q(table)} WHERE {plan.scope(table)} AND {plan.scope(table, inside=False)}")
        if count:
            found.append(("mixed-tenant link", table, "-", count))
    return found


def main() -> int:
    parser = argparse.ArgumentParser(description="8A-2B-8P: úklid testovacích residuí v DEV DB")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--apply", action="store_true")
    parser.add_argument("--ids-file", help="soubor inventury (tenant_id<TAB>slug); pro --apply povinný")
    parser.add_argument("--write-ids", help="--dry-run: zapiš inventuru do souboru")
    parser.add_argument("--tenant-id", action="append", default=[], metavar="UUID",
                        help="8A-2B-9: explicitní tenant ke smazání (lze opakovat); místo --ids-file")
    parser.add_argument("--confirm-slug", action="append", default=[], metavar="SLUG",
                        help="8A-2B-9: přesný slug tenantu z --tenant-id, který nesedí na testovací ani demo vzor")
    args = parser.parse_args()
    if args.tenant_id and args.ids_file:
        refuse("--tenant-id a --ids-file nejdou kombinovat")
    if args.apply and not (args.ids_file or args.tenant_id):
        refuse("--apply vyžaduje --ids-file (seznam tenant_id z inventury) nebo --tenant-id")
    if args.write_ids and (args.apply or args.ids_file or args.tenant_id):
        refuse("--write-ids jde jen s --dry-run bez --ids-file a --tenant-id")
    if args.confirm_slug and not args.tenant_id:
        refuse("--confirm-slug má smysl jen s --tenant-id")
    confirmed = set(args.confirm_slug)

    url = make_url(settings.DATABASE_URL)
    if settings.ENVIRONMENT.strip().lower() != "development" or url.host != "db" or url.database != "esl_management":
        refuse(f"jen DEV (ENVIRONMENT=development, db/esl_management); je {settings.ENVIRONMENT}, {url.host}/{url.database}")
    say(f"režim: {'APPLY' if args.apply else 'DRY-RUN (read only)'}   databáze: {url.host}/{url.database}   "
        f"čas: {datetime.now(timezone.utc).isoformat(timespec='seconds')}")

    with engine.connect() as conn:
        tenants ={str(row.id): row.slug for row in conn.execute(text("SELECT id, slug FROM tenants"))}
        if args.ids_file:
            with open(args.ids_file, encoding="utf-8") as handle:
                listed = [line.split("\t")[0].strip() for line in handle if line.strip() and not line.startswith("#")]
            say(f"seznam z inventury: {args.ids_file} ({len(listed)} tenant_id)")
        elif args.tenant_id:
            listed = [tenant_id.strip().lower() for tenant_id in args.tenant_id]
            say(f"explicitní tenant_id: {', '.join(listed)}")
        else:
            listed = sorted(tenant_id for tenant_id, slug in tenants.items() if TEST_SLUG.match(slug) and slug not in PROTECTED)
        ids = sorted(set(listed) & set(tenants))
        bad = [(tenant_id, tenants[tenant_id]) for tenant_id in ids if slug_group(tenants[tenant_id], confirmed) is None]
        if bad:
            refuse(f"seznam obsahuje tenanty, které nejsou testovací, demo ani potvrzené (--confirm-slug): {bad[:5]}")
        # Potvrzený slug, který patří JINÉMU existujícímu tenantu než zadanému, je překlep v UUID. Slug tenantu,
        # který už neexistuje, překlep není — opakovaný běh po smazání má projít a smazat 0 řádků.
        mismatched = (confirmed - {tenants[tenant_id] for tenant_id in ids}) & set(tenants.values())
        if mismatched:
            refuse(f"--confirm-slug patří tenantu, který není v seznamu: {sorted(mismatched)}")
        kept = sorted(slug for tenant_id, slug in tenants.items() if tenant_id not in set(ids))
        say(f"tenantů v DB: {len(tenants)}   k smazání: {len(ids)}   v seznamu, ale už neexistují: {len(set(listed)) - len(ids)}   "
            f"zůstává: {len(kept)}")
        say(f"sha256 seznamu k smazání: {hashlib.sha256(chr(10).join(ids).encode()).hexdigest()}")
        prefixes: dict = {}
        for tenant_id in ids:
            prefix = slug_group(tenants[tenant_id], confirmed)
            prefixes[prefix] = prefixes.get(prefix, 0) + 1
        for prefix, count in sorted(prefixes.items(), key=lambda item: -item[1]):
            say(f"  vzor {prefix:22s} {count:6d}")
        for slug in kept[:50]:
            reason = "chráněný" if slug in PROTECTED else (
                "testovací vzor mimo seznam" if TEST_SLUG.match(slug) else
                "demo topologie mimo seznam" if DEMO_SLUG.match(slug) else "nelze jednoznačně přiřadit k testům")
            say(f"  ZŮSTÁVÁ {slug} ({reason})")
        if len(kept) > 50:
            say(f"  ZŮSTÁVÁ … a dalších {len(kept) - 50}")

        # Seznam jako dočasná tabulka spojení (jediný zápis, který smí proběhnout i při --dry-run); vše další je
        # jedna transakce — při --dry-run READ ONLY.
        conn.execute(text("CREATE TEMP TABLE _cleanup_ids (id uuid PRIMARY KEY)"))
        if ids:
            conn.execute(text("INSERT INTO _cleanup_ids (id) VALUES (:id)"), [{"id": tenant_id} for tenant_id in ids])
        conn.commit()
        if args.dry_run:
            conn.execute(text("SET TRANSACTION READ ONLY"))
        plan = Plan(*catalog(conn))

        external = external_references(conn, plan)
        for name, child, parent, count in external:
            say(f"  VAZBA ZVENČÍ: {child} -> {parent} ({name}): {count} řádků")
        orphans, cross = integrity(conn, plan)
        say(f"kontroly před: vazby zvenčí na mazané řádky = {len(external)}, sirotčí FK = {orphans}, cross-tenant vazby = {cross}")
        if external:
            refuse("na mazané řádky odkazují řádky jiných tenantů")

        say(f"{'tabulka':30s} {'celkem':>8s} {'smazat':>8s} {'zůstane':>8s}")
        before, total_scope = {}, 0
        for table in plan.tables:
            total = scalar(conn, f"SELECT count(*) FROM {q(table)}")
            scope = scalar(conn, f"SELECT count(*) FROM {q(table)} WHERE {plan.scope(table)}")
            before[table] = (total, scope)
            total_scope += scope
            say(f"{table:30s} {total:8d} {scope:8d} {total - scope:8d}")
        say(f"{'CELKEM':30s} {sum(total for total, _ in before.values()):8d} {total_scope:8d}")

        if args.write_ids:
            with open(args.write_ids, "w", encoding="utf-8") as handle:
                handle.write(f"# 8A-2B-8P inventura testovacích tenantů v DEV, {datetime.now(timezone.utc).isoformat(timespec='seconds')}\n")
                handle.write("# tenant_id\tslug\n")
                handle.writelines(f"{tenant_id}\t{tenants[tenant_id]}\n" for tenant_id in ids)
            say(f"inventura zapsána: {args.write_ids} ({len(ids)} řádků)")

        if args.dry_run:
            conn.rollback()
            say("DRY-RUN: nic se nezměnilo")
            return 0

        deleted = 0
        for table in plan.tables:
            count = conn.execute(text(f"DELETE FROM {q(table)} WHERE {plan.scope(table)}")).rowcount
            deleted += count
            if count != before[table][1]:
                conn.rollback()
                refuse(f"{table}: smazáno {count}, inventura čekala {before[table][1]} — ROLLBACK")
            if count:
                say(f"DELETE {table:30s} {count:8d}")
        for table in plan.tables:
            left = scalar(conn, f"SELECT count(*) FROM {q(table)}")
            if left != before[table][0] - before[table][1]:
                conn.rollback()
                refuse(f"{table}: po smazání {left} řádků, čekáno {before[table][0] - before[table][1]} — ROLLBACK")
        orphans, cross = integrity(conn, plan)
        protected_left = scalar(conn, "SELECT count(*) FROM tenants WHERE slug = ANY(ARRAY[" + ", ".join(f"'{slug}'" for slug in PROTECTED) + "])")
        say(f"kontroly po (před COMMIT): sirotčí FK = {orphans}, cross-tenant vazby = {cross}, chráněných tenantů = {protected_left}")
        if orphans or cross or protected_left != sum(1 for slug in tenants.values() if slug in PROTECTED):
            conn.rollback()
            refuse("kontrola po smazání neprošla — ROLLBACK")
        conn.commit()
        say(f"COMMIT: smazáno {deleted} řádků, {len(ids)} tenantů; zbývá tenantů {len(tenants) - len(ids)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

import uuid

from sqlalchemy.orm import Session

from app.models.tenant import Tenant
from app.models.product import Product
from app.models.auth import Role, User, Permission, PermissionCode, RoleName
from app.core.security import hash_password


def test_tenant_isolation_products(db: Session, tenant):
    # Slug musí být per-běh unikátní (stejně jako u fixtury `tenant` v
    # conftest.py) — `tenants.slug` má DB unique constraint (uq_tenants_slug)
    # a testovací řádky se mezi pytest běhy NEMAŽOU (viz poznámka u fixtury
    # `db` v conftest.py), takže pevná hodnota by při druhém spuštění vždy
    # spadla na duplicate key.
    other_tenant = Tenant(name="Other Tenant", slug=f"other-tenant-{uuid.uuid4().hex[:8]}")
    db.add(other_tenant)
    db.commit()
    db.refresh(other_tenant)

    p1 = Product(tenant_id=tenant.id, name="Tenant A product", base_price=10)
    p2 = Product(tenant_id=other_tenant.id, name="Tenant B product", base_price=20)
    db.add_all([p1, p2])
    db.commit()

    # Klíčová vlastnost: query filtrovaná podle tenant_id nikdy nevrátí data jiného tenanta,
    # bez ohledu na to, jaké ID by útočník poslal v URL.
    tenant_a_products = db.query(Product).filter(Product.tenant_id == tenant.id).all()
    names = {p.name for p in tenant_a_products}
    assert "Tenant A product" in names
    assert "Tenant B product" not in names


def test_read_only_role_has_no_write_permissions(db: Session, tenant):
    # Stejný důvod jako u `other_tenant.slug` výše — `permissions.code` má DB
    # unique constraint (uq_permissions_code) a řádek z předchozího běhu
    # zůstává v DB, takže pevný suffix "-test" by při opakovaném spuštění
    # vždy spadl na duplicate key.
    read_perm = Permission(code=f"{PermissionCode.PRODUCT_READ.value}-test-{uuid.uuid4().hex[:8]}")
    db.add(read_perm)
    db.commit()
    db.refresh(read_perm)

    role = Role(tenant_id=tenant.id, name=RoleName.READ_ONLY.value)
    role.permissions = [read_perm]
    db.add(role)
    db.commit()
    db.refresh(role)

    codes = {p.code for p in role.permissions}
    assert PermissionCode.PRICE_WRITE.value not in codes
    assert PermissionCode.PRODUCT_WRITE.value not in codes


def test_store_manager_limited_to_assigned_stores(db: Session, tenant, tenant_admin_role, store):
    from app.models.store import Store

    other_store = Store(tenant_id=tenant.id, name="Other Store")
    db.add(other_store)
    db.commit()
    db.refresh(other_store)

    manager_role = Role(tenant_id=tenant.id, name=RoleName.STORE_MANAGER.value)
    db.add(manager_role)
    db.commit()
    db.refresh(manager_role)

    manager = User(
        tenant_id=tenant.id, email="manager@test.local", hashed_password=hash_password("x"),
        role_id=manager_role.id, is_active=True,
    )
    manager.stores = [store]
    db.add(manager)
    db.commit()
    db.refresh(manager)

    allowed_ids = {s.id for s in manager.stores}
    assert store.id in allowed_ids
    assert other_store.id not in allowed_ids

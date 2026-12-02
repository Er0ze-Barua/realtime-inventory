import uuid
from locust import HttpUser, between, events, task

SHARED_ITEM_ID: int | None = None
SUPPLIER_TOKEN: str | None = None


@events.test_start.add_listener
def setup_load_test(environment, **kwargs):
    global SHARED_ITEM_ID, SUPPLIER_TOKEN
    import httpx

    base_url = environment.host or "http://127.0.0.1:8000"
    sup_user = f"load_sup_{uuid.uuid4().hex[:8]}"
    password = "loadtestpassword"

    with httpx.Client(base_url=base_url, timeout=10.0) as client:
        reg_res = client.post(
            "/auth/register",
            json={"username": sup_user, "password": password, "role": "supplier"},
        )
        reg_res.raise_for_status()

        login_res = client.post(
            "/auth/login",
            json={"username": sup_user, "password": password},
        )
        login_res.raise_for_status()
        data = login_res.json()
        SUPPLIER_TOKEN = data.get("access_token") or data.get("token")

        item_res = client.post(
            "/inventory",
            headers={"Authorization": f"Bearer {SUPPLIER_TOKEN}"},
            json={
                "sku": f"LOAD-{uuid.uuid4().hex[:6]}",
                "name": "Load Test GPU",
                "quantity": 500,
            },
        )
        item_res.raise_for_status()
        body = item_res.json()
        SHARED_ITEM_ID = body.get("id") or body.get("inventory_id")


class InventoryMixedUser(HttpUser):
    wait_time = between(0.1, 0.4)
    shop_token: str | None = None

    def on_start(self):
        shop_user = f"load_shop_{uuid.uuid4().hex[:8]}"
        password = "loadtestpassword"
        self.client.post(
            "/auth/register",
            json={"username": shop_user, "password": password, "role": "shop"},
            name="POST /auth/register",
        )
        login = self.client.post(
            "/auth/login",
            json={"username": shop_user, "password": password},
            name="POST /auth/login",
        )
        if login.status_code == 200:
            data = login.json()
            self.shop_token = data.get("access_token") or data.get("token")

    @task(5)
    def read_catalog(self):
        with self.client.get("/catalog", name="GET /catalog", catch_response=True) as resp:
            if resp.status_code == 200:
                resp.success()
            else:
                resp.failure(f"Unexpected status {resp.status_code}: {resp.text}")

    @task(3)
    def place_order(self):
        if not SHARED_ITEM_ID or not self.shop_token:
            return
        headers = {
            "Authorization": f"Bearer {self.shop_token}",
            "Idempotency-Key": str(uuid.uuid4()),
        }
        with self.client.post(
            "/orders",
            json={"inventory_id": SHARED_ITEM_ID, "quantity": 1},
            headers=headers,
            name="POST /orders",
            catch_response=True,
        ) as resp:
            if resp.status_code in (200, 201, 409):
                resp.success()
            else:
                resp.failure(f"Unexpected status {resp.status_code}: {resp.text}")

    @task(1)
    def supplier_restock_and_ticket(self):
        if not SUPPLIER_TOKEN or not SHARED_ITEM_ID:
            return
        headers = {"Authorization": f"Bearer {SUPPLIER_TOKEN}"}
        with self.client.patch(
            f"/inventory/{SHARED_ITEM_ID}/stock",
            json={"delta": 500},
            headers=headers,
            name="PATCH /inventory/{inventory_id}/stock",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                resp.success()
            else:
                resp.failure(f"Unexpected status {resp.status_code}: {resp.text}")

        with self.client.post(
            "/supplier/stream-ticket",
            headers=headers,
            name="POST /supplier/stream-ticket",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                resp.success()
            else:
                resp.failure(f"Unexpected status {resp.status_code}: {resp.text}")
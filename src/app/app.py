from flask import Flask, request, jsonify
from sqlalchemy import create_engine, text
import os

app = Flask(__name__)

# -----------------------------
# CONFIG POSTGRES
# -----------------------------
PG_HOST = os.environ.get("POSTGRES_HOST", "postgres_oltp")
PG_PORT = os.environ.get("POSTGRES_PORT", "5432")
PG_DB = os.environ.get("POSTGRES_DB", "shop")
PG_USER = os.environ.get("POSTGRES_USER", "debezium")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "dbzpass")


DB_URI = f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DB}"
engine = create_engine(DB_URI, echo=False, future=True)

@app.route("/")
def index():
    return "Demo Web bán hàng - PostgreSQL OLTP"


# ----------------------------------------------------------------------
# 1️⃣ TẠO CUSTOMER
# ----------------------------------------------------------------------
@app.route("/create_customer", methods=["POST"])
def create_customer():
    data = request.json
    email = data.get("email")
    name = data.get("name")

    if not email or not name:
        return jsonify({"error": "missing customer fields"}), 400

    with engine.begin() as conn:
        res = conn.execute(
            text("""
                INSERT INTO customers (email, name)
                VALUES (:email, :name)
                RETURNING id
            """),
            {"email": email, "name": name}
        )
        customer_id = res.scalar()

    return jsonify({"customer_id": customer_id, "email": email, "name": name})


# ----------------------------------------------------------------------
# 2️⃣ TẠO PRODUCT
# ----------------------------------------------------------------------
@app.route("/create_product", methods=["POST"])
def create_product():
    data = request.json
    sku = data.get("sku")
    name = data.get("name")
    price = data.get("price")

    if not sku or not name or price is None:
        return jsonify({"error": "missing product fields"}), 400

    with engine.begin() as conn:
        res = conn.execute(
            text("""
                INSERT INTO products (sku, name, price)
                VALUES (:sku, :name, :price)
                RETURNING id
            """),
            {"sku": sku, "name": name, "price": price}
        )
        product_id = res.scalar()

    return jsonify({
        "product_id": product_id,
        "sku": sku,
        "name": name,
        "price": price
    })


# ----------------------------------------------------------------------
# 3️⃣ TẠO ORDER
# ----------------------------------------------------------------------
@app.route("/create_order", methods=["POST"])
def create_order():
    data = request.json
    customer_id = data.get("customer_id")
    items = data.get("items", [])

    if not customer_id or not items:
        return jsonify({"error": "missing fields"}), 400

    with engine.begin() as conn:
        total = 0

        # Tính tổng tiền
        for it in items:
            pid = it["product_id"]
            qty = int(it.get("quantity", 1))
            price = conn.execute(
                text("SELECT price FROM products WHERE id = :pid"),
                {"pid": pid}
            ).scalar()

            if price is None:
                return jsonify({"error": f"Product {pid} not found"}), 404

            total += float(price) * qty

        # Tạo order
        res = conn.execute(
            text("""
                INSERT INTO orders (customer_id, total_amount, status)
                VALUES (:cid, :total, 'NEW')
                RETURNING id
            """),
            {"cid": customer_id, "total": total}
        )
        order_id = res.scalar()

        # Thêm items
        for it in items:
            pid = it["product_id"]
            qty = int(it.get("quantity", 1))
            price = conn.execute(
                text("SELECT price FROM products WHERE id = :pid"),
                {"pid": pid}
            ).scalar()

            conn.execute(
                text("""
                    INSERT INTO order_items (order_id, product_id, quantity, price)
                    VALUES (:oid, :pid, :qty, :price)
                """),
                {"oid": order_id, "pid": pid, "qty": qty, "price": price}
            )

    return jsonify({"order_id": order_id, "total": total})


# ----------------------------------------------------------------------
# RUN
# ----------------------------------------------------------------------
if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)

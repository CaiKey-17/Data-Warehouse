-- Tạo database
CREATE DATABASE shop;

\c shop

-- Tạo bảng OLTP
CREATE TABLE customers (
    id BIGSERIAL PRIMARY KEY,
    email VARCHAR(255) UNIQUE,
    name VARCHAR(255),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE products (
    id BIGSERIAL PRIMARY KEY,
    sku VARCHAR(50),
    name VARCHAR(255),
    price DOUBLE PRECISION,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE orders (
    id BIGSERIAL PRIMARY KEY,
    customer_id BIGINT REFERENCES customers(id),
    total_amount DOUBLE PRECISION,
    status VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE order_items (
    id BIGSERIAL PRIMARY KEY,
    order_id BIGINT REFERENCES orders(id),
    product_id BIGINT REFERENCES products(id),
    quantity INT,
    price DOUBLE PRECISION,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);





INSERT INTO customers (email, name) VALUES
('alice@example.com', 'Alice'),
('bob@example.com', 'Bob'),
('charlie@example.com', 'Charlie'),
('david@example.com', 'David'),
('eve@example.com', 'Eve');

INSERT INTO products (sku, name, price) VALUES
('P001', 'Ao thun', 120.0),
('P002', 'Quan jean', 250.5),
('P003', 'Giay The Thao', 500.0),
('P004', 'Ao So Mi', 300.0),
('P005', 'Quan Tay', 350.0);


INSERT INTO orders (customer_id, total_amount, status) VALUES
(1, 370.0, 'Pending'),
(2, 750.5, 'Completed'),
(3, 500.0, 'Cancelled'),
(4, 1200.0, 'Completed'),
(5, 300.0, 'Pending');


INSERT INTO order_items (order_id, product_id, quantity, price) VALUES
(1, 1, 1, 120.0),
(1, 2, 1, 250.0),
(2, 2, 2, 250.5),
(2, 3, 1, 500.0),
(3, 3, 1, 500.0),
(4, 4, 2, 300.0),
(4, 5, 2, 350.0),
(5, 4, 1, 300.0);




-- User Debezium và publication
-- CREATE USER debezium WITH REPLICATION LOGIN PASSWORD 'dbzpass';
CREATE PUBLICATION shop_pub FOR ALL TABLES;








CREATE TABLE orders (
    order_id   INT PRIMARY KEY,
    user_id    INT            NOT NULL,
    amount     NUMERIC(10, 2) NOT NULL,
    created_at DATE           NOT NULL
);

INSERT INTO orders (order_id, user_id, amount, created_at)
SELECT g, 100 + g, (500 + g * 37 % 4500)::NUMERIC(10, 2), DATE '2026-11-30'
FROM generate_series(1, 20) AS g;

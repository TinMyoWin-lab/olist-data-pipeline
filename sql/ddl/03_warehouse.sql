CREATE SCHEMA IF NOT EXISTS dw;

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key INT PRIMARY KEY,
    full_date DATE NOT NULL UNIQUE,
    year SMALLINT,
    quarter SMALLINT,
    month SMALLINT,
    month_name VARCHAR(10),
    day_name VARCHAR(10),
    is_weekend BOOLEAN
);

CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_key INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id VARCHAR(32) NOT NULL UNIQUE,
    customer_unique_id VARCHAR(32),
    zip_code_prefix VARCHAR(5),
    city VARCHAR(100),
    state CHAR(2)
);

CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_key INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id VARCHAR(32) NOT NULL UNIQUE,
    category_pt VARCHAR(100),
    category_en VARCHAR(100),
    weight_g INT,
    photos_qty INT
);

CREATE TABLE IF NOT EXISTS dw.dim_seller (
    seller_key INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    seller_id VARCHAR(32) NOT NULL UNIQUE,
    zip_code_prefix VARCHAR(5),
    city VARCHAR(100),
    state CHAR(2)
);

CREATE TABLE IF NOT EXISTS dw.dim_payment_type (
    payment_type_key INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payment_type TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dw.fact_order_items (
    order_id VARCHAR(32) NOT NULL,
    order_item_id SMALLINT NOT NULL,
    customer_key INT NOT NULL REFERENCES dw.dim_customer(customer_key),
    product_key INT NOT NULL REFERENCES dw.dim_product(product_key),
    seller_key INT NOT NULL REFERENCES dw.dim_seller(seller_key),
    purchase_date_key INT NOT NULL REFERENCES dw.dim_date(date_key),
    delivered_date_key INT NOT NULL REFERENCES dw.dim_date(date_key),
    estimated_date_key INT NOT NULL REFERENCES dw.dim_date(date_key),
    order_status VARCHAR(20),
    price NUMERIC(10,2),
    freight_value NUMERIC(10,2),
    PRIMARY KEY (order_id, order_item_id)
);

CREATE TABLE IF NOT EXISTS dw.fact_reviews (
    review_id VARCHAR(32) NOT NULL,
    order_id VARCHAR(32) NOT NULL,
    customer_key INT NOT NULL REFERENCES dw.dim_customer(customer_key),
    review_date_key INT NOT NULL REFERENCES dw.dim_date(date_key),
    review_score SMALLINT CHECK (review_score BETWEEN 1 AND 5),
    PRIMARY KEY (review_id, order_id)
);

CREATE TABLE IF NOT EXISTS dw.fact_payments (
    order_id VARCHAR(32) NOT NULL,
    payment_sequential INT NOT NULL,
    customer_key INT NOT NULL REFERENCES dw.dim_customer(customer_key),
    purchase_date_key INT NOT NULL REFERENCES dw.dim_date(date_key),
    payment_type_key INT NOT NULL REFERENCES dw.dim_payment_type(payment_type_key),
    payment_installments INT,
    payment_value NUMERIC(10,2),
    PRIMARY KEY (order_id, payment_sequential)
);

INSERT INTO dw.dim_date (date_key, full_date, month_name, day_name)
VALUES (-1, DATE '1900-01-01', 'Unknown', 'Unknown')
ON CONFLICT (date_key) DO NOTHING;

INSERT INTO dw.dim_customer (customer_key, customer_id, city, state)
OVERRIDING SYSTEM VALUE VALUES (-1, 'UNKNOWN', 'Unknown', '??')
ON CONFLICT (customer_key) DO NOTHING;

INSERT INTO dw.dim_product (product_key, product_id, category_en)
OVERRIDING SYSTEM VALUE VALUES (-1, 'UNKNOWN', 'Unknown')
ON CONFLICT (product_key) DO NOTHING;

INSERT INTO dw.dim_seller (seller_key, seller_id, city, state)
OVERRIDING SYSTEM VALUE VALUES (-1, 'UNKNOWN', 'Unknown', '??')
ON CONFLICT (seller_key) DO NOTHING;

INSERT INTO dw.dim_payment_type (payment_type_key, payment_type)
OVERRIDING SYSTEM VALUE VALUES (-1, 'UNKNOWN')
ON CONFLICT (payment_type_key) DO NOTHING;

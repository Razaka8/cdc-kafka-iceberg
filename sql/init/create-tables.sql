-- Création du schéma
CREATE SCHEMA IF NOT EXISTS ecommerce;

-- Table des commandes
CREATE TABLE ecommerce.orders (
    order_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50),
    order_date TIMESTAMP,
    status VARCHAR(20),
    total_amount DECIMAL(10, 2),
    payment_method VARCHAR(20),
    shipping_address TEXT,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

-- Configuration pour CDC
ALTER TABLE ecommerce.orders REPLICA IDENTITY FULL;


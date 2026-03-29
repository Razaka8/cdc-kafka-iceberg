-- ========================================
-- VAGUE 1 : Insertion initiale 
-- ========================================

INSERT INTO ecommerce.orders (order_id, customer_id, order_date, status, total_amount, payment_method, shipping_address) VALUES
-- Commandes valides
('ORD-001', 'CUST-101', '2024-01-15 10:30:00', 'completed', 150.00, 'credit_card', '123 Main St, Paris'),
('ORD-002', 'CUST-102', '2024-01-15 11:45:00', 'shipped', 299.99, 'paypal', '456 Oak Ave, Lyon'),
('ORD-003', 'CUST-103', '2024-01-16 09:15:00', 'pending', 75.50, 'credit_card', '789 Elm St, Marseille'),
('ORD-004', 'CUST-101', '2024-01-16 14:20:00', 'completed', 420.00, 'bank_transfer', '123 Main St, Paris'),

-- Commandes avec problèmes (à nettoyer)
('ORD-005', 'CUST-104', '2024-01-17 08:00:00', 'pending', NULL, 'credit_card', NULL),  -- Montant NULL
('ORD-006', NULL, '2024-01-17 10:00:00', 'cancelled', 89.99, 'paypal', '321 Pine Rd, Nice'),  -- Customer NULL
('ORD-007', 'CUST-105', '2024-01-18 12:00:00', 'SHIPPED', 199.99, 'Credit Card', '654 Maple Dr, Toulouse'),  -- Incohérence casse

-- Doublons potentiels (même client, même jour, montant proche)
('ORD-008', 'CUST-106', '2024-01-19 15:30:00', 'completed', 100.00, 'credit_card', '111 First St, Bordeaux'),
('ORD-008-DUP', 'CUST-106', '2024-01-19 15:31:00', 'completed', 100.00, 'credit_card', '111 First St, Bordeaux'),

-- Commande future (erreur de saisie)
('ORD-010', 'CUST-107', '2025-12-31 23:59:00', 'pending', 500.00, 'credit_card', '222 Second Ave, Nantes');
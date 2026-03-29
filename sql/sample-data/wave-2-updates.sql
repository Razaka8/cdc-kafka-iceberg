-- ========================================
--  VAGUE 2 : Modifications et nouvelles commandes
-- ========================================

-- 1. UPDATE : Changement de statut (shipped → delivered)
UPDATE ecommerce.orders 
SET status = 'delivered', updated_at = NOW() 
WHERE order_id = 'ORD-002';

-- 2. UPDATE : Correction du montant NULL
UPDATE ecommerce.orders 
SET total_amount = 45.00, updated_at = NOW() 
WHERE order_id = 'ORD-005';

-- 3. UPDATE : Ajout de l'adresse manquante
UPDATE ecommerce.orders 
SET shipping_address = '999 Fixed St, Lille', updated_at = NOW() 
WHERE order_id = 'ORD-005';

-- 4. DELETE : Suppression d'un doublon
DELETE FROM ecommerce.orders WHERE order_id = 'ORD-008-DUP';

-- 5. UPDATE : Annulation d'une commande
UPDATE ecommerce.orders 
SET status = 'cancelled', updated_at = NOW() 
WHERE order_id = 'ORD-003';

-- 6. Nouvelles commandes
INSERT INTO ecommerce.orders (order_id, customer_id, order_date, status, total_amount, payment_method, shipping_address) VALUES
('ORD-011', 'CUST-108', '2024-01-20 09:00:00', 'pending', 320.00, 'credit_card', '333 Third Blvd, Strasbourg'),
('ORD-012', 'CUST-109', '2024-01-20 10:30:00', 'shipped', 155.75, 'paypal', '444 Fourth Ct, Rennes'),
('ORD-013', 'CUST-110', '2024-01-20 11:45:00', 'completed', 89.99, 'bank_transfer', '555 Fifth Way, Montpellier');

-- 7. UPDATE massif : Remise de 10% sur toutes les commandes "pending"
UPDATE ecommerce.orders 
SET total_amount = total_amount * 0.9, updated_at = NOW() 
WHERE status = 'pending';

-- 8. DELETE : Suppression de la commande future erronée
DELETE FROM ecommerce.orders WHERE order_id = 'ORD-010';

-- 9. INSERT puis UPDATE immédiat (cas d'une correction rapide)
INSERT INTO ecommerce.orders (order_id, customer_id, order_date, status, total_amount, payment_method, shipping_address) 
VALUES ('ORD-014', 'CUST-111', NOW(), 'pending', 200.00, 'credit_card', 'Wrong Address');

UPDATE ecommerce.orders 
SET shipping_address = '666 Sixth Ln, Grenoble', updated_at = NOW() 
WHERE order_id = 'ORD-014';

-- 10. UPDATE qui crée une incohérence (statut cancelled mais montant positif)
UPDATE ecommerce.orders 
SET status = 'cancelled', total_amount = 999.99, updated_at = NOW() 
WHERE order_id = 'ORD-007';
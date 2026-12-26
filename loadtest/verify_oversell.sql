-- Zero-oversell check for one item after a load test.
--   psql -v store=store_1 -v product=flash_xxx -f loadtest/verify_oversell.sql
-- Every unit is in exactly one place: still available, held by an open reservation,
-- or sold. Sold units can never exceed stock, and available can never go negative.
WITH s AS (
  SELECT total, available FROM inventory.stock WHERE store_id = :'store' AND product_id = :'product'
), r AS (
  SELECT coalesce(sum(qty) FILTER (WHERE status IN ('HELD', 'CHECKOUT')), 0) AS held,
         coalesce(sum(qty) FILTER (WHERE status = 'CONFIRMED'), 0)           AS confirmed,
         coalesce(sum(qty) FILTER (WHERE status = 'RELEASED'), 0)            AS released,
         count(*)                                                             AS reservations
  FROM inventory.reservations WHERE store_id = :'store' AND product_id = :'product' AND status <> 'VOID'
), o AS (
  SELECT count(*) FILTER (WHERE status = 'CONFIRMED') AS orders_confirmed,
         count(*) FILTER (WHERE status = 'CANCELLED') AS orders_cancelled,
         count(*) FILTER (WHERE status NOT IN ('CONFIRMED', 'CANCELLED')) AS orders_in_flight
  FROM checkout.orders WHERE store_id = :'store' AND product_id = :'product'
)
SELECT s.total AS stock, s.available, r.held, r.confirmed AS sold, r.released, r.reservations,
       o.orders_confirmed, o.orders_cancelled, o.orders_in_flight,
       greatest(0, r.confirmed - s.total)                 AS oversell,
       s.available + r.held + r.confirmed = s.total       AS units_balance
FROM s, r, o;

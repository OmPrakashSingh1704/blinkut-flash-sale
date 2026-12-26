-- One Postgres instance, one schema per service. No service reads another's tables.

CREATE SCHEMA IF NOT EXISTS inventory;
CREATE SCHEMA IF NOT EXISTS checkout;
CREATE SCHEMA IF NOT EXISTS catalog;
CREATE SCHEMA IF NOT EXISTS notify;

-- Inventory: source of truth per store and product.
CREATE TABLE IF NOT EXISTS inventory.stock (
  store_id    text        NOT NULL,
  product_id  text        NOT NULL,
  total       integer     NOT NULL CHECK (total >= 0),
  available   integer     NOT NULL CHECK (available >= 0),
  version     bigint      NOT NULL DEFAULT 0,
  updated_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (store_id, product_id)
);

-- status: HELD -> CHECKOUT -> CONFIRMED, or HELD/CHECKOUT -> RELEASED. VOID = wiped by eval setup.
CREATE TABLE IF NOT EXISTS inventory.reservations (
  id          text        PRIMARY KEY,
  store_id    text        NOT NULL,
  product_id  text        NOT NULL,
  user_id     text        NOT NULL,
  qty         integer     NOT NULL CHECK (qty > 0),
  status      text        NOT NULL,
  expires_at  timestamptz NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now(),
  updated_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS reservations_expiry ON inventory.reservations (expires_at) WHERE status IN ('HELD', 'CHECKOUT');
CREATE INDEX IF NOT EXISTS reservations_item ON inventory.reservations (store_id, product_id) WHERE status IN ('HELD', 'CHECKOUT');

-- Checkout: orders and the saga state.
-- status: PENDING_PAYMENT -> PAID -> CONFIRMED, or -> CANCELLING -> CANCELLED.
CREATE TABLE IF NOT EXISTS checkout.orders (
  id              text        PRIMARY KEY,
  user_id         text        NOT NULL,
  reservation_id  text        NOT NULL UNIQUE,
  store_id        text        NOT NULL,
  product_id      text        NOT NULL,
  qty             integer     NOT NULL,
  amount_paise    integer     NOT NULL,
  status          text        NOT NULL,
  payment_id      text,
  refund_status   text        NOT NULL DEFAULT 'NONE',  -- NONE | PENDING | DONE
  failure_reason  text,
  pay_deadline    timestamptz NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_saga ON checkout.orders (status, updated_at)
  WHERE status IN ('PENDING_PAYMENT', 'PAID', 'CANCELLING');
CREATE INDEX IF NOT EXISTS orders_refund ON checkout.orders (refund_status) WHERE refund_status = 'PENDING';

CREATE TABLE IF NOT EXISTS checkout.idempotency_keys (
  user_id       text        NOT NULL,
  key           text        NOT NULL,
  request_hash  text        NOT NULL,
  order_id      text        NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, key)
);

CREATE TABLE IF NOT EXISTS checkout.payment_events (
  event_id     text        PRIMARY KEY,
  order_id     text,
  type         text        NOT NULL,
  payload      jsonb       NOT NULL,
  received_at  timestamptz NOT NULL DEFAULT now()
);

-- Catalog: the read model (CQRS). Built only from events.
CREATE TABLE IF NOT EXISTS catalog.products (
  store_id       text        NOT NULL,
  product_id     text        NOT NULL,
  name           text        NOT NULL,
  price_paise    integer     NOT NULL,
  available      integer     NOT NULL DEFAULT 0,
  stock_version  bigint      NOT NULL DEFAULT -1,
  updated_at     timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (store_id, product_id)
);

CREATE TABLE IF NOT EXISTS notify.notifications (
  id          bigserial   PRIMARY KEY,
  event_id    text        NOT NULL UNIQUE,
  order_id    text        NOT NULL,
  user_id     text        NOT NULL,
  kind        text        NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now()
);

-- Outbox and processed-event tables for every service that publishes or consumes.
DO $$
DECLARE s text;
BEGIN
  FOREACH s IN ARRAY ARRAY['inventory', 'checkout', 'catalog', 'notify'] LOOP
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I.outbox (
      id            bigserial   PRIMARY KEY,
      event_id      uuid        NOT NULL UNIQUE,
      stream        text        NOT NULL,
      type          text        NOT NULL,
      key           text        NOT NULL,
      payload       jsonb       NOT NULL,
      created_at    timestamptz NOT NULL DEFAULT now(),
      published_at  timestamptz
    )', s);
    EXECUTE format('CREATE INDEX IF NOT EXISTS outbox_unpublished ON %I.outbox (id) WHERE published_at IS NULL', s);
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I.processed_events (
      consumer      text        NOT NULL,
      event_id      text        NOT NULL,
      processed_at  timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (consumer, event_id)
    )', s);
  END LOOP;
END $$;

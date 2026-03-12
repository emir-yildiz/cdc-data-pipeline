-- =============================================================
-- PostgreSQL Başlangıç Scripti
-- Bu script Docker Compose ayağa kalktığında otomatik çalışır.
-- CDC için gerekli tabloları ve replication slot'u oluşturur.
-- =============================================================

-- products tablosu: CDC'yi test etmek için kullanacağımız ana tablo
CREATE TABLE IF NOT EXISTS products (
    id          SERIAL PRIMARY KEY,
    name        VARCHAR(255) NOT NULL,
    description TEXT,
    price       DECIMAL(10, 2) NOT NULL,
    stock       INTEGER NOT NULL DEFAULT 0,
    category    VARCHAR(100),
    is_active   BOOLEAN NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at  TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- orders tablosu: İkinci bir CDC kaynağı olarak kullanacağız
CREATE TABLE IF NOT EXISTS orders (
    id          SERIAL PRIMARY KEY,
    product_id  INTEGER REFERENCES products(id),
    quantity    INTEGER NOT NULL,
    total_price DECIMAL(10, 2) NOT NULL,
    status      VARCHAR(50) NOT NULL DEFAULT 'pending',
    created_at  TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- updated_at otomatik güncellemesi için trigger fonksiyonu
-- Her UPDATE işleminde updated_at alanını otomatik günceller
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';

-- Trigger'ı products tablosuna bağlıyoruz
CREATE TRIGGER update_products_updated_at
    BEFORE UPDATE ON products
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- Logical replication için publication oluştur
-- Debezium bu publication'ı dinleyecek
CREATE PUBLICATION debezium_publication FOR ALL TABLES;

-- Test verisi: CDC flow'unu başlatmak için başlangıç kayıtları
INSERT INTO products (name, description, price, stock, category) VALUES
    ('Laptop Pro X1',    'Yüksek performanslı iş laptopu', 4500.00, 10, 'electronics'),
    ('Wireless Mouse',   'Ergonomik kablosuz mouse',       250.00,  50, 'accessories'),
    ('USB-C Hub',        '7 portlu USB-C hub',             350.00,  30, 'accessories'),
    ('Monitor 4K',       '27 inç 4K IPS monitör',         3200.00,  5, 'electronics'),
    ('Mechanical Keyboard', 'RGB mekanik klavye',           800.00, 20, 'accessories');

-- =============================================================
-- Debezium Event Örneği (Yorum olarak bıraktık, öğretici amaçlı)
-- 
-- Bir products satırı güncellendiğinde Debezium şöyle bir event üretir:
--
-- {
--   "before": {
--     "id": 1,
--     "name": "Laptop Pro X1",
--     "price": 4500.00,
--     ...
--   },
--   "after": {
--     "id": 1,
--     "name": "Laptop Pro X1",
--     "price": 4200.00,   <-- fiyat değişti
--     ...
--   },
--   "source": {
--     "version": "2.4.0.Final",
--     "connector": "postgresql",
--     "name": "cdc_db",
--     "ts_ms": 1699000000000,
--     "db": "cdc_db",
--     "schema": "public",
--     "table": "products",
--     "txId": 12345,
--     "lsn": 67890
--   },
--   "op": "u",    <-- u=update, c=create, d=delete, r=read(snapshot)
--   "ts_ms": 1699000000100
-- }
-- =============================================================

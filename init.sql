-- sql/init.sql
-- Initialize seller catalog database for CDC demo

CREATE DATABASE IF NOT EXISTS seller_catalog;
USE seller_catalog;

-- Listings table: product catalog managed by sellers
CREATE TABLE listings (
    listing_id      VARCHAR(20) PRIMARY KEY,
    seller_id       VARCHAR(20) NOT NULL,
    title           VARCHAR(255) NOT NULL,
    description     TEXT,
    category        VARCHAR(100),
    price           DECIMAL(10, 2) NOT NULL,
    stock_quantity  INT DEFAULT 0,
    status          ENUM('active', 'inactive', 'sold_out') DEFAULT 'active',
    created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_seller (seller_id),
    INDEX idx_category (category),
    INDEX idx_status (status)
);

-- Sellers table
CREATE TABLE sellers (
    seller_id       VARCHAR(20) PRIMARY KEY,
    shop_name       VARCHAR(100) NOT NULL,
    country         VARCHAR(50),
    tier            ENUM('standard', 'star', 'top') DEFAULT 'standard',
    joined_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Seed some initial data
INSERT INTO sellers VALUES
  ('S001','CraftsByMaria','US','star','2022-01-15 00:00:00'),
  ('S002','VintageTreasures','UK','top','2021-06-20 00:00:00'),
  ('S003','ModernMakers','CA','standard','2023-03-10 00:00:00');

INSERT INTO listings (listing_id, seller_id, title, category, price, stock_quantity) VALUES
  ('L001','S001','Handmade Ceramic Mug','Home',28.00,50),
  ('L002','S001','Knitted Wool Scarf','Fashion',45.00,30),
  ('L003','S002','Vintage Brass Clock','Home',120.00,5),
  ('L004','S002','Antique Map Print','Art',65.00,12),
  ('L005','S003','Minimalist Wallet','Fashion',39.00,100),
  ('L006','S003','Leather Notebook','Stationery',55.00,75);

CREATE DATABASE IF NOT EXISTS ecommerce;
USE ecommerce;

-- Allow root to connect from any host
CREATE USER IF NOT EXISTS 'root'@'%' IDENTIFIED BY 'root';
GRANT ALL PRIVILEGES ON *.* TO 'root'@'%' WITH GRANT OPTION;
FLUSH PRIVILEGES;

CREATE TABLE IF NOT EXISTS orders (
    id          INT AUTO_INCREMENT PRIMARY KEY,
    product     VARCHAR(100)   NOT NULL,
    quantity    INT            NOT NULL DEFAULT 1,
    price       DECIMAL(10,2)  NOT NULL DEFAULT 0.00,
    status      ENUM('pending','confirmed','shipped','delivered','cancelled') DEFAULT 'pending',
    created_at  TIMESTAMP      DEFAULT CURRENT_TIMESTAMP,
    updated_at  TIMESTAMP      DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

INSERT INTO orders (product, quantity, price, status) VALUES
    ('Laptop',     1,  899.99, 'delivered'),
    ('Phone',      2,  499.99, 'shipped'),
    ('Headphones', 3,   79.99, 'confirmed'),
    ('Monitor',    1,  349.99, 'pending');
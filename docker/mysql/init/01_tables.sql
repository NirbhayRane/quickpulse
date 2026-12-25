USE quickpulse;

CREATE TABLE stores (
  store_id INT PRIMARY KEY,
  city VARCHAR(30) NOT NULL
);

CREATE TABLE customers (
  customer_id INT PRIMARY KEY,
  customer_name VARCHAR(100) NOT NULL,
  email VARCHAR(100) NOT NULL,
  phone VARCHAR(15),
  address VARCHAR(200) NOT NULL,
  area VARCHAR(50) NOT NULL,
  pincode INT NOT NULL,
  registration_date DATE NOT NULL,
  customer_segment VARCHAR(20) NOT NULL,
  total_orders INT,
  avg_order_value DECIMAL(10,2)
);

CREATE TABLE products (
  product_id INT PRIMARY KEY,
  product_name VARCHAR(100) NOT NULL,
  category VARCHAR(50) NOT NULL,
  brand VARCHAR(50) NOT NULL,
  price DECIMAL(10,2) NOT NULL,
  mrp DECIMAL(10,2) NOT NULL,
  margin_percentage DECIMAL(6,2),
  shelf_life_days INT,
  min_stock_level INT,
  max_stock_level INT
);

CREATE TABLE delivery_partners (
  delivery_partner_id INT PRIMARY KEY,
  store_id INT NOT NULL,
  partner_status ENUM('Active', 'On delivery', 'Off duty', 'Left') NOT NULL DEFAULT 'Active',
  FOREIGN KEY (store_id) REFERENCES stores (store_id)
);

CREATE TABLE orders (
  order_id INT AUTO_INCREMENT PRIMARY KEY,
  customer_id INT NOT NULL,
  order_date DATETIME NOT NULL,
  promised_delivery_time DATETIME NOT NULL,
  actual_delivery_time DATETIME,
  delivery_status VARCHAR(30),
  order_status ENUM('Placed', 'Packed', 'Out for delivery', 'Delivered') NOT NULL DEFAULT 'Placed',
  order_total DECIMAL(12,2) NOT NULL,
  payment_method VARCHAR(20) NOT NULL,
  delivery_partner_id INT,
  store_id INT NOT NULL,
  FOREIGN KEY (customer_id) REFERENCES customers (customer_id),
  FOREIGN KEY (delivery_partner_id) REFERENCES delivery_partners (delivery_partner_id),
  FOREIGN KEY (store_id) REFERENCES stores (store_id)
) AUTO_INCREMENT = 500020001;

CREATE TABLE order_items (
  order_id INT NOT NULL,
  product_id INT NOT NULL,
  quantity INT NOT NULL,
  unit_price DECIMAL(10,2),
  PRIMARY KEY (order_id, product_id),
  FOREIGN KEY (order_id) REFERENCES orders (order_id),
  FOREIGN KEY (product_id) REFERENCES products (product_id)
);

CREATE TABLE stock (
  store_id INT NOT NULL,
  product_id INT NOT NULL,
  quantity INT NOT NULL,
  PRIMARY KEY (store_id, product_id),
  FOREIGN KEY (store_id) REFERENCES stores (store_id),
  FOREIGN KEY (product_id) REFERENCES products (product_id)
);

CREATE TABLE delivery_performance (
  order_id INT PRIMARY KEY,
  delivery_partner_id INT NOT NULL,
  promised_time DATETIME NOT NULL,
  actual_time DATETIME NOT NULL,
  delivery_time_minutes INT NOT NULL,
  distance_km DECIMAL(6,2) NOT NULL,
  delivery_status VARCHAR(30) NOT NULL,
  reasons_if_delayed VARCHAR(50),
  FOREIGN KEY (order_id) REFERENCES orders (order_id),
  FOREIGN KEY (delivery_partner_id) REFERENCES delivery_partners (delivery_partner_id)
);

CREATE TABLE customer_feedback (
  feedback_id INT AUTO_INCREMENT PRIMARY KEY,
  order_id INT NOT NULL,
  customer_id INT NOT NULL,
  rating INT NOT NULL,
  feedback_text VARCHAR(200),
  feedback_category VARCHAR(30) NOT NULL,
  sentiment VARCHAR(10) NOT NULL,
  feedback_date DATE NOT NULL,
  FOREIGN KEY (order_id) REFERENCES orders (order_id),
  FOREIGN KEY (customer_id) REFERENCES customers (customer_id)
) AUTO_INCREMENT = 906001;

CREATE TABLE inventory (
  product_id INT NOT NULL,
  date DATE NOT NULL,
  stock_received INT NOT NULL DEFAULT 0,
  damaged_stock INT NOT NULL DEFAULT 0,
  PRIMARY KEY (product_id, date),
  FOREIGN KEY (product_id) REFERENCES products (product_id)
);

CREATE TABLE marketing_performance (
  campaign_id INT AUTO_INCREMENT PRIMARY KEY,
  campaign_name VARCHAR(50) NOT NULL,
  date DATE NOT NULL,
  target_audience VARCHAR(20) NOT NULL,
  channel VARCHAR(30) NOT NULL,
  impressions INT NOT NULL,
  clicks INT NOT NULL,
  conversions INT NOT NULL,
  spend DECIMAL(12,2) NOT NULL,
  revenue_generated DECIMAL(14,2) NOT NULL,
  roas DECIMAL(10,2) NOT NULL
) AUTO_INCREMENT = 702001;

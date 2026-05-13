
drop DATABASE product_orders;
CREATE DATABASE product_orders;

USE product_orders;

CREATE TABLE orders (
    id INT AUTO_INCREMENT PRIMARY KEY,
    username VARCHAR(100) NOT NULL,
    product_name VARCHAR(100) NOT NULL,
    order_date DATE NOT NULL,
    price DECIMAL(10,2) NOT NULL,
    status ENUM('Ordered', 'Dispatched', 'Delivered') NOT NULL
);


SELECT * FROM orders;
truncate orders;



drop DATABASE da_product_orders;
CREATE DATABASE da_product_orders;

USE da_product_orders;


CREATE TABLE da_orders (
    id INT AUTO_INCREMENT PRIMARY KEY,
    username VARCHAR(100) NOT NULL,
    product_name VARCHAR(100) NOT NULL,
    order_date DATE NOT NULL,
    price DECIMAL(10,2) NOT NULL,
    status ENUM('Ordered', 'Dispatched', 'Delivered') NOT NULL
);

select * from da_orders;
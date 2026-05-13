const express = require('express');
const mysql = require('mysql2');
const bodyParser = require('body-parser');

const app = express();
app.set('view engine', 'ejs');
app.use(bodyParser.urlencoded({ extended: true }));
app.use(express.static('public'));

const db = mysql.createConnection({
    host: 'localhost',
    user: 'root',
    password: 'your_password',
    database: 'product_orders'
});

db.connect(err => {
    if (err) throw err;
    console.log('Connected to MySQL database!');
});

// Display form
app.get('/', (req, res) => {
    res.render('form');
});

// Handle form submission (Create Order)
app.post('/add', (req, res) => {
    const { username, product_name, order_date, price, status } = req.body;
    const sql = 'INSERT INTO orders (username, product_name, order_date, price, status) VALUES (?, ?, ?, ?, ?)';
    db.query(sql, [username, product_name, order_date, price, status], (err) => {
        if (err) throw err;
        res.redirect('/orders');
    });
});

// Show orders (Read)
app.get('/orders', (req, res) => {
    db.query('SELECT * FROM orders', (err, result) => {
        if (err) throw err;
        res.render('orders', { orders: result });
    });
});

// Edit order (Get order by ID)
app.get('/edit/:id', (req, res) => {
    db.query('SELECT * FROM orders WHERE id = ?', [req.params.id], (err, result) => {
        if (err) throw err;
        res.render('edit', { order: result[0] });
    });
});

// Update order (Update)
app.post('/update/:id', (req, res) => {
    const { username, product_name, order_date, price, status } = req.body;
    const sql = 'UPDATE orders SET username = ?, product_name = ?, order_date = ?, price = ?, status = ? WHERE id = ?';
    db.query(sql, [username, product_name, order_date, price, status, req.params.id], (err) => {
        if (err) throw err;
        res.redirect('/orders');
    });
});

// Delete order
app.get('/delete/:id', (req, res) => {
    db.query('DELETE FROM orders WHERE id = ?', [req.params.id], (err) => {
        if (err) throw err;
        res.redirect('/orders');
    });
});

// Start server
app.listen(3000, () => {
    console.log('Server running at http://localhost:3000/');
});

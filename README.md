# P1_CRUD_APP

## Overview

This project is a full-stack CRUD application built using Node.js, Express.js, MySQL, and PySpark.

The application allows users to perform Create, Read, Update, and Delete (CRUD) operations on product orders through a web interface. A separate PySpark ETL pipeline performs incremental data loading from the source database table into a destination analytics table.

The project demonstrates:
- Backend development using Node.js and Express.js
- Database integration with MySQL
- Server-side rendering using EJS
- Incremental ETL processing using PySpark
- Insert, Update, and Delete propagation logic
- JDBC connectivity between Spark and MySQL

# Technologies Used

## Backend
- Node.js
- Express.js
- EJS
- Body Parser

## Database
- MySQL

## Big Data / ETL
- PySpark
- JDBC

---

# Project Architecture
User Interface (EJS Forms)
            ↓
      Node.js Backend
            ↓
      MySQL Source Table
          (orders)
            ↓
      PySpark ETL Job
            ↓
   MySQL Destination Table
        (da_orders)
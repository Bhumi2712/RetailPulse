# 🛒 RetailPulse – End-to-End Retail Data Analytics Pipeline

An end-to-end Data Engineering and Business Intelligence project built using **PySpark, Delta Lake, PostgreSQL, and Power BI**.

The project processes the Olist Brazilian E-Commerce dataset through a Medallion Architecture (Bronze → Silver → Gold), stores analytical tables in PostgreSQL, and visualizes business insights using an interactive Power BI dashboard.

---

# Project Architecture

![Architecture](images/Architecture_diagram.png)

---

# Tech Stack

- Python
- PySpark
- Delta Lake
- PostgreSQL
- Power BI
- Pandas
- SQL

---

# Dataset

Olist Brazilian E-Commerce Dataset

Contains

- Customers
- Orders
- Products
- Sellers
- Payments
- Reviews
- Geolocation

---

# Project Workflow

## 1. Bronze Layer

- Loaded raw CSV files
- Converted into Delta Tables
- Schema validation
- Duplicate checking

---

## 2. Silver Layer

Performed

- Data Cleaning
- Null Value Handling
- Duplicate Removal
- Feature Engineering
- Standardization

---

## 3. Gold Layer

Created Star Schema

Dimension Tables

- dim_customers
- dim_products
- dim_sellers
- dim_date

Fact Tables

- fact_orders
- fact_order_items

---

## 4. PostgreSQL

Loaded all Gold Layer tables into PostgreSQL for analytics and reporting.

---

## 5. Power BI Dashboard

Interactive dashboard includes

- Total Revenue
- Total Orders
- Total Customers
- Products Sold
- Average Delivery Time
- Monthly Revenue Trend
- Revenue by State
- Top Sellers
- Top Product Categories
- Delivery Status Analysis

---

# Data Pipeline

![Pipeline](images/Pipeline_diagram.png)

---

# Dashboard Preview

![Dashboard](images/dashboard_overview.png)

---

# Key Business Insights

- SP generated the highest revenue among all states.
- Nearly 90% of deliveries were completed on time.
- A few product categories contributed significantly to total revenue.
- Monthly revenue showed noticeable fluctuations.
- Top sellers accounted for a major share of sales.

---

# Future Improvements

- Incremental Data Loading
- Airflow Pipeline
- Docker Deployment
- Azure Data Factory
- Databricks Deployment

---

# Author

**Bhumi Varshney**

B.Tech CSE | Data Analytics | Data Engineering | Power BI | PySpark
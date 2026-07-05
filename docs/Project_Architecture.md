# RetailPulse
## End-to-End Retail Data Analytics Pipeline

Author: Bhumi Varshney

Project Type: Data Engineering + Data Analytics

Status: In Development

## 1. Project Objective

The objective of this project is to build an end-to-end Retail Data Analytics Pipeline using the Medallion Architecture (Bronze, Silver, and Gold Layers). The pipeline will ingest raw retail data, perform data cleaning and transformation using PySpark, store analytical data in PostgreSQL, and visualize business insights through Power BI dashboards.
The project aims to simulate a real-world data engineering workflow followed in modern organizations.

## 2. Project Folder Structure

```
RetailPulse/

│
├── data/
│   ├── raw/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── docs/
│
├── images/
│
├── notebooks/
│
├── powerbi/
│
├── sql/
│
├── src/
│   ├── ingestion/
│   │   └── bronze_ingestion.py
│   │
│   ├── transformation/
│   │   └── silver_transformation.py
│   │
│   ├── warehouse/
│   │   ├── gold_layer.py
│   │   └── postgres_loader.py
│   │
│   └── utils/
│       └── helper.py
│
├── README.md
├── requirements.txt
└── .gitignore

```

## 3. Overall Architecture

(Architecture diagram will be added after pipeline implementation.)

## 4. Dataset Overview

Dataset Name: Brazilian E-Commerce Public Dataset by Olist

The dataset contains transactional data of an e-commerce platform and includes customer information, orders, products, sellers, payments, reviews, and geographical details.

Total Source Tables: 9

Table Name      ->	    Purpose

Customers	 ->           Customer identity and location details

Orders	     ->           Complete order lifecycle

Order Items	    ->        Product-level transaction details

Products	    ->        Product information and dimensions

Sellers	        ->        Seller information

Payments	    ->        Payment details for each order

Reviews	        ->        Customer feedback and ratings

Geolocation	     ->       Geographic mapping of ZIP codes

Category Translation  ->   Portuguese to English product category mapping


## 5. Source Tables

Dimension-Type Tables

Customers-

Stores customer identity and geographical information.

Primary Key: customer_id

Products-

Stores product-related descriptive information such as category, dimensions, and weight.

Primary Key: product_id

Sellers-

Stores seller identity and geographical information.

Primary Key: seller_id

Category Translation-

Maps Portuguese product categories to English.

Primary Key: product_category_name

Geolocation (Reference Table)-

Maps ZIP code prefixes to latitude, longitude, city, and state for geographical analysis.

No clear primary key.

Transaction Tables-

Orders-

Stores the complete lifecycle of every order from purchase to delivery.

Primary Key: order_id

Foreign Key: customer_id

Order Items-

Stores product-level information for every order, including seller, price, and shipping cost.

Composite Primary Key: (order_id, order_item_id)

Foreign Keys: order_id, product_id, seller_id

Payments-

Stores payment information such as payment type, installments, and payment value.

Composite Primary Key:(order_id, payment_sequential)

Foreign Key: order_id

Reviews-

Stores customer ratings and review comments.

Primary Key: review_id

Foreign Key: order_id

## 6. Relationship Map

Customers

↓ customer_id

Orders

↓ order_id

Order Items

↓ product_id
↓ seller_id

Products
Sellers

Orders

↓

Payments

Orders

↓

Reviews

Products

↓

Category Translation

Customers / Sellers

↓

Geolocation (via ZIP Code Prefix when required)

## 7. Bronze Layer Design

Purpose:

Store raw data exactly as received from the source.

Characteristics:

No cleaning,
No transformations,
No joins,
Original column names preserved,
Source of truth.

Tables:

bronze_customers,
bronze_orders,
bronze_order_items,
bronze_products,
bronze_sellers,
bronze_payments,
bronze_reviews,
bronze_geolocation,
bronze_category_translation.

## 8. Silver Layer Design

Purpose:

Clean and standardize raw data for analytical processing.

Transformations:

Remove duplicate records,
Handle missing values,
Convert date columns into proper timestamp format,
Standardize city and state names,
Validate IDs,
Fix inconsistent text values,
Rename incorrect column names (where appropriate),
Perform data quality checks.

Output:

silver_customers,
silver_orders,
silver_order_items,
silver_products,
silver_sellers,
silver_payments,
silver_reviews,
silver_geolocation,
silver_category_translation.

## 9. Gold Layer Design

Purpose:

Create business-ready analytical tables using dimensional modeling.

Dimension Tables:

Dim_Customer,
Dim_Product,
Dim_Seller,
Dim_Date.

Fact Tables:

Fact_Orders,
Fact_Sales,
Fact_Payments,
Fact_Reviews.

These tables will be optimized for reporting, SQL analytics, and Power BI dashboards.

## 10. Business KPIs

The project dashboard will focus on the following business metrics:

Sales KPIs- 
Total Revenue,
Total Orders,
Average Order Value,
Monthly Revenue,
Revenue Growth.

Customer KPIs- 
Total Customers,
Repeat Customers,
Revenue by Customer State,
Customer Distribution.

Product KPIs- 
Top Selling Products,
Top Product Categories,
Product-wise Revenue.

Seller KPIs- 
Top Sellers,
Revenue by Seller,
Seller Performance.

Delivery KPIs- 
Average Delivery Time,
Late Deliveries,
On-Time Delivery Percentage.

Payment KPIs- 
Revenue by Payment Type,
Installment Analysis,
Payment Method Distribution.

Customer Satisfaction KPIs- 
Average Review Score,
Review Distribution,
Low Rated Orders.


## 11. Project Tech Stack-

Python,
PySpark,
PostgreSQL,
SQL,
Delta Lake,
Power BI,
Git, and
GitHub

## 12.Expected Outcome-

By the end of this project, the complete pipeline will:
Ingest raw retail data into the Bronze layer.
Clean and transform data in the Silver layer.
Build analytical Fact and Dimension tables in the Gold layer.
Load Gold data into PostgreSQL.
Connect PostgreSQL to Power BI.
Generate interactive business dashboards with KPIs and insights.
Be fully documented and published on GitHub as a production-style portfolio project.




Version v1.0  
Last Updated -> 03 July 2026
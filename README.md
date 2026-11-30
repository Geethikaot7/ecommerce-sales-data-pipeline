
# E-Commerce Sales Data Engineering Pipeline

An E-Commerce Sales Data Engineering project built using Databricks, PySpark, and Lakeflow Spark Declarative Pipelines (SDP).

The project processes raw e-commerce order data using the Medallion Architecture, transforming source CSV files into cleaned and structured datasets for sales analytics.

## Project Overview

The objective of this project is to build a data pipeline that ingests e-commerce order data, performs data cleaning and transformation, and prepares business-level datasets for sales analysis.

The pipeline uses three layers:

- **Bronze:** Raw data ingestion using Auto Loader.
- **Silver:** Data cleaning, standardization, missing-value handling, and type conversion.
- **Gold:** Delivered-order preparation and sales aggregations.

## Architecture

![E-Commerce Sales Data Pipeline Architecture](screenshots/Ecommerce_ETL_SDP_pipeline.png)

### Data Flow

Source CSV Files  
↓  
Bronze Layer – Raw Data Ingestion  
↓  
Silver Layer – Data Cleaning and Transformation  
↓  
Gold Layer – Business-Level Sales Aggregations

The architecture follows the Medallion approach to separate raw data, transformed data, and analytical datasets.

## Technologies Used

| Technology | Purpose |
|---|---|
| Databricks Free Edition | Development and execution platform |
| Python | Pipeline implementation |
| PySpark | Data processing and transformation |
| Lakeflow Spark Declarative Pipelines (SDP) | Declarative pipeline development |
| Auto Loader | Incremental CSV ingestion |
| Delta Tables | Storage of processed data |
| Unity Catalog Volumes | Source file storage |

## Dataset

The project uses an e-commerce orders dataset containing the following columns:

- order_id
- order_date
- customer_id
- customer_name
- city
- product_name
- category
- quantity
- unit_price
- payment_mode
- order_status

The dataset contains order information such as customer details, product categories, quantities, prices, payment modes, and order statuses.

## Pipeline Implementation

### 1. Bronze Layer – Data Ingestion

The Bronze layer ingests raw e-commerce order data from CSV files using Databricks Auto Loader.

Key operations:

- Reads CSV files from the landing directory.
- Uses the CSV header to identify columns.
- Preserves source columns as strings.
- Adds ingestion metadata.
- Captures the ingestion timestamp and source file path.

**Output table:** `bronze_orders_sdp`

### 2. Silver Layer – Data Cleaning and Transformation

The Silver layer processes the Bronze data and prepares it for further analysis.

Key operations:

- Trims leading and trailing spaces.
- Normalizes repeated whitespace.
- Standardizes customer names, cities, product names, and categories.
- Standardizes payment modes and order statuses.
- Converts blank strings into NULL values.
- Converts order dates, quantities, and unit prices into appropriate data types.
- Calculates order amounts using quantity and unit price.

**Intermediate tables:**

- `silver_orders_cleaned`
- `silver_orders_typed`

The project documentation also describes the valid and rejected record outputs:

- `silver_orders`
- `silver_orders_rejected`

### 3. Gold Layer – Business Analytics

The Gold layer prepares delivered orders for sales analysis and creates aggregated datasets.

**Delivered-order preparation**

The `gold_delivered_orders` table filters records with the order status `Delivered`.

**Sales aggregations**

The current implementation includes the following Gold aggregation functions:

| Table | Purpose |
|---|---|
| `gold_city_sales` | City-wise sales aggregation |
| `gold_category_sales` | Category-wise sales aggregation |
| `gold_product_sales` | Product-wise sales aggregation |

The Gold implementation also includes revenue ranking logic using PySpark window functions.

## Data Quality

The project documentation defines the following validation requirements:

- Order ID must not be NULL or empty.
- Order date must be valid.
- Quantity must be greater than zero.
- Unit price must be greater than zero.
- Required customer and product fields must not be empty.
- Order status must belong to the accepted set of statuses.

Invalid records are intended to be separated from valid records with rejection reasons.

## Project Screenshots

The `screenshots/` directory contains images of the pipeline and Gold Layer Dashboard.

### Pipeline Overview

![Pipeline Overview](screenshots/Ecommerce_ETL_SDP_pipeline.png)

### Gold Layer Dashboard

![Gold Layer Dashboard](screenshots/E-Commerce%20Sales%20Analytics_Gold%20Layer%20Dashboard1.png)

Additional dashboard screenshots are available in the screenshots directory.

## Repository Structure

```text
ecommerce-sales-data-pipeline/
│
├── README.md
├── Project Implementation.py
├── ecommerce_orders.csv
├── Ecommerce_Sales_Data_Pipeline_Documentation_Formatted.docx.pdf
│
└── screenshots/
    ├── Ecommerce_ETL_SDP_pipeline.png
    ├── E-Commerce Sales Analytics_Gold Layer Dashboard1.png
    ├── E-Commerce Sales Analytics Gold Layer Dashboard2.png
    ├── E-Commerce Sales Analytics Gold Layer Dashboard3.png
    ├── E-Commerce Sales Analytics Gold Layer Dashboard4.png
    └── E-Commerce Sales Analytics Gold Layer Dashboard5.png
```

## How to Run

1. Open Databricks Free Edition.
2. Import the project Python implementation into a Lakeflow Spark Declarative Pipeline.
3. Upload the source CSV file to the configured Unity Catalog Volume.
4. Configure the source path and target catalog/schema as required.
5. Run the pipeline.
6. Inspect the Bronze, Silver, and Gold tables.
7. Validate the resulting data and sales aggregations.

Refer to the project documentation for the implementation details and configuration.

## Learning Outcomes

Through this project, I gained practical experience in:

- Building data pipelines using PySpark.
- Working with Databricks Auto Loader.
- Implementing the Medallion Architecture.
- Performing data cleaning and transformation.
- Handling missing values and data types.
- Preparing datasets for business analytics.
- Using PySpark aggregations and window functions.

## Future Enhancements

- Complete and validate the remaining Silver data quality rules.
- Implement and validate the remaining Gold analytics tables.
- Add comprehensive pipeline validation and reconciliation.
- Improve the pipeline with additional error handling and monitoring.

## Documentation

For detailed implementation steps, code explanations, configuration, and project status, refer to:

`Ecommerce_Sales_Data_Pipeline_Documentation_Formatted.docx.pdf`

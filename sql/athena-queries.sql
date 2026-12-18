-- =====================================================
-- PEPSICO SALES DATA PIPELINE
-- Amazon Athena SQL Analytics
-- Database: pepsico_analytics
-- =====================================================


-- 1. Count total sales detail records

SELECT
    COUNT(*) AS total_records
FROM pepsico_analytics.sales_detail;


-- =====================================================
-- 2. Top 10 products by net sales
-- =====================================================

SELECT
    product_name,
    SUM(net_sales_mxn) AS total_net_sales_mxn,
    SUM(units_sold) AS total_units_sold
FROM pepsico_analytics.sales_detail
GROUP BY product_name
ORDER BY total_net_sales_mxn DESC
LIMIT 10;


-- =====================================================
-- 3. Sales performance by region
-- =====================================================

SELECT
    region,
    COUNT(*) AS total_transactions,
    SUM(units_sold) AS total_units_sold,
    ROUND(SUM(net_sales_mxn), 2) AS total_net_sales_mxn
FROM pepsico_analytics.sales_detail
GROUP BY region
ORDER BY total_net_sales_mxn DESC;


-- =====================================================
-- 4. Monthly sales summary
-- =====================================================

SELECT
    sale_year,
    sale_month,
    SUM(total_transactions) AS transactions,
    SUM(total_units_sold) AS units_sold,
    ROUND(SUM(total_net_sales_mxn), 2) AS net_revenue_mxn
FROM pepsico_analytics.sales_summary
GROUP BY sale_year, sale_month
ORDER BY sale_year, sale_month;


-- =====================================================
-- 5. Partition pruning example
-- Query filtered by year and month
-- =====================================================

SELECT
    product_name,
    SUM(total_units_sold) AS total_units,
    SUM(total_net_sales_mxn) AS revenue
FROM pepsico_analytics.sales_summary
WHERE sale_year = '2026'
  AND sale_month = '1'
GROUP BY product_name
ORDER BY revenue DESC;

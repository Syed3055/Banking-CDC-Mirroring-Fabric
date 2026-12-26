# 🏦 Banking Data Engineering Project Using Microsoft Fabric

## 📌 Project Overview

This project demonstrates an end-to-end banking data integration solution using SQL Server Change Data Capture (CDC) and Microsoft Fabric Mirroring.

The objective is to replicate banking data from SQL Server into Microsoft Fabric for data engineering, analytics, and reporting.

## 🛠️ Technologies Used

- Microsoft SQL Server
- Microsoft Fabric
- Change Data Capture (CDC)
- Fabric Mirroring
- OneLake
- SQL
- Power BI

## 🗄️ Source Database

**Database Name:** BankingDB

### Source Tables

1. branches
2. customers
3. accounts
4. transactions

## 🏗️ Project Architecture

SQL Server (BankingDB)
        |
        v
Change Data Capture (CDC)
        |
        v
Microsoft Fabric Mirroring
        |
        v
Microsoft OneLake
        |
        v
Fabric SQL Analytics
        |
        v
Power BI Reporting

## 🔄 Implementation Workflow

### Step 1: Source Database

Created the BankingDB database in SQL Server.

The database contains four tables:

- branches
- customers
- accounts
- transactions

### Step 2: Change Data Capture

Configured SQL Server CDC to track changes in banking tables.

CDC captures:

- INSERT operations
- UPDATE operations
- DELETE operations

### Step 3: Microsoft Fabric Mirroring

Configured Microsoft Fabric Mirroring to replicate SQL Server data into Microsoft Fabric.

The objective is to synchronize source data changes without repeatedly performing full data loads.

### Step 4: Data Replication

Fabric Mirroring supports initial data replication followed by incremental synchronization of supported source changes.

Replication status and data consistency should be validated before using the mirrored data for reporting.

### Step 5: Data Analytics

The replicated banking data can be used for:

- Customer analytics
- Account analysis
- Transaction monitoring
- Branch performance analysis
- Banking dashboards

## 🔍 CDC Verification

```sql
USE BankingDB;
GO

SELECT
    name,
    is_cdc_enabled
FROM sys.databases
WHERE name = 'BankingDB';

SELECT
    name,
    is_tracked_by_cdc
FROM sys.tables
WHERE name IN (
    'branches',
    'customers',
    'accounts',
    'transactions'
);
```

## 🔐 Data Security

The solution should implement:

- SQL Server authentication and authorization
- Role-based access control
- Microsoft Fabric workspace permissions
- Secure data connections
- Sensitive banking data protection

Credentials and customer information must not be committed to GitHub.

## ✅ Project Validation Checklist

- [ ] Verify database-level CDC
- [ ] Verify table-level CDC
- [ ] Configure Fabric Mirroring
- [ ] Verify initial replication
- [ ] Validate incremental INSERT operations
- [ ] Validate UPDATE operations
- [ ] Validate DELETE operations
- [ ] Verify data consistency
- [ ] Validate access permissions

## 🚀 Future Enhancements

- Implement Medallion Architecture
- Develop PySpark transformation notebooks
- Implement incremental data processing
- Add data-quality validation
- Implement error handling and logging
- Build Power BI banking dashboards
- Implement Git integration and CI/CD
- Develop banking fraud analytics

## 🎯 Project Objective

To demonstrate a scalable banking data integration architecture using SQL Server CDC and Microsoft Fabric Mirroring, enabling incremental data synchronization and supporting enterprise analytics.

## 👨‍💻 Author

**Syed**

Data Analyst | Microsoft Fabric | SQL | PySpark | Power BI

**GitHub:** https://github.com/Syed3055

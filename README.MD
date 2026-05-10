# Rebrickable Azure-Data platform

## Project Overview

> An end-to-end enterprise data engineering solution that ingests LEGO set data from the **Rebrickable API**, transforms it through a **Medallion Architecture (Raw → Bronze → Silver → Gold)**, and delivers a **Star Schema** for analytics and reporting.

The project follows enterprise best practices: security via Key Vault and MSI (Managed Service Identity) authentication, **incremental loading with SCD Type 1**, Unity Catalog governance, dynamic reusable notebooks, ForEach job patterns for parallelised processing, and end-to-end orchestration through a single ADF master pipeline.

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [End-to-End Pipeline Flow](#end-to-end-pipeline-flow)
3. [Star Schema](#star-schema)
4. [Technology Stack](#technology-stack)
5. [Azure Resources](#azure-resources)
6. [Useful Images to Understand the Project More](#useful-images-to-understand-the-project-more)
7. [How to Run this Project](#how-to-run-this-project)
8. [Problems Solved During Development](#problems-solved-during-development)

---

## Architecture Overview

![Main Architecture](assets/MainArchitecture.png)
 
```
┌─────────────────────────────────────────────────────────────────┐
│                    REBRICKABLE API                              │
│  /lego  /Downloads  /users                                      │
└─────────────────────────┬───────────────────────────────────────┘
                          │ ADF (Ingestion)
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│              RAW LAYER (Original format / ADLSg2)               │
│                                                                 │
│  ├── rebrickable/lego/    (JSON)                                │
│  ├── rebrickable/users/   (JSON)                                │
│  └── rebrickable/downloads/  (CSV)                       │
│                                                                 │
│   Format: Native(JSON/CSV) | Partitioned by: ingestion_date     │
│                                                                 │
└─────────────────────────┬───────────────────────────────────────┘
                          │ Databricks Notebook (Autoloader)
                          ▼                         
┌─────────────────────────────────────────────────────────────────┐
│              BRONZE LAYER (Delta / ADLSg2)                      │
│                                                                 |
|  ├── rebrickable/lego/sets                                      │
│  ├── rebrickable/lego/themes                                    │
│  ├── rebrickable/users/sets                                     │
│  ├── rebrickable/users/profile                                  |
|  ├── rebrickable/downloads/*                                    |
|                                                                 │
│  Format: Delta | No Partitioned | Autoloader | Databricks Job   | 
└─────────────────────────┬───────────────────────────────────────┘
                          │ Databricks Notebook (Transformation)
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│              SILVER LAYER (Cleaned / ADLSg2)                    │
│                                                                 │
│  ├── silver_sets/                                               │
│  ├── silver_themes/                                             │
│  ├── silver_profile/                                            │
│  └── silver_user_sets/                                          |
|                                                                 │
│  Format: Delta | No partitioning | Registered : Unity Catalog   │
└─────────────────────────┬───────────────────────────────────────┘
                          │ Databricks Notebook
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│              GOLD LAYER (Star Schema / ADLSg2)                  │
│                                                                 │
│  ├── dim_lego_set/                                              │
│  ├── dim_rebrickable_profile/                                   │
│  ├── dim_date/                                                  │
│  └── fact_owned_sets/                                           │
│  Format: Delta | Registered : Unity Catalog | SCD: Type 1       │
└─────────────────────────────────────────────────────────────────┘
```
 
---

## End-to-End Pipeline Flow

The entire platform is orchestrated by a **single ADF master pipeline** — `PL_Rebrickable_Orchestrator_Master`. It handles secret retrieval, ingestion, failure detection, alerting, and triggers all Databricks workloads in the correct order.

![Main Architecture](assets/PL_Rebrickable_Orchestrator_Master.png)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│            PL_Rebrickable_Orchestrator_Master                               │
│                                                                             │
│  ┌─────────────────────────────────────────────────┐                        │
│  │  Key Vault Secret Retrieval (parallel)           │                       │
│  │  Web_Get_API_Key    Web_Get_Username             │                       │
│  │  Web_Get_Password   Web_Get_LogicApp_URL         │                       │
│  └──────────────────────────┬──────────────────────┘                        │
│                             │ all succeeded                                 │
│                             ▼                                               │
│               Web_Generate_User_Token                                       │
│               POST /api/v3/users/_token/                                    │
│               → receives user_token for user endpoints                      │
│                             │                                               │
│               ┌─────────────┴─────────────┐                                 │
│               │                           │  (parallel)                     │
│               ▼                           ▼                                 │
│  ForEach_API_Endpoints        ForEach_Downloads_CSV                         │
│  batchCount: 2                batchCount: 5                                 │
│  ├── lego/sets                ├── sets.csv.gz                               │
│  ├── lego/themes              ├── themes.csv.gz                             │
│  ├── users/sets               ├── parts.csv.gz                              │
│  ├── users/profile            ├── colors.csv.gz                             │
│  └── + others                 └── + others                                  │
│  On failure: SetVariable(apiFailure=true)                                   │
│              + Logic App alert per entity                                   │
│               │                                                             │
│               ▼                                                             │
│  If_Check_Ingestion_Status                                                  │
│  condition: apiFailure == true                                              │
│               │                           │                                 │
│         TRUE  │                    FALSE  │                                 │
│               ▼                           ▼                                 │
│     Fail_Ingestion_Pipeline     Job_Bronze_Ingestion (Databricks Job)       │
│     + Logic App alert                     │ succeeded                       │
│                                           ▼                                 │
│                            Notebook_Silver_Transformations                  │
│                                           │ succeeded                       │
│                                           ▼                                 │
│                            Job_Gold_Dimensions (Databricks Job)             │
│                            goldParameters → ForEach → 03_gold_dimensions    │
│                                           │ succeeded                       │
│                                           ▼                                 │
│                            Notebook_Gold_Facts                              │
│                                           │                                 │
│               ┌───────────────────────────┘                                 │
│               ▼                                                             │
│  Web_Send_Pipeline_Failure_Alert (on any failure in chain)                  │
│  Logic App → email alert with RunId, pipeline name, failed activity         │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## ⭐ Star Schema (Gold Layer)
 
```
                         ┌──────────────────┐
                         │    dim_date      │
                         │──────────────────|
                         │ date_key (PK)    │
                         │ full_date        │
                         │ year             │
                         │ quarter          │
                         │ month            │
                         │ month_name       │
                         │ day              │
                         │ day_of_week      │
                         │ week_of_year     │
                         │ is_weekend       │
                         └────────┬─────────┘
                                  │ date_key
                                  │
┌──────────────────────┐          │          ┌───────────────────────┐
│ dim_rebrickable_     │          │          │    dim_lego_set       │
│ profile              │          │          │───────────────────────│
│──────────────────────│          │          │ set_key (PK)          │
│ profile_key (PK)     │──────────┼──────────│ set_num               │
│ profile_id           │ profile  │  set_key │ set_name              │
│ username             │   _key   │          │ year_released         │
│ create_date          │          │          │ num_parts             │
│ update_date          │   ┌──────┴──────┐   │ theme_name            │
│ modified_date        │   │fact_owned   │   │ img_url               │
└──────────────────────┘   │    _sets    │   │ set_url               │
                           │─────────────│   │ create_date           │
                           │profile_key  │   │ update_date           │
                           │  (FK)       │   │ modified_date         │
                           │set_key (FK) │   └───────────────────────┘
                           │date_key (FK)│
                           │price        │
                           │create_date  │
                           └─────────────┘
```
### Table Descriptions

| Table | Type | Grain | Source |
|---|---|---|---|
| `dim_lego_set` | Dimension | One row per Lego set | `silver_sets` JOIN `silver_themes` |
| `dim_rebrickable_profile` | Dimension | One row per tracked user account | `silver_profile` |
| `dim_date` | Dimension | One row per calendar day 1949–2030 | Generated from sequence |
| `fact_owned_sets` | Fact | One row per user × set | `silver_user_sets` |
 
---
 
## Technology Stack
 
| Component | Technology |
|---|---|
| **Ingestion** | Azure Data Factory (ADF) |
| **Storage** | Azure Data Lake Storage Gen2 (ADLS) |
| **Transformations** | Azure Databricks (PySpark) |
| **File Format** | Delta Lake |
| **Governance** | Unity Catalog |
| **Secret Management** | Azure Key Vault |
| **Alerting** | Azure Logic Apps |
| **Catalog** | rebrickable (Unity Catalog) |
| **Scheduling**| ADF Triggers|
| **Authentication** | Access Connector for Azure Databricks |
| **Orchestration**| Azure Data Factory|
 
---

## Azure Resources

![Main Architecture](assets/ResourceGroup.png)

---

## Useful Images to Understand the Project More

| Reference | Image |
|-----------|-------|
| <a id="containers"></a>ADLS Containers | ![Container](assets/Containers.png) |
| <a id="datasets"></a>ADF Datasets | ![Datasets](assets/Datasets.png) |
| <a id="lifecycle"></a>Lifecycle Management | ![DataLifecycleManagement](assets/DataLifecycleManagement.png) |
| <a id="linkedservices"></a>Linked Services | ![LinkedServices](assets/LinkedServices.png) |
| <a id="logicapp"></a>Logic App Alert | ![LogicApp](assets/LogicApp.png) |
| <a id="keyvault"></a>Key Vault Secrets | ![KeyVault](assets/KeyVault.png) |
| <a id="entraid"></a>Entra ID Groups | ![MSEntraGp](assets/MSEntraGp.png) |
| <a id="databricks"></a>Databricks Workspace | ![DatabricksWorkspace](assets/DatabricksWorkspace.png) |
| <a id="jobs"></a>Databricks Jobs | ![jobs](assets/Jobs.png) |
| <a id="apifail"></a>API Copy Failure Alert | ![CopyAPIFails](assets/CopyAPIFails.png) |
| <a id="downloadfail"></a>Downloads Copy Failure Alert | ![CopyDownloadFails](assets/CopyDownloadFails.png) |
| <a id="notebookfail"></a>Notebook Failure Alert | ![NotebookFails](assets/NotebookFails.png) |

---

## How to Run this Project

1. **Azure resources** — Create the resource group and services listed in the Technology Stack table

2. **Key Vault and ADLS containers** — Add [Secrets](#keyvault) and create [Containers](#containers) as shown in the pictures

3. **Unity Catalog** — Register external locations pointing to each container 

4. **Entra ID Groups** — Create two security groups ([Entra ID setup](#entraid)) for permission management

5. **Permissions (Storage Account)** — Add the Access Connector and the ADF managed identity to the `sg-rebrickable-storage-access` group. Grant this group the `Storage Blob Data Contributor` role on the ADLS storage account through strorage Account's Access Control tab

6. **Permissions (Key Vault)** — Add the ADF managed identity to the `sg-rebrickable-keyvault-access` group. Grant this group `Get` and `List` secret permissions on the Key Vault through Key Vault's Access Policies ([Key Vault setup](#keyvault))

7. **Permisions (Databricks)** — Register external locations in Unity Catalog and grant `READ FILES` / `WRITE FILES` permissions 

8. **Permissions (ADF)** — Grant the ADF managed identity access to: the Databricks cluster, Unity Catalog external locations, and notebook

9. **ADF** — Import the pipeline JSON from `/adf/`, create [Linked Services](#linkedservices) and [Datasets](#datasets)

10. **Unity Catalog permissions** — Azure RBAC on ADLS is not enough. `USE CATALOG`, `USE SCHEMA`, and `READ FILES` / `WRITE FILES` on external locations must all be granted explicitly inside Unity Catalog. Missing any one level blocks access entirely.

11. **Databricks** — Import notebooks from `/notebooks/` (Provide Job ID),  Jobs files from `/Jobs/` (Provide cluster ID in Jobs)

12. **Lifecycle Management** — Configure [data lifecycle policies](#lifecycle) for cost optimization

13. **Run** — Debug `PL_Rebrickable_Orchestrator_Master` in ADF. Monitor [failure alerts](#apifail) for API copies, [downloads failures](#downloadfail), and [notebook failures](#notebookfail). Set the Trigger according to your needs.

---

## Problems Solved During Development

- **Permissions for ADF and Azure Databrikcs** 
- **API pagination** — Rebrickable returns paginated results; ADF `AbsoluteURL` body `next` 
  handles this automatically
- **API rate limiting** — handled via ADF retry logic (2 retries, 30s interval) and request 
  interval on the REST source
- **Nested JSON arrays** — Rebrickable wraps paginated results in a `results` key.
  Autoloader reads each top-level JSON key as a column, inferring the `results` array
  as `StringType` (raw JSON string) rather than a typed array — making `explode()`
  inapplicable directly since it requires `ArrayType`. Solved by defining an explicit
  `ArrayType(StructType([...]))` schema, using `from_json()` to parse the string column
  into a typed array, then `explode()` to flatten it into individual rows, followed by
  selecting the individual struct fields in PySpark.

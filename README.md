# Qversity Data Stack - Cali

Hello, this is my Qversity 2026 project. This is a complete data engineering process where we extract, transform, load data and then explore it using powerbi. The data is a fintech banking dataset, and the goal is to create a data pipeline that ingests the data, processes it, and then creates a dashboard with key metrics.

## About me

My name is Felipe Barreto
My email is pipe.barreto07@gmail.com
And I'm from the Cali cohort of Qversity 2026

## Configuration

First of all, this project runs using the docker compose file you can find on the root of this repository, it uses a modified image of apache/airflow:2.7.3-python3.11, which adds java for spark and some permissions to make sure airflow and spark can access the necessary files and folders.

we also have a .env.example file, when you want to run the project, you must make sure you have a .env file, use the .env.example as a template, and fill in the variables with the appropriate values.

### .env Variables

#### PostgreSQL Configuration
- POSTGRES_USER: The username for the PostgreSQL database
- POSTGRES_PASSWORD: The password for the PostgreSQL database
- POSTGRES_DB: The name of the PostgreSQL database
- DATA_LINK_URL: The URL to download the fintech banking dataset
- POSTGRES_CPU_LIMIT: The CPU limit for the PostgreSQL container
- POSTGRES_MEM_LIMIT: The memory limit for the PostgreSQL container
- TZ: The timezone configuration

#### Airflow Configuration
- AIRFLOW_ADMIN_USERNAME: The username for the Airflow admin user
- AIRFLOW_ADMIN_PASSWORD: The password for the Airflow admin user
- AIRFLOW_ADMIN_FIRSTNAME: The first name for the Airflow admin user
- AIRFLOW_ADMIN_LASTNAME: The last name for the Airflow admin user
- AIRFLOW_ADMIN_EMAIL: The email for the Airflow admin user
- AIRFLOW__CORE__EXECUTOR: The executor to use for Airflow (e.g. LocalExecutor OR SequentialExecutor)
- AIRFLOW__CORE__PARALLELISM: The maximum number of task instances that can run concurrently
- AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG: The maximum number of active tasks per DAG
- AIRFLOW_WEBSERVER_CPU_LIMIT: The CPU limit for the Airflow webserver container
- AIRFLOW_WEBSERVER_MEM_LIMIT: The memory limit for the Airflow webserver container
- AIRFLOW_SCHEDULER_CPU_LIMIT: The CPU limit for the Airflow scheduler container
- AIRFLOW_SCHEDULER_MEM_LIMIT: The memory limit for the Airflow scheduler container

### other configurations
- RESET_DATA: If true, airflow will run a task to reset the data base and the local data

## Project overview

### structure 
- dags/: Contains the Airflow DAG definition and tasks
- data/raw/: Contains the initial JSON files and currencies.json, which is used to store the found currencies in the dataset
- data/EDA/: Contains the flattened data in parquet format, which is then used to explore the data in the EDA notebook
- dbt/macros/: Contains the dbt macros that were used to clean the information in the silver and gold schemas
- dbt/models/bronze/: Contains the source.yml, which defines the staging tables created by spark
- dbt/models/silver/: Contains the silver models, which consume the staging tables created by spark and clean them into the silver schema. it also contains the tests for the silver models
- dbt/models/gold/: Contains the gold models, which consume the silver tables and create the final models used for analytics, it also contains the tests for the gold models
- dbt/: Contains dbt project configuration files
- EDA/: Contains the EDA notebook, which is used to explore the data in it's silver staging form
- logs/: Contains the logs for the Airflow tasks
- modules/: Contains the custom python modules used in the Airflow tasks. It imports functions from the spark directory and calls dbt using the scripts in the scripts directory
- powerbi/: Contains Screenshots of the PowerBI dashboard and the .pbix file with the dashboard itself
- scripts/: Contains two scripts, init-db.sql, which is used to initialize the PostgreSQL database with the necessary extensions and configurations, and run-dbt.sh, which is used to install the dbt dependencies
- scripts/dbt_gold/: Contains all the bash scripts to run all create and test for the gold schema
- scripts/dbt_silver/: Contains all the bash scripts to run all create and test for the silver schema
- spark/: Contains the PySpark script used to flatten the data from the bronze schema into the silver schema
- docker-compose.yml: The docker compose file used to run the infrastructure for the project, it defines the services for Airflow and PostgreSQL, and uses a custom Dockerfile for Airflow to add java and permissions for spark
- Dockerfile.airflow: The custom Dockerfile used to create the Airflow image with java and permissions for spark
- requirements.txt: The requirements file used to install the necessary python dependencies for the Airflow tasks and the PySpark script

### logic

My thought process with this project was that airflow should only consume code from one place, as it helped me keep tidy. With this in mind, you will see airflow always imports functions from the modules/ directory, those functions then call the necessary code from spark/ and dbt/ to run the tasks, this way, all the logic is contained in the modules/ directory, and airflow just calls those functions, this also makes it easier to test the code, as you can test the functions in the modules/ directory without having to run the entire Airflow DAG.

### Running the project

To run the project you must have docker and docker compose installed, then you can run the following command in the root of the project:

```
docker compose up -d
```
Do keep in mind the memory and CPU limits you set in the .env file, parallel task consume a lot of resources.

Once everthing is up, you can go to http://localhost:8080, use the username and password from the .env file to log in. After this, you should see the DAG named qversity_dag, you can trigger it manually by clicking on the play button, or unpause it, which should trigger it to run automatically and run daily from there on.

If you don't see the dag, please refresh the page

All the dbt commads are hidden and you should not have to run them manually, however if you want to check them out, you can find them in the scripts/dbt_gold/ and scripts/dbt_silver/ 

Here's one
```
#!/bin/bash
# scripts/run_dbt.sh
set -e # Exit immediately if dbt returns a non-zero status code

echo "=== Starting dbt Transformations ==="

# Execute dbt run pointing only to the accounts model file
dbt run --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt --target dev --select accounts

echo "=== dbt Transformations Completed Successfully ==="
```

This one is for the silver accounts model, it runs a dbt command to run the account model.

The --project-dir and --profiles-dir flags are used to specify the location of the dbt project and profiles, which are necessary for dbt to run. The --target flag is used to specify the target environment, which is dev in this case. The --select flag is used to specify which model to run, in this case, it's the accounts model.

The test scripts are similar:

```#!/bin/bash
# scripts/run_dbt.sh
set -e # Exit immediately if dbt returns a non-zero status code

echo "=== Starting dbt Transformations ==="

# Execute dbt test pointing only to the accounts model file
dbt test --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt --target dev --select accounts

echo "=== dbt Transformations Completed Successfully ==="
```

The key difference is the use of the key word test instead of run, which tells dbt to run the tests for the specified model instead of running the model itself.

test can be found in the dbt/models/silver/ and dbt/models/gold/ directories, they are named schema.yml, this fail contains all test but only runs the one we call in the dbt test script, this is the use for the --select flag, which allows us to specify which model's tests we want to run.


### Goal architecture

#### Bronze

```mermaid
flowchart TB
    bronze["bronze.raw_fintech_data"]
    fields["id: SERIAL PK<br/>data: JSONB NOT NULL<br/>load_timestamp: TIMESTAMP DEFAULT CURRENT_TIMESTAMP"]

    bronze --> fields
```

We use this as the single source of truth for the data, we just dump the json file into this table and then we use spark to flatten it and create the staging tables in the silver schema.

#### Silver Staging
```mermaid
erDiagram
  STG_CUSTOMERS {
    INT record_id PK
    VARCHAR customer_id
    VARCHAR first_name
    VARCHAR last_name
    VARCHAR email
    VARCHAR phone_number
    VARCHAR date_of_birth
    VARCHAR gender
    VARCHAR nationality
    VARCHAR city
    VARCHAR country
    TEXT address
    DOUBLE lat
    DOUBLE lon
    VARCHAR registration_date
    VARCHAR kyc_status
    DOUBLE risk_score
    VARCHAR customer_segment
    VARCHAR relationship_manager
    VARCHAR status
    TIMESTAMP load_timestamp
  }

  STG_ACCOUNTS {
    INT record_id PK
    VARCHAR customer_id FK
    VARCHAR account_id
    VARCHAR account_type
    VARCHAR currency
    DOUBLE balance
    DOUBLE credit_limit
    DOUBLE interest_rate
    VARCHAR opened_date
    VARCHAR status
    VARCHAR branch_code
    TIMESTAMP load_timestamp
  }

  STG_TRANSACTIONS {
    INT record_id PK
    VARCHAR customer_id FK
    VARCHAR account_id FK
    VARCHAR transaction_id
    VARCHAR date
    VARCHAR amount
    VARCHAR currency
    VARCHAR type
    VARCHAR category
    VARCHAR merchant
    VARCHAR channel
    VARCHAR status
    TEXT description
    TIMESTAMP load_timestamp
  }

  STG_LOANS {
    INT record_id PK
    VARCHAR customer_id FK
    VARCHAR loan_id
    VARCHAR type
    VARCHAR currency
    DOUBLE principal
    DOUBLE outstanding_balance
    DOUBLE interest_rate
    DOUBLE term_months
    DOUBLE monthly_payment
    VARCHAR start_date
    VARCHAR end_date
    VARCHAR status
    DOUBLE days_past_due
    VARCHAR collateral_type
    TIMESTAMP load_timestamp
  }

  STG_CREDIT_INFO {
    INT record_id PK
    VARCHAR customer_id FK
    DOUBLE credit_score
    VARCHAR currency
    DOUBLE utilization_pct
    DOUBLE total_limit
    DOUBLE total_used
    DOUBLE num_credit_accounts
    DOUBLE oldest_account_age_months
    DOUBLE late_payments_12m
    DOUBLE inquiries_6m
    TEXT bankruptcy_flag
    TIMESTAMP load_timestamp
  }

  STG_DIGITAL_ENGAGEMENT {
    INT record_id PK
    VARCHAR customer_id FK
    BOOLEAN mobile_app_registered
    BOOLEAN web_banking_registered
    VARCHAR last_login_date
    DOUBLE avg_monthly_logins
    VARCHAR preferred_channel
    TEXT push_notifications
    TEXT paperless_statements
    TIMESTAMP load_timestamp
  }

```

Because it's a staging layer, we do not care about foreign keys

This tables are created by spark, they flatten the data from the bronze table, also they use the load_timestamp column to keep track of that, if they find a duplicate record, they will keep the newest one and discard the older one.

If your using the LocalExecutor, this tasks can run in parallel, speeding up the processes by a lot, multiple spark sessions are created to run the different flattening scripts at the same time, just keep in mind the resources you have allocated for Airflow, as spark can consume a lot of resources when running multiple sessions at the same time.

After all is uploaded, we can now use dbt to clean up the data and create our silver and gold schemas.

#### Silver

```mermaid
  erDiagram
    CUSTOMERS {
      INT record_id
      VARCHAR customer_id
      VARCHAR first_name
      VARCHAR last_name
      VARCHAR email
      VARCHAR phone_number
      VARCHAR date_of_birth
      INTEGER customer_age
      VARCHAR age_bucket
      VARCHAR gender
      VARCHAR nationality
      VARCHAR city
      VARCHAR country
      TEXT customer_address
      DOUBLE lat
      DOUBLE lon
      VARCHAR registration_date
      INTEGER customer_tenure_years
      VARCHAR kyc_status
      DOUBLE risk_score
      VARCHAR customer_segment
      VARCHAR relationship_manager
      VARCHAR customer_status
      VARCHAR analytical_risk_profile
      VARCHAR marketing_priority_segment
      TIMESTAMP load_timestamp
    }

    ACCOUNTS {
      VARCHAR customer_id 
      VARCHAR account_id
      VARCHAR account_type
      VARCHAR currency
      DOUBLE balance
      DOUBLE credit_limit
      DOUBLE interest_rate
      VARCHAR opened_date
      VARCHAR status
      VARCHAR branch_code
      DOUBLE balance_usd
      DOUBLE credit_limit_usd
    }

    TRANSACTIONS {
      VARCHAR account_id FK
      VARCHAR transaction_id
      DATE transaction_date
      DOUBLE amount
      VARCHAR currency
      VARCHAR transaction_type
      VARCHAR category
      VARCHAR merchant
      VARCHAR channel
      VARCHAR transaction_status
      TEXT transaction_description
      DOUBLE amount_usd
    }

    LOANS {
      VARCHAR customer_id FK
      VARCHAR loan_id
      VARCHAR loan_type
      VARCHAR currency
      DOUBLE principal
      DOUBLE outstanding_balance
      DOUBLE interest_rate
      DOUBLE term_months
      DOUBLE monthly_payment
      DATE start_date
      DATE end_date
      VARCHAR loan_status
      DOUBLE days_past_due
      VARCHAR collateral_type
      DOUBLE principal_usd
      DOUBLE outstanding_balance_usd
      DOUBLE monthly_payment_usd
    }

    CREDIT_INFO {
      VARCHAR customer_id FK
      DOUBLE credit_score
      VARCHAR currency
      DOUBLE utilization_pct
      DOUBLE total_limit
      DOUBLE total_used
      DOUBLE num_credit_accounts
      DOUBLE oldest_account_age_months
      DOUBLE late_payments_12m
      DOUBLE inquiries_6m
      BOOLEAN bankruptcy_flag
      DOUBLE total_limit_usd
      DOUBLE total_used_usd
    }

    DIGITAL_ENGAGEMENT {
      VARCHAR customer_id FK
      BOOLEAN mobile_app_registered
      BOOLEAN web_banking_registered
      DATE last_login_date
      DOUBLE avg_monthly_logins
      VARCHAR preferred_channel
      BOOLEAN push_notifications
      BOOLEAN paperless_statements
    }

    CUSTOMERS ||--o{ ACCOUNTS : customer_id
    CUSTOMERS ||--o{ LOANS : customer_id
    CUSTOMERS ||--o{ CREDIT_INFO : customer_id
    CUSTOMERS ||--o{ DIGITAL_ENGAGEMENT : customer_id
    ACCOUNTS ||--o{ TRANSACTIONS : account_id
  ```

Here are the results of dbt, one of the main things I loved from dbt were macros. Most columns had similar problems, or I just didn't trust them, so creating a few macros was a quick and easy why to perform repetitive cleaning tasks and cast the data into the right types. 

As mentioned before, dbt seed was also used, it created a temporary table with contained the exchange rates of all the currencies found, with this we created new columns with standardized values in usd, which we then used in the gold schema to create some of the key metrics for the executive dashboard while maintaining the original values in their original currencies in case they're needed later on.

I also decided not to drop null values from here, or outliers. All numerics that should be positive were cleaned but not outliers as I believe they can be useful to detect anomalies or high value customers in banking, and they can be filtered out in powerbi or the gold schema if needed, but I wanted to keep them in the silver schema for flexibility.

The calculated fields that were asked for in the guide document were created, such a tenure and date of birth.

#### Gold

```mermaid

erDiagram
    DIM_EXECUTIVE_OVERVIEW {
        VARCHAR customer_id PK
        VARCHAR first_name
        VARCHAR last_name
        VARCHAR customer_segment
        VARCHAR customer_status
        VARCHAR analytical_risk_profile
        VARCHAR marketing_priority_segment
        VARCHAR country
        VARCHAR city
        DOUBLE lat
        DOUBLE lon
        DOUBLE credit_score
        DOUBLE utilization_pct
        DOUBLE total_limit_usd
        DOUBLE total_used_usd
        DOUBLE num_credit_accounts
        DOUBLE oldest_account_age_months
        DOUBLE late_payments_12m
        DOUBLE inquiries_6m
        BOOLEAN bankruptcy_flag
        DOUBLE liquid_assets_usd
        DOUBLE credit_assets_usd
        DOUBLE total_aum_usd
        DOUBLE fee_revenue_usd
        DOUBLE estimated_annual_interest_revenue_usd
        DOUBLE total_combined_revenue_usd
        INT total_active_accounts
        INT total_active_loans
        DOUBLE historical_transacted_volume_usd
        BOOLEAN is_active_last_30d
        TIMESTAMP last_sync_timestamp
    }

    DIM_CUSTOMER_ENGAGEMENT {
        VARCHAR customer_id PK
        VARCHAR customer_segment
        VARCHAR customer_status
        VARCHAR gender
        DATE registration_date
        INTEGER acquisition_year
        INTEGER acquisition_month
        VARCHAR acquisition_cohort
        INTEGER customer_age
        VARCHAR age_bucket
        VARCHAR kyc_status
        BOOLEAN is_kyc_verified_flag
        BOOLEAN is_mobile_app_registered
        BOOLEAN is_web_banking_registered
        BOOLEAN has_push_notifications_enabled
        BOOLEAN has_paperless_statements_enabled
        DOUBLE avg_monthly_logins
        VARCHAR digital_adoption_segment
        VARCHAR preferred_engagement_channel
        DATE last_login_date
    }

    DIM_CREDIT_RISK {
        VARCHAR loan_id PK
        VARCHAR customer_id FK
        VARCHAR customer_segment
        VARCHAR customer_status
        VARCHAR analytical_risk_profile
        VARCHAR loan_type
        VARCHAR loan_status
        DOUBLE principal_usd
        DOUBLE outstanding_balance_usd
        DOUBLE interest_rate
        DOUBLE term_months
        DOUBLE credit_score
        VARCHAR credit_score_tier
        DOUBLE credit_utilization_pct
        BOOLEAN has_bankruptcy_flag
        DOUBLE bureau_late_payments_12m
        DOUBLE estimated_annual_interest_income_usd
        DOUBLE days_past_due
        VARCHAR delinquency_dpd_bucket
        BOOLEAN is_delinquent_flag
    }

    DIM_REVENUE_TRANSACTIONS {
        DATE transaction_date PK
        VARCHAR category PK
        VARCHAR channel PK
        VARCHAR transaction_type PK
        VARCHAR original_currency PK
        VARCHAR customer_id FK
        VARCHAR account_id FK
        VARCHAR account_type
        INT total_transaction_volume
        DOUBLE total_transaction_value_usd
        DOUBLE avg_ticket_size_usd
        DOUBLE failure_rate_percentage
        VARCHAR day_of_week_name
        INT successful_transactions_count
        INT failed_transactions_count
        DOUBLE direct_fee_revenue_usd
    }

    DIM_EXECUTIVE_OVERVIEW ||--|| DIM_CUSTOMER_ENGAGEMENT : customer_id
    DIM_EXECUTIVE_OVERVIEW ||--|| DIM_CREDIT_RISK : customer_id
    DIM_EXECUTIVE_OVERVIEW ||--o{ DIM_REVENUE_TRANSACTIONS : customer_id
    

```

For the gold schemas, I based them after the 4 dashboards we where asked for:

- Executive Overview: High-level KPIs: customers, assets under management, geographic
distribution, segment mix, customer status.
- Revenue & Transactions: Volume and value trends, categories, channels, average ticket
sizes, failure rates.
- Risk & Credit: Credit score distribution, delinquency, utilization vs delinquency, loan
portfolio composition, days past due.
- Customer & Engagement: Acquisition trends, age distribution, digital adoption, preferred
channels, KYC status.

I created the categorical buckets based on this instructions, and added more fields as I answered the questions later in the guide document, such as original currency in the revenue transactions view.

O yeah, this are not physical tables, all gold tables are views.

## EDA
This task I did after the flattening task, it creates the parquet files which are then consumed in the EDA notebook.

What I learned from the EDA exploration is that no date type was to be trusted. Most, if not all, columns had some sort of problem, so much so that I still found some issues while creating the powerbi dashboards. Specifically, the date columns, they had multiple formats and sometimes it wasn't clear if a number was a day or month, which caused a lot of problems, I probably missed some here.

But most of the problems were missing values, blank string values, spaces before or after values, minor typos in the categorical values, numerical values with string values, some values in spanish, and the date formats, which were all over the place.

As I mentioned during the Schemas, I did not drop null values, as they were few enough that I could just ignore them, and I didn't want to lose any data, as they can be useful for some analysis, such as detecting anomalies or high value customers.

Same with outliers, although they can be useful to detect anomalies or high value customers, however they did seem to flatten my graphs in powerbi.

## Insights found in powerbi

I discovered I'm not a great designer and could not fit all the information in 4 dashboards, so I focused on creating a graph for each question in the guide document. All graphs have the name of the question they are trying to answer, so you can easily find them in the .pbix file.

Also, as asked, powerbi consumes directly from the gold schema using powerbi desktop ability to connect to a postgres database, I just had to put the connection details and then I could select the views I wanted to use for the dashboards.

### Overview of the dashboards and it's questions

- Revenue & Profitability: 

![Revenue & Profitability](powerbi/screenshots/Revenue_&_profitability.png)

- Risk & Credit:

![Risk & Credit](powerbi/screenshots/Risk_&_Credit_Report.png)

- Customer demographics:

![Customer demographics](powerbi/screenshots/Customer_Demographics.png)

- Transaction Patterns: 

I could not fit this one in one dashboard, so we have two here. 

![Transaction Patterns1](powerbi/screenshots/Transaction_patterns1.png)

![Transaction Patterns2](powerbi/screenshots/Transactional_patterns2.png)

- Digital Engagement:

![Digital Engagement](powerbi/screenshots/Digital_engagement.png)

- Product Analysis:

![Product Analysis](powerbi/screenshots/Product_Analysis.png)


## Airflow explanation

- task 0: If the RESET_DATA variable is set to true, it runs a task to reset the database and the local data, this is useful for testing purposes, as it allows you to start from a clean slate without having to manually delete the data and reset the database.

- task 1: Uses python and the requests library to download the data from the provided URL.

- task 2: Saves the raw json file to the data/raw directory

- task 3: Saves the objects in the json file to the bronze schema in PostgresSQL

- task 4-9: Runs the spark flattening scripts for each table, it also extracts the currencies and adds them to the currencies.json file.

- task 10: this task uses dbt and the currency to consume another API to get all the exchange rates for the found currencies and creates a csv file inside /dbt/data, so later dbt can use it as a seed file to create the necessary tables for the currency exchange rates in the silver schema

- task 11: runs a dbt command to load all necessary dependencies for dbt

- task 13-17: runs all the dbt models and test for the silver schema and uploads them to the database. Although not all need the dbt load seed, it seems dbt does not like it when you run other dbt commands before running dbt seed, and causes errors, because of this all clean depend on the load seed task, this way we make sure dbt seed is always run before any other dbt command, and we avoid any potential errors.

- task 18-21: runs all the dbt models and test for the gold schema and uploads them to the database


### Dependencies

![Final DAG](img/final_dag.png)




## Testing

This project has been tested with LocalExecutor starting in the silver tag, before that tag only SequentialExecutor was tested, so you may encounter some issues if you try to run it with LocalExecutor before that tag.

This project has been tested for up to 4 parallel tasks in Airflow, with 2g of memory allocated to the webserver and scheduler, it did throttle a bit so if you wish to run it with said amount of parallelism, I would recommend giving it more resources if possible. 

The example env comes with 2 parallel tasks and 1g of memory allocated to the webserver and scheduler, this also runs but again, if you can give it more resources it will run better, but it should be fine with 1g of memory and 2 parallel tasks.

Spark did have some issues with parallelism, it sometimes fails instantly but on retry it works fine, I believe it something to do with the creating of SparkSessions, however after the retry it works fine. But again, it was tested up to 4 parallel tasks, I make no promises after that.

The SequentialExecutor was tested with all jobs, however, I do not recommend it as it will take a very long time to run.

## Other relevant information

The guide document did state to use apache/airflow:2.7.3-python3.11, however I had some issues with spark in this image, as by default it does not come with java, and spark needs java. So, that's why there's a custom Dockerfile, it still uses apache/airflow:2.7.3-python3.11 as the base image, but it adds a jre for spark and some permissions to make sure airflow and spark can accesses and create the necessary files and folders.

Also, I have encountered problems after pulling and running the project from another directory that I never encountered before, for example, dbt now doesn't like multiple workers calling dbt seed at the same time. I never encountered this problem before, this does not give me high hopes for previous version of this project, if you encounter this problem, try running it as a SequentialExecuter, this should avoid any issues with parallelism.

Also, .gitattributes was added, turns out windows changes the sh files from LF to CRLF, which causes issues when running the scripts in a linux environment, so I added the .gitattributes file to make sure all sh files are checked out with LF, this way we avoid any potential issues with line endings when running the scripts in different environments.

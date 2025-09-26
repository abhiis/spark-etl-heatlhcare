"""
Main ETL Pipeline for Healthcare Data Processing
"""
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import *
from pyspark.sql.types import *
import logging
from pathlib import Path
from typing import Dict, List, Any
import json

logger = logging.getLogger(__name__)

class HealthcareETLPipeline:
    """Main ETL pipeline for processing healthcare data"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.spark.conf.set("spark.sql.adaptive.enabled", "true")
        self.spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        logger.info("Initializing HealthcareETLPipeline...")
        
        # Data paths
        self.raw_data_path = "data/raw"
        self.processed_data_path = "data/processed"
        self.warehouse_path = "data/warehouse"
        
        # Create output directories
        Path(self.processed_data_path).mkdir(parents=True, exist_ok=True)
        Path(self.warehouse_path).mkdir(parents=True, exist_ok=True)

    def extract_data(self) -> Dict[str, DataFrame]:
        """Extract data from various sources"""
        logger.info("📥 Extracting data from sources...")
        
        extracted_data = {}
        
        try:
            # Extract patients data
            patients_df = self.spark.read.option("header", "true").csv(f"{self.raw_data_path}/patients.csv")
            extracted_data["patients"] = patients_df
            logger.info(f"✅ Extracted patients: {patients_df.count()} records")
            
            # Extract medical records data
            medical_records_df = self.spark.read.option("header", "true").csv(f"{self.raw_data_path}/medical_records.csv")
            extracted_data["medical_records"] = medical_records_df
            logger.info(f"✅ Extracted medical records: {medical_records_df.count()} records")
            
            # Extract claims data
            claims_df = self.spark.read.option("header", "true").csv(f"{self.raw_data_path}/claims.csv")
            extracted_data["claims"] = claims_df
            logger.info(f"✅ Extracted claims: {claims_df.count()} records")
            
            # Extract providers data
            providers_df = self.spark.read.option("header", "true").csv(f"{self.raw_data_path}/providers.csv")
            extracted_data["providers"] = providers_df
            logger.info(f"✅ Extracted providers: {providers_df.count()} records")
            
        except Exception as e:
            logger.error(f"❌ Error extracting data: {e}")
            raise
        
        return extracted_data

    def transform_patients(self, patients_df: DataFrame) -> DataFrame:
        """Transform patients data"""
        logger.info("🔄 Transforming patients data...")
        
        try:
            # Data type conversions
            transformed_df = patients_df.withColumn("date_of_birth", to_date(col("date_of_birth"), "yyyy-MM-dd")) \
                .withColumn("created_at", to_timestamp(col("created_at"), "yyyy-MM-dd HH:mm:ss")) \
                .withColumn("updated_at", to_timestamp(col("updated_at"), "yyyy-MM-dd HH:mm:ss"))
            
            # Calculate age
            transformed_df = transformed_df.withColumn("age", 
                floor(months_between(current_date(), col("date_of_birth")) / 12))
            
            # Add data quality flags
            transformed_df = transformed_df.withColumn("has_valid_email", 
                col("email").rlike("^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$"))
            
            transformed_df = transformed_df.withColumn("has_valid_phone", 
                col("phone").rlike("^\\d{3}-\\d{3}-\\d{4}$"))
            
            # Add derived fields
            transformed_df = transformed_df.withColumn("age_group",
                when(col("age") < 18, "Pediatric")
                .when(col("age").between(18, 64), "Adult")
                .otherwise("Senior"))
            
            logger.info("✅ Patients data transformation completed")
            return transformed_df
            
        except Exception as e:
            logger.error(f"❌ Error transforming patients data: {e}")
            raise

    def transform_medical_records(self, medical_records_df: DataFrame) -> DataFrame:
        """Transform medical records data"""
        logger.info("🔄 Transforming medical records data...")
        
        try:
            # Data type conversions
            transformed_df = medical_records_df.withColumn("visit_date", to_date(col("visit_date"), "yyyy-MM-dd")) \
                .withColumn("follow_up_date", to_date(col("follow_up_date"), "yyyy-MM-dd")) \
                .withColumn("created_at", to_timestamp(col("created_at"), "yyyy-MM-dd HH:mm:ss")) \
                .withColumn("updated_at", to_timestamp(col("updated_at"), "yyyy-MM-dd HH:mm:ss"))
            
            # Parse JSON fields
            transformed_df = transformed_df.withColumn("vital_signs_parsed", 
                from_json(col("vital_signs"), MapType(StringType(), StringType())))
            
            transformed_df = transformed_df.withColumn("medications_parsed", 
                from_json(col("medications_prescribed"), ArrayType(StringType())))
            
            transformed_df = transformed_df.withColumn("procedures_parsed", 
                from_json(col("procedures_performed"), ArrayType(StringType())))
            
            transformed_df = transformed_df.withColumn("lab_results_parsed", 
                from_json(col("lab_results"), MapType(StringType(), StringType())))
            
            # Extract vital signs
            transformed_df = transformed_df.withColumn("blood_pressure_systolic", 
                col("vital_signs_parsed")["blood_pressure_systolic"].cast(IntegerType())) \
                .withColumn("blood_pressure_diastolic", 
                col("vital_signs_parsed")["blood_pressure_diastolic"].cast(IntegerType())) \
                .withColumn("heart_rate", 
                col("vital_signs_parsed")["heart_rate"].cast(IntegerType())) \
                .withColumn("temperature", 
                col("vital_signs_parsed")["temperature"].cast(DoubleType())) \
                .withColumn("respiratory_rate", 
                col("vital_signs_parsed")["respiratory_rate"].cast(IntegerType())) \
                .withColumn("oxygen_saturation", 
                col("vital_signs_parsed")["oxygen_saturation"].cast(IntegerType()))
            
            # Extract lab results
            transformed_df = transformed_df.withColumn("glucose", 
                col("lab_results_parsed")["glucose"].cast(IntegerType())) \
                .withColumn("cholesterol", 
                col("lab_results_parsed")["cholesterol"].cast(IntegerType())) \
                .withColumn("hemoglobin", 
                col("lab_results_parsed")["hemoglobin"].cast(DoubleType())) \
                .withColumn("white_blood_cells", 
                col("lab_results_parsed")["white_blood_cells"].cast(IntegerType()))
            
            # Add derived fields
            transformed_df = transformed_df.withColumn("blood_pressure_category",
                when(col("blood_pressure_systolic") < 120, "Normal")
                .when(col("blood_pressure_systolic") < 140, "Elevated")
                .when(col("blood_pressure_systolic") < 160, "High Stage 1")
                .otherwise("High Stage 2"))
            
            transformed_df = transformed_df.withColumn("glucose_category",
                when(col("glucose") < 100, "Normal")
                .when(col("glucose") < 126, "Prediabetes")
                .otherwise("Diabetes"))
            
            # Add visit recency
            transformed_df = transformed_df.withColumn("days_since_visit",
                datediff(current_date(), col("visit_date")))
            
            logger.info("✅ Medical records transformation completed")
            return transformed_df
            
        except Exception as e:
            logger.error(f"❌ Error transforming medical records data: {e}")
            raise

    def transform_claims(self, claims_df: DataFrame) -> DataFrame:
        """Transform claims data"""
        logger.info("🔄 Transforming claims data...")
        
        try:
            # Data type conversions
            transformed_df = claims_df.withColumn("service_date", to_date(col("service_date"), "yyyy-MM-dd")) \
                .withColumn("submission_date", to_date(col("submission_date"), "yyyy-MM-dd")) \
                .withColumn("processed_date", to_date(col("processed_date"), "yyyy-MM-dd")) \
                .withColumn("created_at", to_timestamp(col("created_at"), "yyyy-MM-dd HH:mm:ss")) \
                .withColumn("updated_at", to_timestamp(col("updated_at"), "yyyy-MM-dd HH:mm:ss"))
            
            # Convert monetary fields
            monetary_fields = ["billed_amount", "allowed_amount", "copay_amount", 
                             "deductible_amount", "coinsurance_amount", "insurance_paid", "patient_responsibility"]
            
            for field in monetary_fields:
                transformed_df = transformed_df.withColumn(field, col(field).cast(DoubleType()))
            
            # Add derived fields
            transformed_df = transformed_df.withColumn("processing_days",
                when(col("processed_date").isNotNull(),
                     datediff(col("processed_date"), col("submission_date")))
                .otherwise(None))
            
            transformed_df = transformed_df.withColumn("claim_efficiency",
                when(col("billed_amount") > 0, col("allowed_amount") / col("billed_amount"))
                .otherwise(0))
            
            transformed_df = transformed_df.withColumn("cost_category",
                when(col("billed_amount") < 100, "Low")
                .when(col("billed_amount") < 1000, "Medium")
                .when(col("billed_amount") < 5000, "High")
                .otherwise("Very High"))
            
            # Add status flags
            transformed_df = transformed_df.withColumn("is_processed", 
                col("claim_status") == "Paid")
            
            transformed_df = transformed_df.withColumn("is_denied", 
                col("claim_status") == "Denied")
            
            logger.info("✅ Claims transformation completed")
            return transformed_df
            
        except Exception as e:
            logger.error(f"❌ Error transforming claims data: {e}")
            raise

    def transform_providers(self, providers_df: DataFrame) -> DataFrame:
        """Transform providers data"""
        logger.info("🔄 Transforming providers data...")
        
        try:
            # Data type conversions
            transformed_df = providers_df.withColumn("years_experience", col("years_experience").cast(IntegerType())) \
                .withColumn("board_certified", col("board_certified").cast(BooleanType())) \
                .withColumn("created_at", to_timestamp(col("created_at"), "yyyy-MM-dd HH:mm:ss")) \
                .withColumn("updated_at", to_timestamp(col("updated_at"), "yyyy-MM-dd HH:mm:ss"))
            
            # Add derived fields
            transformed_df = transformed_df.withColumn("experience_level",
                when(col("years_experience") < 5, "Junior")
                .when(col("years_experience") < 15, "Mid-level")
                .when(col("years_experience") < 25, "Senior")
                .otherwise("Expert"))
            
            transformed_df = transformed_df.withColumn("is_active", 
                col("active_status") == "Active")
            
            logger.info("✅ Providers transformation completed")
            return transformed_df
            
        except Exception as e:
            logger.error(f"❌ Error transforming providers data: {e}")
            raise

    def create_data_warehouse_tables(self, transformed_data: Dict[str, DataFrame]):
        """Create data warehouse tables"""
        logger.info("🏗️ Creating data warehouse tables...")
        
        try:
            # Create fact table: patient_visits
            patient_visits = transformed_data["medical_records"] \
                .join(transformed_data["patients"], "patient_id", "inner") \
                .select(
                    col("record_id"),
                    col("patient_id"),
                    col("visit_date"),
                    col("visit_type"),
                    col("department"),
                    col("primary_diagnosis"),
                    col("age"),
                    col("age_group"),
                    col("gender"),
                    col("race"),
                    col("blood_pressure_systolic"),
                    col("blood_pressure_diastolic"),
                    col("heart_rate"),
                    col("temperature"),
                    col("glucose"),
                    col("cholesterol"),
                    col("follow_up_required"),
                    col("days_since_visit")
                )
            
            # Create dimension table: patients_dim
            patients_dim = transformed_data["patients"] \
                .select(
                    col("patient_id"),
                    col("first_name"),
                    col("last_name"),
                    col("date_of_birth"),
                    col("age"),
                    col("age_group"),
                    col("gender"),
                    col("race"),
                    col("ethnicity"),
                    col("city"),
                    col("state"),
                    col("insurance_provider"),
                    col("has_valid_email"),
                    col("has_valid_phone")
                )
            
            # Create dimension table: providers_dim
            providers_dim = transformed_data["providers"] \
                .select(
                    col("provider_id"),
                    col("first_name"),
                    col("last_name"),
                    col("specialty"),
                    col("license_number"),
                    col("npi_number"),
                    col("years_experience"),
                    col("experience_level"),
                    col("board_certified"),
                    col("is_active"),
                    col("city"),
                    col("state")
                )
            
            # Create fact table: claims_fact
            claims_fact = transformed_data["claims"] \
                .join(transformed_data["patients"], "patient_id", "inner") \
                .select(
                    col("claim_id"),
                    col("patient_id"),
                    col("service_date"),
                    col("service_type"),
                    col("provider_id"),
                    col("diagnosis_code"),
                    col("procedure_code"),
                    col("billed_amount"),
                    col("allowed_amount"),
                    col("copay_amount"),
                    col("insurance_paid"),
                    col("patient_responsibility"),
                    col("claim_status"),
                    col("processing_days"),
                    col("claim_efficiency"),
                    col("cost_category"),
                    col("is_processed"),
                    col("is_denied"),
                    col("age_group"),
                    col("insurance_provider")
                )
            
            # Save data warehouse tables
            warehouse_tables = {
                "patient_visits": patient_visits,
                "patients_dim": patients_dim,
                "providers_dim": providers_dim,
                "claims_fact": claims_fact
            }
            
            for table_name, table_df in warehouse_tables.items():
                table_path = f"{self.warehouse_path}/{table_name}"
                table_df.write.mode("overwrite").parquet(table_path)
                logger.info(f"✅ Created warehouse table: {table_name} ({table_df.count()} records)")
            
            return warehouse_tables
            
        except Exception as e:
            logger.error(f"❌ Error creating data warehouse tables: {e}")
            raise

    def load_data(self, transformed_data: Dict[str, DataFrame]):
        """Load processed data to storage"""
        logger.info("💾 Loading processed data...")
        
        try:
            for table_name, df in transformed_data.items():
                # Save as Parquet (optimized for analytics)
                parquet_path = f"{self.processed_data_path}/{table_name}"
                df.write.mode("overwrite").parquet(parquet_path)
                
                # Save as Delta Lake (for ACID transactions)
                delta_path = f"{self.processed_data_path}/{table_name}_delta"
                df.write.format("delta").mode("overwrite").save(delta_path)
                
                logger.info(f"✅ Loaded {table_name}: {df.count()} records")
                
        except Exception as e:
            logger.error(f"❌ Error loading data: {e}")
            raise

    def run_etl_pipeline(self) -> Dict[str, Any]:
        """Run the complete ETL pipeline"""
        logger.info("🚀 Starting Healthcare ETL Pipeline...")
        
        try:
            # Step 1: Extract
            extracted_data = self.extract_data()
            
            # Step 2: Transform
            transformed_data = {}
            transformed_data["patients"] = self.transform_patients(extracted_data["patients"])
            transformed_data["medical_records"] = self.transform_medical_records(extracted_data["medical_records"])
            transformed_data["claims"] = self.transform_claims(extracted_data["claims"])
            transformed_data["providers"] = self.transform_providers(extracted_data["providers"])
            
            # Step 3: Create Data Warehouse
            warehouse_tables = self.create_data_warehouse_tables(transformed_data)
            
            # Step 4: Load
            self.load_data(transformed_data)
            
            # Generate summary statistics
            summary = {
                "extracted_records": {name: df.count() for name, df in extracted_data.items()},
                "transformed_records": {name: df.count() for name, df in transformed_data.items()},
                "warehouse_tables": {name: df.count() for name, df in warehouse_tables.items()},
                "status": "SUCCESS"
            }
            
            logger.info("✅ ETL Pipeline completed successfully!")
            return summary
            
        except Exception as e:
            logger.error(f"❌ ETL Pipeline failed: {e}")
            return {"status": "FAILED", "error": str(e)}

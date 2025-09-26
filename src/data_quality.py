"""
Data Quality Checks and Validation for Healthcare ETL Pipeline
"""
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import *
from pyspark.sql.types import *
import logging
from typing import Dict, List, Any, Tuple
import json

logger = logging.getLogger(__name__)

class DataQualityChecker:
    """Comprehensive data quality validation for healthcare data"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        logger.info("Initializing DataQualityChecker...")
        
        # Quality thresholds
        self.thresholds = {
            "completeness": 0.95,  # 95% completeness required
            "uniqueness": 0.99,    # 99% uniqueness required
            "validity": 0.98,      # 98% validity required
            "consistency": 0.95    # 95% consistency required
        }

    def check_completeness(self, df: DataFrame, table_name: str) -> Dict[str, Any]:
        """Check data completeness (missing values)"""
        logger.info(f"🔍 Checking completeness for {table_name}...")
        
        total_records = df.count()
        completeness_results = {}
        
        for column in df.columns:
            null_count = df.filter(col(column).isNull()).count()
            completeness_ratio = (total_records - null_count) / total_records
            completeness_results[column] = {
                "null_count": null_count,
                "completeness_ratio": completeness_ratio,
                "status": "PASS" if completeness_ratio >= self.thresholds["completeness"] else "FAIL"
            }
        
        overall_completeness = sum(result["completeness_ratio"] for result in completeness_results.values()) / len(completeness_results)
        
        return {
            "table": table_name,
            "total_records": total_records,
            "overall_completeness": overall_completeness,
            "threshold": self.thresholds["completeness"],
            "status": "PASS" if overall_completeness >= self.thresholds["completeness"] else "FAIL",
            "column_details": completeness_results
        }

    def check_uniqueness(self, df: DataFrame, table_name: str, key_columns: List[str]) -> Dict[str, Any]:
        """Check data uniqueness"""
        logger.info(f"🔍 Checking uniqueness for {table_name}...")
        
        total_records = df.count()
        unique_records = df.select(*key_columns).distinct().count()
        uniqueness_ratio = unique_records / total_records
        
        duplicate_records = total_records - unique_records
        
        return {
            "table": table_name,
            "total_records": total_records,
            "unique_records": unique_records,
            "duplicate_records": duplicate_records,
            "uniqueness_ratio": uniqueness_ratio,
            "threshold": self.thresholds["uniqueness"],
            "status": "PASS" if uniqueness_ratio >= self.thresholds["uniqueness"] else "FAIL",
            "key_columns": key_columns
        }

    def check_validity(self, df: DataFrame, table_name: str) -> Dict[str, Any]:
        """Check data validity (format, range, business rules)"""
        logger.info(f"🔍 Checking validity for {table_name}...")
        
        validity_results = {}
        total_records = df.count()
        
        # Define validation rules based on table
        validation_rules = self._get_validation_rules(table_name)
        
        for rule_name, rule_func in validation_rules.items():
            invalid_count = df.filter(~rule_func).count()
            validity_ratio = (total_records - invalid_count) / total_records
            
            validity_results[rule_name] = {
                "invalid_count": invalid_count,
                "validity_ratio": validity_ratio,
                "status": "PASS" if validity_ratio >= self.thresholds["validity"] else "FAIL"
            }
        
        overall_validity = sum(result["validity_ratio"] for result in validity_results.values()) / len(validity_results)
        
        return {
            "table": table_name,
            "total_records": total_records,
            "overall_validity": overall_validity,
            "threshold": self.thresholds["validity"],
            "status": "PASS" if overall_validity >= self.thresholds["validity"] else "FAIL",
            "rule_details": validity_results
        }

    def _get_validation_rules(self, table_name: str) -> Dict[str, Any]:
        """Get validation rules for specific table"""
        rules = {}
        
        if table_name == "patients":
            rules = {
                "valid_email": col("email").rlike("^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$"),
                "valid_phone": col("phone").rlike("^\\d{3}-\\d{3}-\\d{4}$"),
                "valid_zip": col("zip_code").rlike("^\\d{5}$"),
                "valid_gender": col("gender").isin(["M", "F", "Other"]),
                "valid_age": (col("age") >= 0) & (col("age") <= 120),
                "valid_date_of_birth": col("date_of_birth") <= current_date()
            }
        elif table_name == "medical_records":
            rules = {
                "valid_visit_date": col("visit_date") <= current_date(),
                "valid_blood_pressure_systolic": (col("blood_pressure_systolic") >= 50) & (col("blood_pressure_systolic") <= 300),
                "valid_blood_pressure_diastolic": (col("blood_pressure_diastolic") >= 30) & (col("blood_pressure_diastolic") <= 200),
                "valid_heart_rate": (col("heart_rate") >= 30) & (col("heart_rate") <= 250),
                "valid_temperature": (col("temperature") >= 90.0) & (col("temperature") <= 110.0),
                "valid_glucose": (col("glucose") >= 20) & (col("glucose") <= 1000),
                "valid_cholesterol": (col("cholesterol") >= 50) & (col("cholesterol") <= 1000)
            }
        elif table_name == "claims":
            rules = {
                "valid_service_date": col("service_date") <= current_date(),
                "valid_billed_amount": col("billed_amount") >= 0,
                "valid_allowed_amount": col("allowed_amount") >= 0,
                "valid_copay_amount": col("copay_amount") >= 0,
                "valid_claim_status": col("claim_status").isin(["Paid", "Pending", "Denied", "Under Review"]),
                "logical_amounts": col("allowed_amount") <= col("billed_amount")
            }
        elif table_name == "providers":
            rules = {
                "valid_license_number": col("license_number").rlike("^LIC\\d{6}$"),
                "valid_npi_number": col("npi_number").rlike("^\\d{10}$"),
                "valid_years_experience": (col("years_experience") >= 0) & (col("years_experience") <= 60),
                "valid_active_status": col("active_status").isin(["Active", "Inactive", "On Leave"])
            }
        
        return rules

    def check_consistency(self, df: DataFrame, table_name: str) -> Dict[str, Any]:
        """Check data consistency across related fields"""
        logger.info(f"🔍 Checking consistency for {table_name}...")
        
        consistency_results = {}
        total_records = df.count()
        
        if table_name == "patients":
            # Check age consistency with date of birth
            age_consistency = df.filter(
                abs(col("age") - floor(months_between(current_date(), col("date_of_birth")) / 12)) <= 1
            ).count()
            consistency_results["age_dob_consistency"] = {
                "consistent_records": age_consistency,
                "consistency_ratio": age_consistency / total_records,
                "status": "PASS" if (age_consistency / total_records) >= self.thresholds["consistency"] else "FAIL"
            }
            
        elif table_name == "medical_records":
            # Check vital signs consistency
            bp_consistency = df.filter(
                col("blood_pressure_systolic") > col("blood_pressure_diastolic")
            ).count()
            consistency_results["blood_pressure_consistency"] = {
                "consistent_records": bp_consistency,
                "consistency_ratio": bp_consistency / total_records,
                "status": "PASS" if (bp_consistency / total_records) >= self.thresholds["consistency"] else "FAIL"
            }
            
        elif table_name == "claims":
            # Check financial consistency
            financial_consistency = df.filter(
                (col("copay_amount") + col("deductible_amount") + col("coinsurance_amount") + col("insurance_paid")) <= col("billed_amount")
            ).count()
            consistency_results["financial_consistency"] = {
                "consistent_records": financial_consistency,
                "consistency_ratio": financial_consistency / total_records,
                "status": "PASS" if (financial_consistency / total_records) >= self.thresholds["consistency"] else "FAIL"
            }
        
        overall_consistency = sum(result["consistency_ratio"] for result in consistency_results.values()) / len(consistency_results) if consistency_results else 1.0
        
        return {
            "table": table_name,
            "total_records": total_records,
            "overall_consistency": overall_consistency,
            "threshold": self.thresholds["consistency"],
            "status": "PASS" if overall_consistency >= self.thresholds["consistency"] else "FAIL",
            "consistency_details": consistency_results
        }

    def check_referential_integrity(self, tables: Dict[str, DataFrame]) -> Dict[str, Any]:
        """Check referential integrity between tables"""
        logger.info("🔍 Checking referential integrity...")
        
        integrity_results = {}
        
        try:
            # Check patient_id references
            patients_ids = tables["patients"].select("patient_id").distinct()
            medical_records_orphans = tables["medical_records"].join(patients_ids, "patient_id", "left_anti").count()
            claims_orphans = tables["claims"].join(patients_ids, "patient_id", "left_anti").count()
            
            integrity_results["patient_references"] = {
                "medical_records_orphans": medical_records_orphans,
                "claims_orphans": claims_orphans,
                "status": "PASS" if (medical_records_orphans == 0 and claims_orphans == 0) else "FAIL"
            }
            
            # Check provider_id references
            providers_ids = tables["providers"].select("provider_id").distinct()
            claims_provider_orphans = tables["claims"].join(providers_ids, "provider_id", "left_anti").count()
            
            integrity_results["provider_references"] = {
                "claims_provider_orphans": claims_provider_orphans,
                "status": "PASS" if claims_provider_orphans == 0 else "FAIL"
            }
            
        except Exception as e:
            logger.error(f"Error checking referential integrity: {e}")
            integrity_results["error"] = str(e)
        
        return integrity_results

    def generate_quality_report(self, tables: Dict[str, DataFrame]) -> Dict[str, Any]:
        """Generate comprehensive data quality report"""
        logger.info("📊 Generating data quality report...")
        
        quality_report = {
            "timestamp": current_timestamp().cast(StringType()).collect()[0][0],
            "tables": {},
            "overall_status": "PASS"
        }
        
        # Check each table
        for table_name, df in tables.items():
            logger.info(f"Checking quality for table: {table_name}")
            
            table_report = {
                "completeness": self.check_completeness(df, table_name),
                "validity": self.check_validity(df, table_name),
                "consistency": self.check_consistency(df, table_name)
            }
            
            # Add uniqueness check for tables with key columns
            key_columns = self._get_key_columns(table_name)
            if key_columns:
                table_report["uniqueness"] = self.check_uniqueness(df, table_name, key_columns)
            
            # Determine overall table status
            table_statuses = [check["status"] for check in table_report.values()]
            table_report["overall_status"] = "PASS" if all(status == "PASS" for status in table_statuses) else "FAIL"
            
            quality_report["tables"][table_name] = table_report
            
            # Update overall status
            if table_report["overall_status"] == "FAIL":
                quality_report["overall_status"] = "FAIL"
        
        # Add referential integrity check
        quality_report["referential_integrity"] = self.check_referential_integrity(tables)
        
        return quality_report

    def _get_key_columns(self, table_name: str) -> List[str]:
        """Get key columns for uniqueness check"""
        key_columns_map = {
            "patients": ["patient_id"],
            "medical_records": ["record_id"],
            "claims": ["claim_id"],
            "providers": ["provider_id"]
        }
        return key_columns_map.get(table_name, [])

    def save_quality_report(self, quality_report: Dict[str, Any], output_path: str = "logs/quality_report.json"):
        """Save quality report to file"""
        try:
            from pathlib import Path
            Path(output_path).parent.mkdir(parents=True, exist_ok=True)
            
            with open(output_path, 'w') as f:
                json.dump(quality_report, f, indent=2, default=str)
            
            logger.info(f"✅ Quality report saved to {output_path}")
            
        except Exception as e:
            logger.error(f"❌ Error saving quality report: {e}")

    def print_quality_summary(self, quality_report: Dict[str, Any]):
        """Print quality report summary"""
        print("\n" + "="*80)
        print("📊 DATA QUALITY REPORT SUMMARY")
        print("="*80)
        print(f"Overall Status: {quality_report['overall_status']}")
        print(f"Report Generated: {quality_report['timestamp']}")
        
        for table_name, table_report in quality_report["tables"].items():
            print(f"\n📋 Table: {table_name}")
            print(f"   Overall Status: {table_report['overall_status']}")
            
            for check_type, check_result in table_report.items():
                if check_type != "overall_status":
                    print(f"   {check_type.title()}: {check_result['status']} ({check_result.get('overall_completeness', check_result.get('overall_validity', check_result.get('overall_consistency', check_result.get('uniqueness_ratio', 'N/A')))):.3f})")
        
        print("\n🔗 Referential Integrity:")
        for ref_type, ref_result in quality_report["referential_integrity"].items():
            if ref_type != "error":
                print(f"   {ref_type}: {ref_result['status']}")
        
        print("="*80)

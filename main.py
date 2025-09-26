"""
Main Entry Point for Healthcare Spark ETL Pipeline
"""
import logging
import time
from pathlib import Path
import sys

# Add src to path
sys.path.append(str(Path(__file__).parent / "src"))

from src.spark_config import SparkManager
from src.data_generator import HealthcareDataGenerator
from src.etl_pipeline import HealthcareETLPipeline
from src.data_quality import DataQualityChecker

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)

class HealthcareETLOrchestrator:
    """Orchestrates the complete healthcare ETL pipeline"""
    
    def __init__(self):
        self.spark_manager = None
        self.data_generator = None
        self.etl_pipeline = None
        self.quality_checker = None
        
    def setup(self):
        """Setup all pipeline components"""
        logger.info("🔧 Setting up Healthcare ETL Pipeline...")
        
        # Create logs directory
        Path("logs").mkdir(exist_ok=True)
        
        # Initialize Spark
        self.spark_manager = SparkManager()
        spark = self.spark_manager.create_session()
        
        # Initialize components
        self.data_generator = HealthcareDataGenerator()
        self.etl_pipeline = HealthcareETLPipeline(spark)
        self.quality_checker = DataQualityChecker(spark)
        
        logger.info("✅ Setup completed successfully!")
        
    def generate_data(self, 
                     n_patients: int = 10000,
                     n_medical_records: int = 50000,
                     n_claims: int = 30000,
                     n_providers: int = 1000):
        """Generate synthetic healthcare data"""
        logger.info("🏥 Generating synthetic healthcare data...")
        
        datasets = self.data_generator.generate_all_data(
            n_patients=n_patients,
            n_medical_records=n_medical_records,
            n_claims=n_claims,
            n_providers=n_providers
        )
        
        logger.info("✅ Data generation completed!")
        return datasets
    
    def run_etl_pipeline(self):
        """Run the complete ETL pipeline"""
        logger.info("🚀 Running ETL Pipeline...")
        
        # Run ETL pipeline
        etl_results = self.etl_pipeline.run_etl_pipeline()
        
        if etl_results["status"] == "SUCCESS":
            logger.info("✅ ETL Pipeline completed successfully!")
            return etl_results
        else:
            logger.error(f"❌ ETL Pipeline failed: {etl_results.get('error', 'Unknown error')}")
            return etl_results
    
    def run_quality_checks(self):
        """Run data quality checks"""
        logger.info("🔍 Running data quality checks...")
        
        # Load processed data for quality checks
        spark = self.spark_manager.get_session()
        
        tables = {}
        table_names = ["patients", "medical_records", "claims", "providers"]
        
        for table_name in table_names:
            try:
                df = spark.read.parquet(f"data/processed/{table_name}")
                tables[table_name] = df
                logger.info(f"✅ Loaded {table_name} for quality checks")
            except Exception as e:
                logger.warning(f"⚠️ Could not load {table_name}: {e}")
        
        if tables:
            # Generate quality report
            quality_report = self.quality_checker.generate_quality_report(tables)
            
            # Save and print report
            self.quality_checker.save_quality_report(quality_report)
            self.quality_checker.print_quality_summary(quality_report)
            
            return quality_report
        else:
            logger.warning("⚠️ No tables available for quality checks")
            return None
    
    def run_analytics(self):
        """Run basic analytics on processed data"""
        logger.info("📊 Running analytics...")
        
        spark = self.spark_manager.get_session()
        
        try:
            # Load warehouse tables
            patient_visits = spark.read.parquet("data/warehouse/patient_visits")
            claims_fact = spark.read.parquet("data/warehouse/claims_fact")
            patients_dim = spark.read.parquet("data/warehouse/patients_dim")
            
            # Basic analytics
            analytics_results = {}
            
            # Patient demographics
            demographics = patients_dim.groupBy("age_group", "gender").count().collect()
            analytics_results["demographics"] = [{"age_group": row.age_group, "gender": row.gender, "count": row.count} for row in demographics]
            
            # Top diagnoses
            top_diagnoses = patient_visits.groupBy("primary_diagnosis").count().orderBy(desc("count")).limit(10).collect()
            analytics_results["top_diagnoses"] = [{"diagnosis": row.primary_diagnosis, "count": row.count} for row in top_diagnoses]
            
            # Claims analysis
            claims_summary = claims_fact.agg(
                count("*").alias("total_claims"),
                sum("billed_amount").alias("total_billed"),
                sum("insurance_paid").alias("total_paid"),
                avg("processing_days").alias("avg_processing_days")
            ).collect()[0]
            
            analytics_results["claims_summary"] = {
                "total_claims": claims_summary.total_claims,
                "total_billed": float(claims_summary.total_billed),
                "total_paid": float(claims_summary.total_paid),
                "avg_processing_days": float(claims_summary.avg_processing_days)
            }
            
            logger.info("✅ Analytics completed!")
            return analytics_results
            
        except Exception as e:
            logger.error(f"❌ Analytics failed: {e}")
            return None
    
    def cleanup(self):
        """Cleanup resources"""
        logger.info("🧹 Cleaning up resources...")
        
        if self.spark_manager:
            self.spark_manager.stop_session()
        
        logger.info("✅ Cleanup completed!")
    
    def run_complete_pipeline(self, 
                            n_patients: int = 10000,
                            n_medical_records: int = 50000,
                            n_claims: int = 30000,
                            n_providers: int = 1000):
        """Run the complete healthcare ETL pipeline"""
        start_time = time.time()
        
        try:
            print("🚀 HEALTHCARE SPARK ETL PIPELINE")
            print("="*80)
            print("This pipeline demonstrates:")
            print("• Large-scale data processing with Apache Spark")
            print("• Healthcare data ETL operations")
            print("• Data quality validation and monitoring")
            print("• Data warehousing and analytics")
            print("• Performance optimization techniques")
            print("="*80)
            
            # Setup
            self.setup()
            
            # Generate data
            self.generate_data(n_patients, n_medical_records, n_claims, n_providers)
            
            # Run ETL pipeline
            etl_results = self.run_etl_pipeline()
            
            if etl_results["status"] == "SUCCESS":
                # Run quality checks
                quality_report = self.run_quality_checks()
                
                # Run analytics
                analytics_results = self.run_analytics()
                
                # Print summary
                self._print_pipeline_summary(etl_results, quality_report, analytics_results)
                
                return {
                    "status": "SUCCESS",
                    "etl_results": etl_results,
                    "quality_report": quality_report,
                    "analytics_results": analytics_results
                }
            else:
                return {"status": "FAILED", "error": etl_results.get("error")}
                
        except Exception as e:
            logger.error(f"❌ Pipeline failed: {e}")
            return {"status": "FAILED", "error": str(e)}
        finally:
            self.cleanup()
            end_time = time.time()
            logger.info(f"Total execution time: {end_time - start_time:.2f}s")
    
    def _print_pipeline_summary(self, etl_results, quality_report, analytics_results):
        """Print pipeline execution summary"""
        print("\n" + "="*80)
        print("🎉 PIPELINE EXECUTION SUMMARY")
        print("="*80)
        
        if etl_results["status"] == "SUCCESS":
            print("✅ ETL Pipeline: SUCCESS")
            print(f"📊 Processed Records:")
            for table, count in etl_results["transformed_records"].items():
                print(f"   • {table}: {count:,} records")
            
            if quality_report:
                print(f"🔍 Data Quality: {quality_report['overall_status']}")
            
            if analytics_results:
                print("📈 Analytics Results:")
                if "claims_summary" in analytics_results:
                    claims = analytics_results["claims_summary"]
                    print(f"   • Total Claims: {claims['total_claims']:,}")
                    print(f"   • Total Billed: ${claims['total_billed']:,.2f}")
                    print(f"   • Total Paid: ${claims['total_paid']:,.2f}")
                    print(f"   • Avg Processing Days: {claims['avg_processing_days']:.1f}")
        
        print("\n📁 Output Directories:")
        print("   • Raw Data: data/raw/")
        print("   • Processed Data: data/processed/")
        print("   • Data Warehouse: data/warehouse/")
        print("   • Logs: logs/")
        print("="*80)

def main():
    """Main entry point"""
    orchestrator = HealthcareETLOrchestrator()
    
    # Run with smaller dataset for faster execution
    results = orchestrator.run_complete_pipeline(
        n_patients=5000,      # Reduced for faster execution
        n_medical_records=25000,
        n_claims=15000,
        n_providers=500
    )
    
    if results["status"] == "SUCCESS":
        print("\n🎉 HEALTHCARE SPARK ETL PIPELINE COMPLETED SUCCESSFULLY!")
        print("📁 Check the 'data' and 'logs' directories for outputs")
        print("📊 Data warehouse ready for analytics and reporting")
    else:
        print(f"\n❌ Pipeline failed: {results.get('error', 'Unknown error')}")
    
    return results

if __name__ == "__main__":
    results = main()

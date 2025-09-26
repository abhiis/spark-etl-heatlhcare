"""
Simplified Healthcare ETL Pipeline Demo (Pandas-based)
This demonstrates ETL concepts without requiring Spark/Java setup
"""
import pandas as pd
import numpy as np
import logging
from pathlib import Path
import time
import json
from datetime import datetime, timedelta
import random

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class SimpleHealthcareETL:
    """Simplified healthcare ETL pipeline using pandas"""
    
    def __init__(self):
        self.data_dir = Path("data")
        self.raw_dir = self.data_dir / "raw"
        self.processed_dir = self.data_dir / "processed"
        self.warehouse_dir = self.data_dir / "warehouse"
        
        # Create directories
        for dir_path in [self.raw_dir, self.processed_dir, self.warehouse_dir]:
            dir_path.mkdir(parents=True, exist_ok=True)
        
        logger.info("Initialized SimpleHealthcareETL")

    def generate_sample_data(self, n_patients=1000, n_records=5000, n_claims=3000):
        """Generate sample healthcare data"""
        logger.info("🏥 Generating sample healthcare data...")
        
        # Generate patients
        patients_data = []
        for i in range(n_patients):
            patient = {
                'patient_id': f'P{i:06d}',
                'first_name': f'Patient{i}',
                'last_name': f'LastName{random.randint(1, 100)}',
                'date_of_birth': (datetime.now() - timedelta(days=random.randint(18*365, 80*365))).strftime('%Y-%m-%d'),
                'gender': random.choice(['M', 'F', 'Other']),
                'race': random.choice(['White', 'Black', 'Hispanic', 'Asian', 'Other']),
                'insurance_provider': random.choice(['Blue Cross', 'Aetna', 'Cigna', 'UnitedHealth']),
                'city': random.choice(['New York', 'Los Angeles', 'Chicago', 'Houston']),
                'state': random.choice(['NY', 'CA', 'IL', 'TX'])
            }
            patients_data.append(patient)
        
        patients_df = pd.DataFrame(patients_data)
        
        # Generate medical records
        medical_data = []
        for i in range(n_records):
            record = {
                'record_id': f'MR{i:06d}',
                'patient_id': f'P{random.randint(0, n_patients-1):06d}',
                'visit_date': (datetime.now() - timedelta(days=random.randint(1, 365))).strftime('%Y-%m-%d'),
                'visit_type': random.choice(['Routine', 'Emergency', 'Follow-up']),
                'department': random.choice(['Cardiology', 'Neurology', 'Oncology', 'Emergency']),
                'primary_diagnosis': random.choice(['Hypertension', 'Diabetes', 'Heart Disease', 'Asthma']),
                'blood_pressure_systolic': random.randint(90, 180),
                'blood_pressure_diastolic': random.randint(60, 110),
                'heart_rate': random.randint(60, 120),
                'temperature': round(random.uniform(97.0, 102.0), 1),
                'glucose': random.randint(70, 200),
                'cholesterol': random.randint(150, 300)
            }
            medical_data.append(record)
        
        medical_df = pd.DataFrame(medical_data)
        
        # Generate claims
        claims_data = []
        for i in range(n_claims):
            claim = {
                'claim_id': f'CLM{i:06d}',
                'patient_id': f'P{random.randint(0, n_patients-1):06d}',
                'service_date': (datetime.now() - timedelta(days=random.randint(1, 365))).strftime('%Y-%m-%d'),
                'service_type': random.choice(['Office Visit', 'Emergency', 'Surgery', 'Lab Test']),
                'billed_amount': round(random.uniform(50.0, 5000.0), 2),
                'allowed_amount': round(random.uniform(40.0, 4000.0), 2),
                'insurance_paid': round(random.uniform(30.0, 3000.0), 2),
                'claim_status': random.choice(['Paid', 'Pending', 'Denied'])
            }
            claims_data.append(claim)
        
        claims_df = pd.DataFrame(claims_data)
        
        # Save raw data
        patients_df.to_csv(self.raw_dir / 'patients.csv', index=False)
        medical_df.to_csv(self.raw_dir / 'medical_records.csv', index=False)
        claims_df.to_csv(self.raw_dir / 'claims.csv', index=False)
        
        logger.info(f"✅ Generated {len(patients_df)} patients, {len(medical_df)} medical records, {len(claims_df)} claims")
        return patients_df, medical_df, claims_df

    def extract_data(self):
        """Extract data from CSV files"""
        logger.info("📥 Extracting data from CSV files...")
        
        patients_df = pd.read_csv(self.raw_dir / 'patients.csv')
        medical_df = pd.read_csv(self.raw_dir / 'medical_records.csv')
        claims_df = pd.read_csv(self.raw_dir / 'claims.csv')
        
        logger.info(f"✅ Extracted {len(patients_df)} patients, {len(medical_df)} medical records, {len(claims_df)} claims")
        return patients_df, medical_df, claims_df

    def transform_patients(self, patients_df):
        """Transform patients data"""
        logger.info("🔄 Transforming patients data...")
        
        # Convert date of birth to datetime
        patients_df['date_of_birth'] = pd.to_datetime(patients_df['date_of_birth'])
        
        # Calculate age
        patients_df['age'] = ((datetime.now() - patients_df['date_of_birth']).dt.days / 365.25).astype(int)
        
        # Add age groups
        patients_df['age_group'] = pd.cut(patients_df['age'], 
                                        bins=[0, 18, 65, 100], 
                                        labels=['Pediatric', 'Adult', 'Senior'])
        
        # Add data quality flags
        patients_df['has_valid_name'] = (patients_df['first_name'].str.len() > 0) & (patients_df['last_name'].str.len() > 0)
        
        logger.info("✅ Patients data transformation completed")
        return patients_df

    def transform_medical_records(self, medical_df):
        """Transform medical records data"""
        logger.info("🔄 Transforming medical records data...")
        
        # Convert visit date to datetime
        medical_df['visit_date'] = pd.to_datetime(medical_df['visit_date'])
        
        # Add derived fields
        medical_df['blood_pressure_category'] = pd.cut(medical_df['blood_pressure_systolic'],
                                                     bins=[0, 120, 140, 160, 300],
                                                     labels=['Normal', 'Elevated', 'High Stage 1', 'High Stage 2'])
        
        medical_df['glucose_category'] = pd.cut(medical_df['glucose'],
                                              bins=[0, 100, 126, 1000],
                                              labels=['Normal', 'Prediabetes', 'Diabetes'])
        
        # Add visit recency
        medical_df['days_since_visit'] = (datetime.now() - medical_df['visit_date']).dt.days
        
        logger.info("✅ Medical records transformation completed")
        return medical_df

    def transform_claims(self, claims_df):
        """Transform claims data"""
        logger.info("🔄 Transforming claims data...")
        
        # Convert service date to datetime
        claims_df['service_date'] = pd.to_datetime(claims_df['service_date'])
        
        # Add derived fields
        claims_df['cost_category'] = pd.cut(claims_df['billed_amount'],
                                          bins=[0, 100, 1000, 5000, float('inf')],
                                          labels=['Low', 'Medium', 'High', 'Very High'])
        
        claims_df['claim_efficiency'] = claims_df['allowed_amount'] / claims_df['billed_amount']
        
        # Add status flags
        claims_df['is_processed'] = claims_df['claim_status'] == 'Paid'
        claims_df['is_denied'] = claims_df['claim_status'] == 'Denied'
        
        logger.info("✅ Claims transformation completed")
        return claims_df

    def create_data_warehouse(self, patients_df, medical_df, claims_df):
        """Create data warehouse tables"""
        logger.info("🏗️ Creating data warehouse tables...")
        
        # Create fact table: patient_visits
        patient_visits = medical_df.merge(patients_df[['patient_id', 'age', 'age_group', 'gender', 'race']], 
                                        on='patient_id', how='inner')
        
        # Create dimension tables
        patients_dim = patients_df[['patient_id', 'first_name', 'last_name', 'date_of_birth', 
                                  'age', 'age_group', 'gender', 'race', 'city', 'state', 
                                  'insurance_provider', 'has_valid_name']].copy()
        
        claims_fact = claims_df.merge(patients_df[['patient_id', 'age_group', 'insurance_provider']], 
                                    on='patient_id', how='inner')
        
        # Save warehouse tables
        patient_visits.to_csv(self.warehouse_dir / 'patient_visits.csv', index=False)
        patients_dim.to_csv(self.warehouse_dir / 'patients_dim.csv', index=False)
        claims_fact.to_csv(self.warehouse_dir / 'claims_fact.csv', index=False)
        
        logger.info("✅ Data warehouse tables created")
        return patient_visits, patients_dim, claims_fact

    def load_data(self, patients_df, medical_df, claims_df):
        """Load processed data"""
        logger.info("💾 Loading processed data...")
        
        # Save as CSV
        patients_df.to_csv(self.processed_dir / 'patients_processed.csv', index=False)
        medical_df.to_csv(self.processed_dir / 'medical_records_processed.csv', index=False)
        claims_df.to_csv(self.processed_dir / 'claims_processed.csv', index=False)
        
        # Save as Parquet (if available)
        try:
            patients_df.to_parquet(self.processed_dir / 'patients_processed.parquet', index=False)
            medical_df.to_parquet(self.processed_dir / 'medical_records_processed.parquet', index=False)
            claims_df.to_parquet(self.processed_dir / 'claims_processed.parquet', index=False)
            logger.info("✅ Data saved as CSV and Parquet")
        except Exception as e:
            logger.warning(f"⚠️ Could not save as Parquet: {e}")
            logger.info("✅ Data saved as CSV")
        
        logger.info("✅ Data loading completed")

    def run_analytics(self, patient_visits, patients_dim, claims_fact):
        """Run basic analytics"""
        logger.info("📊 Running analytics...")
        
        analytics_results = {}
        
        # Patient demographics
        demographics = patients_dim.groupby(['age_group', 'gender']).size().reset_index(name='count')
        analytics_results['demographics'] = demographics.to_dict('records')
        
        # Top diagnoses
        top_diagnoses = patient_visits['primary_diagnosis'].value_counts().head(10)
        analytics_results['top_diagnoses'] = top_diagnoses.to_dict()
        
        # Claims summary
        claims_summary = {
            'total_claims': len(claims_fact),
            'total_billed': claims_fact['billed_amount'].sum(),
            'total_paid': claims_fact['insurance_paid'].sum(),
            'avg_billed': claims_fact['billed_amount'].mean(),
            'paid_claims': claims_fact['is_processed'].sum(),
            'denied_claims': claims_fact['is_denied'].sum()
        }
        analytics_results['claims_summary'] = claims_summary
        
        # Save analytics results
        with open(self.processed_dir / 'analytics_results.json', 'w') as f:
            json.dump(analytics_results, f, indent=2, default=str)
        
        logger.info("✅ Analytics completed")
        return analytics_results

    def run_complete_pipeline(self, n_patients=1000, n_records=5000, n_claims=3000):
        """Run the complete ETL pipeline"""
        start_time = time.time()
        
        try:
            print("🚀 SIMPLIFIED HEALTHCARE ETL PIPELINE")
            print("="*80)
            print("This pipeline demonstrates:")
            print("• ETL operations with pandas")
            print("• Healthcare data processing")
            print("• Data transformation and validation")
            print("• Data warehousing concepts")
            print("• Basic analytics and insights")
            print("="*80)
            
            # Step 1: Generate sample data
            patients_df, medical_df, claims_df = self.generate_sample_data(n_patients, n_records, n_claims)
            
            # Step 2: Extract data
            patients_df, medical_df, claims_df = self.extract_data()
            
            # Step 3: Transform data
            patients_df = self.transform_patients(patients_df)
            medical_df = self.transform_medical_records(medical_df)
            claims_df = self.transform_claims(claims_df)
            
            # Step 4: Create data warehouse
            patient_visits, patients_dim, claims_fact = self.create_data_warehouse(patients_df, medical_df, claims_df)
            
            # Step 5: Load data
            self.load_data(patients_df, medical_df, claims_df)
            
            # Step 6: Run analytics
            analytics_results = self.run_analytics(patient_visits, patients_dim, claims_fact)
            
            # Print summary
            self._print_pipeline_summary(analytics_results)
            
            return {
                "status": "SUCCESS",
                "analytics_results": analytics_results,
                "execution_time": time.time() - start_time
            }
            
        except Exception as e:
            logger.error(f"❌ Pipeline failed: {e}")
            return {"status": "FAILED", "error": str(e)}

    def _print_pipeline_summary(self, analytics_results):
        """Print pipeline execution summary"""
        print("\n" + "="*80)
        print("🎉 PIPELINE EXECUTION SUMMARY")
        print("="*80)
        
        print("✅ ETL Pipeline: SUCCESS")
        
        if 'claims_summary' in analytics_results:
            claims = analytics_results['claims_summary']
            print(f"📊 Claims Summary:")
            print(f"   • Total Claims: {claims['total_claims']:,}")
            print(f"   • Total Billed: ${claims['total_billed']:,.2f}")
            print(f"   • Total Paid: ${claims['total_paid']:,.2f}")
            print(f"   • Average Billed: ${claims['avg_billed']:,.2f}")
            print(f"   • Paid Claims: {claims['paid_claims']:,}")
            print(f"   • Denied Claims: {claims['denied_claims']:,}")
        
        if 'top_diagnoses' in analytics_results:
            print(f"\n🏥 Top Diagnoses:")
            for diagnosis, count in list(analytics_results['top_diagnoses'].items())[:5]:
                print(f"   • {diagnosis}: {count}")
        
        print("\n📁 Output Directories:")
        print("   • Raw Data: data/raw/")
        print("   • Processed Data: data/processed/")
        print("   • Data Warehouse: data/warehouse/")
        print("="*80)

def main():
    """Main entry point"""
    etl = SimpleHealthcareETL()
    
    # Run with smaller dataset for faster execution
    results = etl.run_complete_pipeline(
        n_patients=500,      # Reduced for faster execution
        n_records=2500,
        n_claims=1500
    )
    
    if results["status"] == "SUCCESS":
        print(f"\n🎉 SIMPLIFIED HEALTHCARE ETL PIPELINE COMPLETED SUCCESSFULLY!")
        print(f"⏱️ Execution time: {results['execution_time']:.2f}s")
        print("📁 Check the 'data' directories for outputs")
        print("📊 Analytics results saved to data/processed/analytics_results.json")
    else:
        print(f"\n❌ Pipeline failed: {results.get('error', 'Unknown error')}")
    
    return results

if __name__ == "__main__":
    results = main()

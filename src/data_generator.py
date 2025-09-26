"""
Synthetic Healthcare Data Generator for Spark ETL Pipeline
"""
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import random
import logging
from pathlib import Path
from typing import Dict, List, Any
import json

logger = logging.getLogger(__name__)

class HealthcareDataGenerator:
    """Generates synthetic healthcare data for ETL pipeline testing"""
    
    def __init__(self, seed: int = 42):
        self.seed = seed
        random.seed(seed)
        np.random.seed(seed)
        logger.info(f"Initializing HealthcareDataGenerator with seed {seed}")
        
        # Healthcare data templates
        self.medical_conditions = [
            "Hypertension", "Diabetes", "Heart Disease", "Asthma", "COPD",
            "Pneumonia", "Stroke", "Cancer", "Depression", "Anxiety",
            "Arthritis", "Obesity", "Kidney Disease", "Liver Disease", "Alzheimer's"
        ]
        
        self.medications = [
            "Metformin", "Lisinopril", "Atorvastatin", "Amlodipine", "Metoprolol",
            "Omeprazole", "Simvastatin", "Losartan", "Albuterol", "Gabapentin",
            "Hydrochlorothiazide", "Sertraline", "Tramadol", "Furosemide", "Prednisone"
        ]
        
        self.procedures = [
            "Blood Test", "X-Ray", "MRI", "CT Scan", "EKG", "Ultrasound",
            "Colonoscopy", "Mammography", "Biopsy", "Surgery", "Physical Therapy",
            "Vaccination", "Dental Cleaning", "Eye Exam", "Hearing Test"
        ]
        
        self.departments = [
            "Cardiology", "Neurology", "Oncology", "Orthopedics", "Pediatrics",
            "Emergency", "Radiology", "Laboratory", "Pharmacy", "Physical Therapy"
        ]
        
        self.insurance_providers = [
            "Blue Cross Blue Shield", "Aetna", "Cigna", "UnitedHealth", "Humana",
            "Kaiser Permanente", "Medicare", "Medicaid", "Anthem", "Molina"
        ]

    def generate_patients(self, n_patients: int = 10000) -> pd.DataFrame:
        """Generate synthetic patient data"""
        logger.info(f"Generating {n_patients} patient records...")
        
        data = []
        for i in range(n_patients):
            patient_id = f"P{i:06d}"
            birth_date = datetime.now() - timedelta(days=random.randint(18*365, 80*365))
            admission_date = datetime.now() - timedelta(days=random.randint(1, 365))
            
            patient = {
                "patient_id": patient_id,
                "first_name": f"Patient{i}",
                "last_name": f"LastName{random.randint(1, 1000)}",
                "date_of_birth": birth_date.strftime("%Y-%m-%d"),
                "gender": random.choice(["M", "F", "Other"]),
                "race": random.choice(["White", "Black", "Hispanic", "Asian", "Other"]),
                "ethnicity": random.choice(["Non-Hispanic", "Hispanic", "Unknown"]),
                "address": f"{random.randint(100, 9999)} Main St",
                "city": random.choice(["New York", "Los Angeles", "Chicago", "Houston", "Phoenix"]),
                "state": random.choice(["NY", "CA", "IL", "TX", "AZ"]),
                "zip_code": f"{random.randint(10000, 99999)}",
                "phone": f"{random.randint(100, 999)}-{random.randint(100, 999)}-{random.randint(1000, 9999)}",
                "email": f"patient{i}@email.com",
                "insurance_provider": random.choice(self.insurance_providers),
                "insurance_id": f"INS{random.randint(100000, 999999)}",
                "emergency_contact": f"Contact{i}",
                "emergency_phone": f"{random.randint(100, 999)}-{random.randint(100, 999)}-{random.randint(1000, 9999)}",
                "created_at": admission_date.strftime("%Y-%m-%d %H:%M:%S"),
                "updated_at": (admission_date + timedelta(days=random.randint(1, 30))).strftime("%Y-%m-%d %H:%M:%S")
            }
            data.append(patient)
        
        df = pd.DataFrame(data)
        logger.info(f"Generated {len(df)} patient records")
        return df

    def generate_medical_records(self, n_records: int = 50000, patient_ids: List[str] = None) -> pd.DataFrame:
        """Generate synthetic medical records"""
        logger.info(f"Generating {n_records} medical records...")
        
        if patient_ids is None:
            patient_ids = [f"P{i:06d}" for i in range(1000)]
        
        data = []
        for i in range(n_records):
            record_id = f"MR{i:08d}"
            patient_id = random.choice(patient_ids)
            visit_date = datetime.now() - timedelta(days=random.randint(1, 730))
            
            record = {
                "record_id": record_id,
                "patient_id": patient_id,
                "visit_date": visit_date.strftime("%Y-%m-%d"),
                "visit_type": random.choice(["Routine", "Emergency", "Follow-up", "Consultation", "Surgery"]),
                "department": random.choice(self.departments),
                "primary_diagnosis": random.choice(self.medical_conditions),
                "secondary_diagnosis": random.choice(self.medical_conditions) if random.random() > 0.7 else None,
                "symptoms": f"Symptom {random.randint(1, 100)}",
                "vital_signs": json.dumps({
                    "blood_pressure_systolic": random.randint(90, 180),
                    "blood_pressure_diastolic": random.randint(60, 110),
                    "heart_rate": random.randint(60, 120),
                    "temperature": round(random.uniform(97.0, 102.0), 1),
                    "respiratory_rate": random.randint(12, 20),
                    "oxygen_saturation": random.randint(95, 100)
                }),
                "medications_prescribed": json.dumps(random.sample(self.medications, random.randint(1, 3))),
                "procedures_performed": json.dumps(random.sample(self.procedures, random.randint(1, 2))),
                "lab_results": json.dumps({
                    "glucose": random.randint(70, 200),
                    "cholesterol": random.randint(150, 300),
                    "hemoglobin": round(random.uniform(10.0, 16.0), 1),
                    "white_blood_cells": random.randint(4000, 12000)
                }),
                "treatment_plan": f"Treatment plan for {random.choice(self.medical_conditions)}",
                "follow_up_required": random.choice([True, False]),
                "follow_up_date": (visit_date + timedelta(days=random.randint(7, 90))).strftime("%Y-%m-%d") if random.random() > 0.5 else None,
                "created_at": visit_date.strftime("%Y-%m-%d %H:%M:%S"),
                "updated_at": (visit_date + timedelta(hours=random.randint(1, 24))).strftime("%Y-%m-%d %H:%M:%S")
            }
            data.append(record)
        
        df = pd.DataFrame(data)
        logger.info(f"Generated {len(df)} medical records")
        return df

    def generate_claims_data(self, n_claims: int = 30000, patient_ids: List[str] = None) -> pd.DataFrame:
        """Generate synthetic insurance claims data"""
        logger.info(f"Generating {n_claims} insurance claims...")
        
        if patient_ids is None:
            patient_ids = [f"P{i:06d}" for i in range(1000)]
        
        data = []
        for i in range(n_claims):
            claim_id = f"CLM{i:08d}"
            patient_id = random.choice(patient_ids)
            service_date = datetime.now() - timedelta(days=random.randint(1, 365))
            
            claim = {
                "claim_id": claim_id,
                "patient_id": patient_id,
                "service_date": service_date.strftime("%Y-%m-%d"),
                "service_type": random.choice(["Office Visit", "Emergency", "Surgery", "Lab Test", "Imaging", "Pharmacy"]),
                "provider_id": f"PRV{random.randint(1000, 9999)}",
                "provider_name": f"Dr. {random.choice(['Smith', 'Johnson', 'Williams', 'Brown', 'Jones'])}",
                "diagnosis_code": f"ICD10_{random.randint(100, 999)}",
                "procedure_code": f"CPT_{random.randint(10000, 99999)}",
                "billed_amount": round(random.uniform(50.0, 5000.0), 2),
                "allowed_amount": round(random.uniform(40.0, 4000.0), 2),
                "copay_amount": round(random.uniform(10.0, 100.0), 2),
                "deductible_amount": round(random.uniform(0.0, 500.0), 2),
                "coinsurance_amount": round(random.uniform(0.0, 200.0), 2),
                "insurance_paid": round(random.uniform(30.0, 3000.0), 2),
                "patient_responsibility": round(random.uniform(10.0, 500.0), 2),
                "claim_status": random.choice(["Paid", "Pending", "Denied", "Under Review"]),
                "submission_date": service_date.strftime("%Y-%m-%d"),
                "processed_date": (service_date + timedelta(days=random.randint(1, 30))).strftime("%Y-%m-%d") if random.random() > 0.3 else None,
                "created_at": service_date.strftime("%Y-%m-%d %H:%M:%S"),
                "updated_at": (service_date + timedelta(days=random.randint(1, 60))).strftime("%Y-%m-%d %H:%M:%S")
            }
            data.append(claim)
        
        df = pd.DataFrame(data)
        logger.info(f"Generated {len(df)} insurance claims")
        return df

    def generate_provider_data(self, n_providers: int = 1000) -> pd.DataFrame:
        """Generate synthetic healthcare provider data"""
        logger.info(f"Generating {n_providers} provider records...")
        
        data = []
        for i in range(n_providers):
            provider_id = f"PRV{i:04d}"
            
            provider = {
                "provider_id": provider_id,
                "first_name": f"Dr. {random.choice(['John', 'Jane', 'Michael', 'Sarah', 'David', 'Lisa'])}",
                "last_name": random.choice(['Smith', 'Johnson', 'Williams', 'Brown', 'Jones', 'Garcia', 'Miller', 'Davis']),
                "specialty": random.choice(self.departments),
                "license_number": f"LIC{random.randint(100000, 999999)}",
                "npi_number": f"{random.randint(1000000000, 9999999999)}",
                "phone": f"{random.randint(100, 999)}-{random.randint(100, 999)}-{random.randint(1000, 9999)}",
                "email": f"provider{i}@hospital.com",
                "address": f"{random.randint(100, 9999)} Medical Dr",
                "city": random.choice(["New York", "Los Angeles", "Chicago", "Houston", "Phoenix"]),
                "state": random.choice(["NY", "CA", "IL", "TX", "AZ"]),
                "zip_code": f"{random.randint(10000, 99999)}",
                "years_experience": random.randint(1, 40),
                "board_certified": random.choice([True, False]),
                "active_status": random.choice(["Active", "Inactive", "On Leave"]),
                "created_at": (datetime.now() - timedelta(days=random.randint(30, 365))).strftime("%Y-%m-%d %H:%M:%S"),
                "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            }
            data.append(provider)
        
        df = pd.DataFrame(data)
        logger.info(f"Generated {len(df)} provider records")
        return df

    def save_data(self, dataframes: Dict[str, pd.DataFrame], output_dir: str = "data/raw"):
        """Save generated data to files"""
        output_path = Path(output_dir)
        output_path.mkdir(parents=True, exist_ok=True)
        
        logger.info(f"Saving data to {output_dir}")
        
        for name, df in dataframes.items():
            # Save as CSV
            csv_path = output_path / f"{name}.csv"
            df.to_csv(csv_path, index=False)
            logger.info(f"Saved {name}: {len(df)} records to {csv_path}")
            
            # Save as Parquet (for Spark optimization)
            parquet_path = output_path / f"{name}.parquet"
            df.to_parquet(parquet_path, index=False)
            logger.info(f"Saved {name}: {len(df)} records to {parquet_path}")
            
            # Save sample as JSON
            json_path = output_path / f"{name}_sample.json"
            sample_df = df.head(100)
            sample_df.to_json(json_path, orient='records', indent=2)
            logger.info(f"Saved {name} sample: 100 records to {json_path}")

    def generate_all_data(self, 
                         n_patients: int = 10000,
                         n_medical_records: int = 50000,
                         n_claims: int = 30000,
                         n_providers: int = 1000,
                         output_dir: str = "data/raw") -> Dict[str, pd.DataFrame]:
        """Generate all healthcare datasets"""
        logger.info("🏥 Generating comprehensive healthcare dataset...")
        
        # Generate all datasets
        patients_df = self.generate_patients(n_patients)
        patient_ids = patients_df['patient_id'].tolist()
        
        medical_records_df = self.generate_medical_records(n_medical_records, patient_ids)
        claims_df = self.generate_claims_data(n_claims, patient_ids)
        providers_df = self.generate_provider_data(n_providers)
        
        # Combine all dataframes
        datasets = {
            "patients": patients_df,
            "medical_records": medical_records_df,
            "claims": claims_df,
            "providers": providers_df
        }
        
        # Save all datasets
        self.save_data(datasets, output_dir)
        
        logger.info("✅ Healthcare dataset generation completed!")
        return datasets

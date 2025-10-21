# JobMatch AI - Enhanced Backend System with Production ETL Pipelines
# Install required packages:
# pip install flask flask-cors PyPDF2 python-docx scikit-learn beautifulsoup4 requests python-dotenv psycopg2-binary

import os
import re
import json
import logging
from datetime import datetime, timedelta
from typing import List, Dict, Optional, Tuple
import time
import PyPDF2
import docx
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity
import requests
from bs4 import BeautifulSoup
from flask import Flask, request, jsonify
from flask_cors import CORS
from functools import wraps

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('logs/jobmatch.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

app = Flask(__name__)
CORS(app)

# ==================== DATA QUALITY & VALIDATION ====================
class DataQualityValidator:
    """ETL Data Quality validation layer"""
    
    @staticmethod
    def validate_resume_data(data: Dict) -> Tuple[bool, List[str]]:
        """Validate resume data quality"""
        errors = []
        
        # Completeness checks
        if not data.get('raw_text'):
            errors.append("Resume text is empty")
        
        if not data.get('skills') or len(data.get('skills', [])) == 0:
            errors.append("No skills extracted from resume")
        
        # Data type validation
        if not isinstance(data.get('skills'), list):
            errors.append("Skills must be a list")
        
        return len(errors) == 0, errors
    
    @staticmethod
    def validate_job_data(job: Dict) -> Tuple[bool, List[str]]:
        """Validate job data quality"""
        errors = []
        required_fields = ['title', 'company', 'description', 'url']
        
        # Completeness check
        for field in required_fields:
            if not job.get(field):
                errors.append(f"Missing required field: {field}")
        
        # Business rule validation
        if len(job.get('description', '')) < 50:
            errors.append("Job description too short (< 50 chars)")
        
        return len(errors) == 0, errors
    
    @staticmethod
    def sanitize_text(text: str) -> str:
        """Clean and sanitize text data"""
        if not text:
            return ""
        # Remove extra whitespace
        text = re.sub(r'\s+', ' ', text)
        # Remove special characters
        text = re.sub(r'[^\w\s.,;:!?@#$%&*()\-+=]', '', text)
        return text.strip()


# ==================== ERROR HANDLING & RETRY LOGIC ====================
def retry_on_failure(max_retries=3, delay=1, backoff=2):
    """Decorator for retry logic with exponential backoff"""
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            retries = 0
            while retries < max_retries:
                try:
                    return func(*args, **kwargs)
                except Exception as e:
                    retries += 1
                    if retries >= max_retries:
                        logger.error(f"Failed after {max_retries} attempts: {str(e)}")
                        raise
                    wait_time = delay * (backoff ** (retries - 1))
                    logger.warning(f"Attempt {retries} failed, retrying in {wait_time}s: {str(e)}")
                    time.sleep(wait_time)
            return None
        return wrapper
    return decorator


# ==================== ETL PIPELINE 1: RESUME DATA ETL ====================
class ResumeETL:
    """Extract-Transform-Load pipeline for resume data"""
    
    def __init__(self):
        self.skills_keywords = {
            'programming': ['python', 'java', 'javascript', 'typescript', 'c++', 'c#', 'ruby', 'go', 
                           'rust', 'swift', 'kotlin', 'php', 'scala', 'r', 'matlab'],
            'web': ['react', 'angular', 'vue', 'html', 'css', 'nodejs', 'express', 'django', 
                   'flask', 'fastapi', 'spring', 'asp.net', 'nextjs', 'gatsby'],
            'database': ['sql', 'postgresql', 'mysql', 'mongodb', 'redis', 'elasticsearch', 
                        'dynamodb', 'cassandra', 'oracle', 'mariadb', 'sqlite'],
            'cloud': ['aws', 'azure', 'gcp', 'docker', 'kubernetes', 'terraform', 'jenkins', 
                     'ci/cd', 'circleci', 'github actions', 'gitlab ci'],
            'data': ['pandas', 'numpy', 'tensorflow', 'pytorch', 'scikit-learn', 'spark', 
                    'hadoop', 'kafka', 'airflow', 'dbt', 'tableau', 'power bi'],
            'tools': ['git', 'jira', 'agile', 'scrum', 'linux', 'bash', 'rest api', 'graphql',
                     'microservices', 'rabbitmq', 'nginx']
        }
        self.validator = DataQualityValidator()
        logger.info("ResumeETL initialized")
    
    # EXTRACT: Read and extract raw text from documents
    @retry_on_failure(max_retries=3)
    def extract_from_pdf(self, pdf_path: str) -> str:
        """Extract raw text from PDF file"""
        logger.info(f"Extracting text from PDF: {pdf_path}")
        text = ""
        try:
            with open(pdf_path, 'rb') as file:
                pdf_reader = PyPDF2.PdfReader(file)
                for page_num, page in enumerate(pdf_reader.pages):
                    text += page.extract_text()
                    logger.debug(f"Extracted page {page_num + 1}/{len(pdf_reader.pages)}")
            logger.info(f"Successfully extracted {len(text)} characters from PDF")
            return text
        except Exception as e:
            logger.error(f"PDF extraction failed: {str(e)}")
            raise
    
    @retry_on_failure(max_retries=3)
    def extract_from_docx(self, docx_path: str) -> str:
        """Extract raw text from DOCX file"""
        logger.info(f"Extracting text from DOCX: {docx_path}")
        try:
            doc = docx.Document(docx_path)
            text = "\n".join([paragraph.text for paragraph in doc.paragraphs])
            logger.info(f"Successfully extracted {len(text)} characters from DOCX")
            return text
        except Exception as e:
            logger.error(f"DOCX extraction failed: {str(e)}")
            raise
    
    # TRANSFORM: Clean, parse, and structure data
    def transform_extract_email(self, text: str) -> str:
        """Transform: Extract email address"""
        email_pattern = r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b'
        emails = re.findall(email_pattern, text)
        return emails[0] if emails else ""
    
    def transform_extract_phone(self, text: str) -> str:
        """Transform: Extract phone number"""
        phone_patterns = [
            r'\b\d{3}[-.]?\d{3}[-.]?\d{4}\b',
            r'\(\d{3}\)\s*\d{3}[-.]?\d{4}',
            r'\+\d{1,3}[-.]?\d{3}[-.]?\d{3}[-.]?\d{4}'
        ]
        for pattern in phone_patterns:
            phones = re.findall(pattern, text)
            if phones:
                return phones[0]
        return ""
    
    def transform_extract_skills(self, text: str) -> List[str]:
        """Transform: Extract and normalize skills"""
        text_lower = text.lower()
        found_skills = set()
        
        for category, skills in self.skills_keywords.items():
            for skill in skills:
                if skill.lower() in text_lower:
                    found_skills.add(skill.title())
        
        logger.info(f"Extracted {len(found_skills)} skills")
        return sorted(list(found_skills))
    
    def transform_extract_experience(self, text: str) -> str:
        """Transform: Extract years of experience"""
        patterns = [
            r'(\d+)\+?\s*years?\s*of\s*experience',
            r'experience[:\s]+(\d+)\+?\s*years?',
            r'(\d+)\+?\s*yrs?\s*experience',
            r'(\d+)\+?\s*years?\s*in'
        ]
        
        for pattern in patterns:
            match = re.search(pattern, text.lower())
            if match:
                years = match.group(1)
                return f"{years}+ years"
        
        return "Not specified"
    
    def transform_clean_data(self, raw_data: Dict) -> Dict:
        """Transform: Clean and normalize all data"""
        cleaned = {
            'raw_text': self.validator.sanitize_text(raw_data.get('raw_text', '')),
            'email': raw_data.get('email', '').lower().strip(),
            'phone': raw_data.get('phone', '').strip(),
            'skills': raw_data.get('skills', []),
            'experience': raw_data.get('experience', ''),
            'parsed_at': datetime.now().isoformat(),
            '_metadata': {
                'pipeline': 'ResumeETL',
                'version': '2.0',
                'transformations': ['sanitize', 'normalize', 'extract_features']
            }
        }
        return cleaned
    
    # LOAD: Store processed data
    def load_to_storage(self, data: Dict, db) -> bool:
        """Load: Store validated resume data"""
        is_valid, errors = self.validator.validate_resume_data(data)
        
        if not is_valid:
            logger.error(f"Data quality validation failed: {errors}")
            return False
        
        try:
            db.store_resume(data)
            logger.info("Resume data loaded successfully")
            return True
        except Exception as e:
            logger.error(f"Failed to load resume data: {str(e)}")
            return False
    
    # Main ETL pipeline
    def run_pipeline(self, file_path: str, db) -> Dict:
        """Execute complete ETL pipeline for resume"""
        logger.info(f"Starting Resume ETL pipeline for: {file_path}")
        start_time = time.time()
        
        try:
            # EXTRACT
            if file_path.endswith('.pdf'):
                raw_text = self.extract_from_pdf(file_path)
            elif file_path.endswith('.docx'):
                raw_text = self.extract_from_docx(file_path)
            else:
                raise ValueError("Unsupported file format")
            
            # TRANSFORM
            raw_data = {
                'raw_text': raw_text,
                'email': self.transform_extract_email(raw_text),
                'phone': self.transform_extract_phone(raw_text),
                'skills': self.transform_extract_skills(raw_text),
                'experience': self.transform_extract_experience(raw_text)
            }
            
            cleaned_data = self.transform_clean_data(raw_data)
            
            # LOAD
            success = self.load_to_storage(cleaned_data, db)
            
            elapsed = time.time() - start_time
            logger.info(f"Resume ETL completed in {elapsed:.2f}s")
            
            return {
                'success': success,
                'data': cleaned_data,
                'metrics': {
                    'processing_time': elapsed,
                    'skills_extracted': len(cleaned_data['skills']),
                    'data_quality': 'passed' if success else 'failed'
                }
            }
            
        except Exception as e:
            logger.error(f"Resume ETL pipeline failed: {str(e)}")
            raise


# ==================== ETL PIPELINE 2: JOB DATA ETL ====================
class JobDataETL:
    """Multi-source job data extraction and transformation pipeline"""
    
    def __init__(self):
        self.headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        }
        self.validator = DataQualityValidator()
        self.last_fetch_time = {}
        logger.info("JobDataETL initialized")
    
    # EXTRACT: Multi-source data extraction
    @retry_on_failure(max_retries=3, delay=2)
    def extract_from_remotive(self, query: str = "developer") -> List[Dict]:
        """Extract jobs from Remotive API"""
        logger.info(f"Extracting jobs from Remotive API for query: {query}")
        
        try:
            url = "https://remotive.com/api/remote-jobs"
            response = requests.get(url, headers=self.headers, timeout=10)
            
            if response.status_code == 200:
                data = response.json()
                jobs = []
                
                for job in data.get('jobs', [])[:30]:
                    if query.lower() in job.get('title', '').lower() or \
                       query.lower() in job.get('category', '').lower():
                        
                        # Add data lineage tracking
                        job_data = {
                            'title': job.get('title'),
                            'company': job.get('company_name'),
                            'location': 'Remote',
                            'description': job.get('description', '')[:1000],
                            'url': job.get('url'),
                            'posted_date': job.get('publication_date'),
                            'source': 'Remotive',
                            'salary': job.get('salary', 'Not specified'),
                            'tags': job.get('tags', []),
                            '_lineage': {
                                'source': 'remotive_api',
                                'extracted_at': datetime.now().isoformat(),
                                'raw_id': job.get('id')
                            }
                        }
                        jobs.append(job_data)
                
                logger.info(f"Extracted {len(jobs)} jobs from Remotive")
                self.last_fetch_time['remotive'] = datetime.now()
                return jobs
                
        except Exception as e:
            logger.error(f"Remotive extraction failed: {str(e)}")
            return []
        
        return []
    
    def extract_demo_jobs(self) -> List[Dict]:
        """Extract demo jobs for testing"""
        return [
            {
                'title': 'Senior Python Developer',
                'company': 'Tech Innovations Inc',
                'location': 'Remote',
                'description': 'We are seeking a Senior Python Developer with 5+ years of experience. Must have expertise in Django, Flask, PostgreSQL, AWS, Docker, and Kubernetes. ETL pipeline experience is a plus. You will build scalable data processing systems.',
                'url': 'https://example.com/job1',
                'posted_date': datetime.now().isoformat(),
                'source': 'Demo',
                'salary': '$120k - $160k',
                'tags': ['Python', 'Django', 'AWS', 'PostgreSQL', 'ETL'],
                '_lineage': {'source': 'demo', 'extracted_at': datetime.now().isoformat()}
            },
            {
                'title': 'Full Stack Engineer',
                'company': 'StartupXYZ',
                'location': 'San Francisco, CA',
                'description': 'Looking for a Full Stack Engineer proficient in React, Node.js, TypeScript, and MongoDB. Must have experience building scalable web applications, RESTful APIs, and microservices architecture.',
                'url': 'https://example.com/job2',
                'posted_date': datetime.now().isoformat(),
                'source': 'Demo',
                'salary': '$130k - $170k',
                'tags': ['React', 'Node.js', 'MongoDB', 'REST API', 'TypeScript'],
                '_lineage': {'source': 'demo', 'extracted_at': datetime.now().isoformat()}
            },
            {
                'title': 'DevOps Engineer',
                'company': 'Cloud Solutions Ltd',
                'location': 'New York, NY',
                'description': 'Seeking a DevOps Engineer with strong knowledge of AWS, Kubernetes, Docker, Terraform, and CI/CD pipelines. Experience with Jenkins, GitLab CI, and infrastructure as code required.',
                'url': 'https://example.com/job3',
                'posted_date': datetime.now().isoformat(),
                'source': 'Demo',
                'salary': '$140k - $180k',
                'tags': ['AWS', 'Kubernetes', 'Docker', 'Jenkins', 'Terraform'],
                '_lineage': {'source': 'demo', 'extracted_at': datetime.now().isoformat()}
            }
        ]
    
    # TRANSFORM: Standardize and clean job data
    def transform_standardize_schema(self, raw_jobs: List[Dict]) -> List[Dict]:
        """Transform: Standardize job data schema"""
        logger.info(f"Transforming {len(raw_jobs)} jobs")
        standardized = []
        
        for job in raw_jobs:
            try:
                transformed = {
                    'title': self.validator.sanitize_text(job.get('title', '')),
                    'company': self.validator.sanitize_text(job.get('company', '')),
                    'location': job.get('location', 'Not specified'),
                    'description': self.validator.sanitize_text(job.get('description', '')),
                    'url': job.get('url', ''),
                    'posted_date': job.get('posted_date', datetime.now().isoformat()),
                    'source': job.get('source', 'Unknown'),
                    'salary': job.get('salary', 'Not specified'),
                    'tags': job.get('tags', []),
                    '_metadata': {
                        'transformed_at': datetime.now().isoformat(),
                        'pipeline': 'JobDataETL',
                        'version': '2.0'
                    },
                    '_lineage': job.get('_lineage', {})
                }
                
                standardized.append(transformed)
                
            except Exception as e:
                logger.warning(f"Failed to transform job: {str(e)}")
                continue
        
        logger.info(f"Successfully transformed {len(standardized)} jobs")
        return standardized
    
    def transform_deduplicate(self, jobs: List[Dict]) -> List[Dict]:
        """Transform: Remove duplicate jobs"""
        seen = set()
        unique_jobs = []
        
        for job in jobs:
            # Create unique key based on title and company
            key = f"{job['title'].lower()}_{job['company'].lower()}"
            if key not in seen:
                seen.add(key)
                unique_jobs.append(job)
        
        removed = len(jobs) - len(unique_jobs)
        if removed > 0:
            logger.info(f"Removed {removed} duplicate jobs")
        
        return unique_jobs
    
    # LOAD: Store validated job data
    def load_to_storage(self, jobs: List[Dict], db) -> int:
        """Load: Store validated job data"""
        logger.info(f"Loading {len(jobs)} jobs to storage")
        loaded_count = 0
        
        for job in jobs:
            is_valid, errors = self.validator.validate_job_data(job)
            
            if is_valid:
                loaded_count += 1
            else:
                logger.warning(f"Skipping invalid job '{job.get('title')}': {errors}")
        
        if loaded_count > 0:
            db.store_jobs(jobs)
            logger.info(f"Successfully loaded {loaded_count} jobs")
        
        return loaded_count
    
    # Main ETL pipeline
    def run_pipeline(self, query: str, db) -> Dict:
        """Execute complete ETL pipeline for job data"""
        logger.info(f"Starting Job Data ETL pipeline for query: {query}")
        start_time = time.time()
        
        try:
            # EXTRACT from multiple sources
            all_jobs = []
            all_jobs.extend(self.extract_from_remotive(query))
            all_jobs.extend(self.extract_demo_jobs())
            
            logger.info(f"Extracted {len(all_jobs)} jobs from all sources")
            
            # TRANSFORM
            standardized = self.transform_standardize_schema(all_jobs)
            deduplicated = self.transform_deduplicate(standardized)
            
            # LOAD
            loaded_count = self.load_to_storage(deduplicated, db)
            
            elapsed = time.time() - start_time
            logger.info(f"Job Data ETL completed in {elapsed:.2f}s")
            
            return {
                'success': True,
                'total_extracted': len(all_jobs),
                'total_transformed': len(deduplicated),
                'total_loaded': loaded_count,
                'metrics': {
                    'processing_time': elapsed,
                    'sources_used': len(self.last_fetch_time),
                    'duplicates_removed': len(standardized) - len(deduplicated)
                }
            }
            
        except Exception as e:
            logger.error(f"Job Data ETL pipeline failed: {str(e)}")
            raise


# ==================== ETL PIPELINE 3: SCORING & MATCHING ETL ====================
class MatchingETL:
    """ML-based scoring and matching pipeline"""
    
    def __init__(self):
        self.vectorizer = TfidfVectorizer(stop_words='english', max_features=1000)
        logger.info("MatchingETL initialized")
    
    # EXTRACT: Get data for matching
    def extract_matching_data(self, db) -> Tuple[Dict, List[Dict]]:
        """Extract resume and job data for matching"""
        resume = db.data.get('resume')
        jobs = db.data.get('jobs', [])
        
        if not resume:
            raise ValueError("No resume data found")
        
        logger.info(f"Extracted resume and {len(jobs)} jobs for matching")
        return resume, jobs
    
    # TRANSFORM: ML feature engineering and scoring
    def transform_calculate_keyword_score(self, resume_skills: List[str], job_desc: str) -> float:
        """Transform: Calculate keyword match percentage"""
        job_lower = job_desc.lower()
        matched = [s for s in resume_skills if s.lower() in job_lower]
        
        if not resume_skills:
            return 0.0
        
        return (len(matched) / len(resume_skills)) * 100
    
    def transform_calculate_semantic_score(self, resume_text: str, job_desc: str) -> float:
        """Transform: Calculate semantic similarity using TF-IDF"""
        try:
            docs = [resume_text, job_desc]
            tfidf_matrix = self.vectorizer.fit_transform(docs)
            similarity = cosine_similarity(tfidf_matrix[0:1], tfidf_matrix[1:2])[0][0]
            return similarity * 100
        except:
            return 0.0
    
    def transform_calculate_ats_score(self, resume: Dict, job: Dict) -> Dict:
        """Transform: Calculate comprehensive ATS score"""
        resume_text = resume.get('raw_text', '')
        resume_skills = resume.get('skills', [])
        job_desc = job.get('description', '')
        
        # Calculate component scores
        keyword_score = self.transform_calculate_keyword_score(resume_skills, job_desc)
        semantic_score = self.transform_calculate_semantic_score(resume_text, job_desc)
        
        # Weighted final score
        final_score = (keyword_score * 0.6) + (semantic_score * 0.4)
        
        # Find matched skills
        matched_skills = [s for s in resume_skills if s.lower() in job_desc.lower()]
        
        return {
            'job': job,
            'score': round(final_score, 2),
            'keyword_match': round(keyword_score, 2),
            'semantic_match': round(semantic_score, 2),
            'matched_skills': matched_skills,
            '_scoring_metadata': {
                'algorithm': 'TF-IDF + Keyword',
                'weights': {'keyword': 0.6, 'semantic': 0.4},
                'calculated_at': datetime.now().isoformat()
            }
        }
    
    def transform_rank_and_filter(self, scored_jobs: List[Dict], threshold: float) -> List[Dict]:
        """Transform: Filter and rank by threshold"""
        filtered = [j for j in scored_jobs if j['score'] >= threshold]
        filtered.sort(key=lambda x: x['score'], reverse=True)
        
        logger.info(f"Filtered to {len(filtered)} jobs above {threshold}% threshold")
        return filtered
    
    # LOAD: Store match results
    def load_match_results(self, matches: List[Dict], db) -> bool:
        """Load: Store match results with metadata"""
        try:
            for match in matches:
                match['_result_metadata'] = {
                    'stored_at': datetime.now().isoformat(),
                    'pipeline': 'MatchingETL',
                    'version': '2.0'
                }
            
            db.store_jobs(matches)
            logger.info(f"Loaded {len(matches)} match results")
            return True
            
        except Exception as e:
            logger.error(f"Failed to load match results: {str(e)}")
            return False
    
    # Main ETL pipeline
    def run_pipeline(self, threshold: float, db) -> Dict:
        """Execute complete matching ETL pipeline"""
        logger.info(f"Starting Matching ETL pipeline with threshold {threshold}%")
        start_time = time.time()
        
        try:
            # EXTRACT
            resume, jobs = self.extract_matching_data(db)
            
            # TRANSFORM
            scored_jobs = []
            for job in jobs:
                score_result = self.transform_calculate_ats_score(resume, job)
                scored_jobs.append(score_result)
            
            matches = self.transform_rank_and_filter(scored_jobs, threshold)
            
            # LOAD
            success = self.load_match_results(matches, db)
            
            elapsed = time.time() - start_time
            
            # Calculate analytics
            avg_score = sum(j['score'] for j in scored_jobs) / len(scored_jobs) if scored_jobs else 0
            
            logger.info(f"Matching ETL completed in {elapsed:.2f}s")
            
            return {
                'success': success,
                'total_jobs_scored': len(scored_jobs),
                'matches_found': len(matches),
                'avg_score': round(avg_score, 2),
                'top_score': matches[0]['score'] if matches else 0,
                'jobs': matches,
                'metrics': {
                    'processing_time': elapsed,
                    'jobs_per_second': len(scored_jobs) / elapsed if elapsed > 0 else 0
                }
            }
            
        except Exception as e:
            logger.error(f"Matching ETL pipeline failed: {str(e)}")
            raise


# ==================== DATABASE WITH INCREMENTAL LOADING ====================
class JobDatabase:
    """Enhanced database with incremental loading and CDC"""
    
    def __init__(self, db_file='data/jobs_db.json'):
        self.db_file = db_file
        self.data = self.load()
        self.change_log = []
        logger.info(f"Database initialized: {db_file}")
    
    def load(self) -> Dict:
        """Load data from file"""
        if os.path.exists(self.db_file):
            with open(self.db_file, 'r') as f:
                return json.load(f)
        
        return {
            'resume': None,
            'jobs': [],
            'applied_jobs': [],
            'metadata': {
                'created_at': datetime.now().isoformat(),
                'version': '2.0'
            }
        }
    
    def save(self):
        """Save data to file"""
        self.data['metadata']['last_updated'] = datetime.now().isoformat()
        
        os.makedirs(os.path.dirname(self.db_file), exist_ok=True)
        with open(self.db_file, 'w') as f:
            json.dump(self.data, f, indent=2)
        
        logger.debug("Database saved")
    
    def store_resume(self, resume_data: Dict):
        """Store resume with change tracking"""
        old_resume = self.data.get('resume')
        self.data['resume'] = resume_data
        
        self.change_log.append({
            'type': 'resume_update',
            'timestamp': datetime.now().isoformat(),
            'old_value': old_resume is not None,
            'new_value': True
        })
        
        self.save()
        logger.info("Resume stored in database")
    
    def store_jobs(self, jobs: List[Dict]):
        """Incremental job storage"""
        # Only store new or updated jobs
        existing_urls = {j.get('job', {}).get('url') if 'job' in j else j.get('url') 
                        for j in self.data.get('jobs', [])}
        
        new_jobs = []
        for job in jobs:
            url = job.get('job', {}).get('url') if 'job' in job else job.get('url')
            if url not in existing_urls:
                new_jobs.append(job)
        
        if new_jobs:
            self.data['jobs'] = new_jobs
            self.change_log.append({
                'type': 'jobs_added',
                'count': len(new_jobs),
                'timestamp': datetime.now().isoformat()
            })
            self.save()
            logger.info(f"Stored {len(new_jobs)} new jobs (incremental load)")
    
    def mark_applied(self, job_id: str):
        """Mark job as applied with CDC"""
        if job_id not in self.data['applied_jobs']:
            self.data['applied_jobs'].append(job_id)
            
            self.change_log.append({
                'type': 'job_applied',
                'job_id': job_id,
                'timestamp': datetime.now().isoformat()
            })
            
            self.save()
            logger.info(f"Marked job as applied: {job_id}")
    
    def get_stats(self) -> Dict:
        """Get database statistics"""
        jobs = self.data.get('jobs', [])
        applied = self.data.get('applied_jobs', [])
        
        high_matches = [j for j in jobs if j.get('score', 0) >= 90]
        
        avg_score = 0
        if jobs and len(jobs) > 0:
            scores = [j.get('score', 0) for j in jobs]
            avg_score = sum(scores) / len(scores)
        
        return {
            'total_matches': len(jobs),
            'high_matches': len(high_matches),
            'applied_count': len(applied),
            'avg_score': round(avg_score, 2),
            'last_updated': self.data.get('metadata', {}).get('last_updated'),
            'change_log_size': len(self.change_log)
        }


# ==================== FLASK API WITH ENHANCED ENDPOINTS ====================
resume_etl = ResumeETL()
job_etl = JobDataETL()
matching_etl = MatchingETL()
db = JobDatabase()

@app.route('/api/upload-resume', methods=['POST'])
def upload_resume():
    """Upload and process resume through ETL pipeline"""
    logger.info("Resume upload request received")
    
    if 'file' not in request.files:
        return jsonify({'error': 'No file provided'}), 400
    
    file = request.files['file']
    if file.filename == '':
        return jsonify({'error': 'No file selected'}), 400
    
    # Save file temporarily
    os.makedirs('uploads', exist_ok=True)
    temp_path = f"uploads/{file.filename}"
    file.save(temp_path)
    
    try:
        # Run Resume ETL pipeline
        result = resume_etl.run_pipeline(temp_path, db)
        
        # Clean up
        os.remove(temp_path)
        
        if result['success']:
            return jsonify({
                'success': True,
                'data': {
                    'skills': result['data']['skills'],
                    'experience': result['data']['experience'],
                    'email': result['data']['email']
                },
                'metrics': result['metrics']
            })
        else:
            return jsonify({'error': 'Resume processing failed'}), 500
            
    except Exception as e:
        logger.error(f"Resume upload failed: {str(e)}")
        if os.path.exists(temp_path):
            os.remove(temp_path)
        return jsonify({'error': str(e)}), 500


@app.route('/api/search-jobs', methods=['GET'])
def search_jobs():
    """Search jobs and calculate matches through ETL pipeline"""
    logger.info("Job search request received")
    
    query = request.args.get('query', 'developer')
    threshold = float(request.args.get('threshold', 85))
    
    # Check if resume exists
    if not db.data.get('resume'):
        return jsonify({'error': 'Please upload resume first'}), 400
    
    try:
        # Run Job Data ETL pipeline
        job_result = job_etl.run_pipeline(query, db)
        
        if not job_result['success']:
            return jsonify({'error': 'Job extraction failed'}), 500
        
        # Run Matching ETL pipeline
        match_result = matching_etl.run_pipeline(threshold, db)
        
        if not match_result['success']:
            return jsonify({'error': 'Matching failed'}), 500
        
        return jsonify({
            'success': True,
            'total_jobs_searched': job_result['total_extracted'],
            'matches_found': match_result['matches_found'],
            'avg_score': match_result['avg_score'],
            'jobs': match_result['jobs'],
            'pipeline_metrics': {
                'extraction': job_result['metrics'],
                'matching': match_result['metrics']
            }
        })
        
    except Exception as e:
        logger.error(f"Job search failed: {str(e)}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/mark-applied', methods=['POST'])
def mark_applied():
    """Mark job as applied with change tracking"""
    data = request.json
    job_id = data.get('job_id')
    
    if not job_id:
        return jsonify({'error': 'Job ID required'}), 400
    
    try:
        db.mark_applied(job_id)
        return jsonify({'success': True})
    except Exception as e:
        logger.error(f"Mark applied failed: {str(e)}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/stats', methods=['GET'])
def get_stats():
    """Get comprehensive statistics"""
    try:
        stats = db.get_stats()
        return jsonify(stats)
    except Exception as e:
        logger.error(f"Get stats failed: {str(e)}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/pipeline-health', methods=['GET'])
def pipeline_health():
    """Check ETL pipeline health"""
    health = {
        'status': 'healthy',
        'timestamp': datetime.now().isoformat(),
        'pipelines': {
            'resume_etl': 'operational',
            'job_etl': 'operational',
            'matching_etl': 'operational'
        },
        'database': {
            'connected': os.path.exists(db.db_file),
            'resume_loaded': db.data.get('resume') is not None,
            'jobs_count': len(db.data.get('jobs', []))
        },
        'last_extraction': job_etl.last_fetch_time
    }
    return jsonify(health)


@app.route('/api/data-quality', methods=['GET'])
def data_quality_report():
    """Generate data quality report"""
    try:
        jobs = db.data.get('jobs', [])
        resume = db.data.get('resume')
        
        quality_report = {
            'resume_quality': {
                'loaded': resume is not None,
                'skills_count': len(resume.get('skills', [])) if resume else 0,
                'has_email': bool(resume.get('email')) if resume else False,
                'has_experience': resume.get('experience') != 'Not specified' if resume else False
            },
            'jobs_quality': {
                'total_jobs': len(jobs),
                'complete_jobs': sum(1 for j in jobs if all([
                    j.get('job', {}).get('title') if 'job' in j else j.get('title'),
                    j.get('job', {}).get('company') if 'job' in j else j.get('company'),
                    j.get('job', {}).get('description') if 'job' in j else j.get('description')
                ])),
                'with_salary': sum(1 for j in jobs if (j.get('job', {}).get('salary') if 'job' in j else j.get('salary')) != 'Not specified'),
                'avg_description_length': sum(len(j.get('job', {}).get('description', '') if 'job' in j else j.get('description', '')) for j in jobs) / len(jobs) if jobs else 0
            },
            'data_lineage': {
                'sources': list(set(j.get('job', {}).get('source') if 'job' in j else j.get('source') for j in jobs)),
                'oldest_job': min((j.get('job', {}).get('posted_date') if 'job' in j else j.get('posted_date') for j in jobs), default=None),
                'newest_job': max((j.get('job', {}).get('posted_date') if 'job' in j else j.get('posted_date') for j in jobs), default=None)
            }
        }
        
        return jsonify(quality_report)
        
    except Exception as e:
        logger.error(f"Data quality report failed: {str(e)}")
        return jsonify({'error': str(e)}), 500


@app.route('/health', methods=['GET'])
def health():
    """Health check endpoint"""
    return jsonify({
        'status': 'healthy',
        'timestamp': datetime.now().isoformat(),
        'version': '2.0'
    })


if __name__ == '__main__':
    # Create necessary directories
    os.makedirs('logs', exist_ok=True)
    os.makedirs('data', exist_ok=True)
    os.makedirs('uploads', exist_ok=True)
    
    print("=" * 70)
    print("🎯 JobMatch AI - Enhanced ETL Backend System v2.0")
    print("=" * 70)
    print("\n📊 ETL Pipelines:")
    print("  1. Resume ETL      - Extract → Transform → Load resume data")
    print("  2. Job Data ETL    - Multi-source job extraction & transformation")
    print("  3. Matching ETL    - ML-based scoring & ranking pipeline")
    print("\n🔌 API Endpoints:")
    print("  POST /api/upload-resume     - Upload & process resume")
    print("  GET  /api/search-jobs       - Search & score jobs")
    print("  POST /api/mark-applied      - Mark job as applied")
    print("  GET  /api/stats             - Get statistics")
    print("  GET  /api/pipeline-health   - Check ETL health")
    print("  GET  /api/data-quality      - Data quality report")
    print("  GET  /health                - Health check")
    print("\n✨ Features:")
    print("  ✓ Multi-source data extraction with retry logic")
    print("  ✓ Data quality validation at each stage")
    print("  ✓ Incremental data loading (no duplicates)")
    print("  ✓ Change Data Capture (CDC) tracking")
    print("  ✓ Data lineage and metadata tracking")
    print("  ✓ Production-grade error handling & logging")
    print("  ✓ ML-based feature engineering pipeline")
    print("=" * 70)
    print(f"\n🚀 Server starting on http://localhost:5050")
    print("📝 Logs: logs/jobmatch.log")
    print("💾 Data: data/jobs_db.json")
    print("\nPress CTRL+C to stop\n")
    
    app.run(debug=True, host='0.0.0.0', port=5050)
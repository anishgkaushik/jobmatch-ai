# JobMatch AI - Enhanced Automated Job Search Scheduler with ETL Monitoring
# Install: pip install schedule requests python-dotenv

import schedule
import time
import requests
import json
from datetime import datetime, timedelta
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import os
import logging
from dotenv import load_dotenv
from typing import Dict, List

load_dotenv()

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('logs/scheduler.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# Configuration
API_BASE_URL = os.getenv('API_BASE_URL', 'http://localhost:5050/api')
SEARCH_INTERVAL_MINUTES = int(os.getenv('SEARCH_INTERVAL_MINUTES', 60))
SEARCH_QUERY = os.getenv('SEARCH_QUERY', 'developer')
SCORE_THRESHOLD = int(os.getenv('SCORE_THRESHOLD', 85))
EMAIL_NOTIFICATIONS = os.getenv('EMAIL_NOTIFICATIONS', 'true').lower() == 'true'

# Email Configuration
SMTP_SERVER = os.getenv('SMTP_SERVER', 'smtp.gmail.com')
SMTP_PORT = int(os.getenv('SMTP_PORT', 587))
EMAIL_FROM = os.getenv('EMAIL_FROM', '')
EMAIL_PASSWORD = os.getenv('EMAIL_PASSWORD', '')
EMAIL_TO = os.getenv('EMAIL_TO', '')


class ETLMonitor:
    """Monitor ETL pipeline performance and health"""
    
    def __init__(self):
        self.pipeline_runs = []
        self.errors = []
        self.performance_metrics = {
            'avg_extraction_time': 0,
            'avg_matching_time': 0,
            'total_jobs_processed': 0,
            'success_rate': 0
        }
        logger.info("ETL Monitor initialized")
    
    def record_run(self, run_data: Dict):
        """Record pipeline run for monitoring"""
        self.pipeline_runs.append({
            'timestamp': datetime.now().isoformat(),
            **run_data
        })
        
        # Keep only last 100 runs
        if len(self.pipeline_runs) > 100:
            self.pipeline_runs = self.pipeline_runs[-100:]
        
        # Update metrics
        self._update_metrics()
    
    def record_error(self, error: str):
        """Record pipeline error"""
        self.errors.append({
            'timestamp': datetime.now().isoformat(),
            'error': error
        })
        
        # Keep only last 50 errors
        if len(self.errors) > 50:
            self.errors = self.errors[-50:]
        
        logger.error(f"Pipeline error recorded: {error}")
    
    def _update_metrics(self):
        """Update performance metrics"""
        if not self.pipeline_runs:
            return
        
        recent_runs = self.pipeline_runs[-20:]  # Last 20 runs
        
        # Calculate averages
        extraction_times = [r.get('extraction_time', 0) for r in recent_runs if r.get('extraction_time')]
        matching_times = [r.get('matching_time', 0) for r in recent_runs if r.get('matching_time')]
        
        self.performance_metrics['avg_extraction_time'] = sum(extraction_times) / len(extraction_times) if extraction_times else 0
        self.performance_metrics['avg_matching_time'] = sum(matching_times) / len(matching_times) if matching_times else 0
        
        # Total jobs processed
        self.performance_metrics['total_jobs_processed'] = sum(r.get('jobs_processed', 0) for r in self.pipeline_runs)
        
        # Success rate
        successful = sum(1 for r in recent_runs if r.get('success', False))
        self.performance_metrics['success_rate'] = (successful / len(recent_runs) * 100) if recent_runs else 0
    
    def get_health_report(self) -> Dict:
        """Generate pipeline health report"""
        recent_errors = len([e for e in self.errors if self._is_recent(e['timestamp'], hours=24)])
        
        health_status = 'healthy'
        if recent_errors > 10:
            health_status = 'degraded'
        if recent_errors > 20:
            health_status = 'unhealthy'
        
        return {
            'status': health_status,
            'total_runs': len(self.pipeline_runs),
            'recent_errors_24h': recent_errors,
            'performance': self.performance_metrics,
            'last_run': self.pipeline_runs[-1] if self.pipeline_runs else None
        }
    
    def _is_recent(self, timestamp_str: str, hours: int = 24) -> bool:
        """Check if timestamp is within last N hours"""
        try:
            ts = datetime.fromisoformat(timestamp_str)
            return datetime.now() - ts < timedelta(hours=hours)
        except:
            return False


class JobMatchScheduler:
    """Enhanced automated job search scheduler with ETL monitoring"""
    
    def __init__(self):
        self.last_run = None
        self.total_jobs_found = 0
        self.high_matches_found = 0
        self.notifications_sent = 0
        self.etl_monitor = ETLMonitor()
        logger.info("JobMatch Scheduler initialized")
    
    def log(self, message: str, level: str = 'info'):
        """Log with timestamp and level"""
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        formatted = f"[{timestamp}] {message}"
        
        if level == 'error':
            logger.error(formatted)
        elif level == 'warning':
            logger.warning(formatted)
        else:
            logger.info(formatted)
        
        print(formatted)
    
    def check_backend_health(self) -> bool:
        """Check if backend and ETL pipelines are healthy"""
        try:
            # First check basic health endpoint
            base_url = API_BASE_URL.replace('/api', '')
            self.log(f"Checking backend health at: {base_url}/health")
            
            response = requests.get(f"{base_url}/health", timeout=5)
            
            if response.status_code != 200:
                self.log(f"Health endpoint returned status: {response.status_code}", 'error')
                return False
            
            self.log("✓ Backend health check passed")
            
            # Then check pipeline health
            try:
                pipeline_response = requests.get(f"{API_BASE_URL}/pipeline-health", timeout=5)
                if pipeline_response.status_code == 200:
                    health = pipeline_response.json()
                    self.log(f"✓ Pipeline status: {health.get('status')}")
                    return True
                else:
                    self.log(f"Pipeline health check returned: {pipeline_response.status_code}", 'warning')
                    # Still return True if basic health passed
                    return True
            except Exception as e:
                self.log(f"Pipeline health check failed: {str(e)}", 'warning')
                # Backend is up, just pipeline endpoint had issues
                return True
            
        except requests.exceptions.ConnectionError:
            self.log("❌ ERROR: Cannot connect to backend. Is it running?", 'error')
            self.log(f"   Expected URL: {API_BASE_URL.replace('/api', '')}/health", 'error')
            self.log("   Please start backend with: python app.py", 'error')
            return False
        except requests.exceptions.Timeout:
            self.log("❌ ERROR: Backend connection timeout", 'error')
            return False
        except Exception as e:
            self.log(f"Health check failed: {str(e)}", 'error')
            return False
    
    def get_data_quality_report(self) -> Dict:
        """Fetch data quality report from backend"""
        try:
            response = requests.get(f"{API_BASE_URL}/data-quality", timeout=10)
            if response.status_code == 200:
                return response.json()
            return {}
        except Exception as e:
            self.log(f"Failed to fetch data quality report: {str(e)}", 'warning')
            return {}
    
    def search_jobs(self):
        """Main ETL job search function with monitoring"""
        self.log("=" * 70)
        self.log("🔄 Starting ETL Pipeline: Job Search & Matching")
        self.log("=" * 70)
        
        run_start = time.time()
        run_data = {
            'success': False,
            'jobs_processed': 0,
            'matches_found': 0,
            'extraction_time': 0,
            'matching_time': 0
        }
        
        # Check backend health
        if not self.check_backend_health():
            self.log("❌ ERROR: Backend/ETL pipelines not healthy!", 'error')
            self.etl_monitor.record_error("Backend not healthy")
            return
        
        try:
            # ETL PHASE 1: Extract & Transform Job Data
            self.log("\n📥 Phase 1: Job Data ETL Pipeline")
            self.log("  → Extracting from multiple sources...")
            
            extraction_start = time.time()
            params = {
                'query': SEARCH_QUERY,
                'threshold': SCORE_THRESHOLD
            }
            
            response = requests.get(
                f"{API_BASE_URL}/search-jobs",
                params=params,
                timeout=60
            )
            
            extraction_time = time.time() - extraction_start
            run_data['extraction_time'] = extraction_time
            
            if response.status_code == 200:
                data = response.json()
                
                if data.get('success'):
                    total_searched = data.get('total_jobs_searched', 0)
                    matches_found = data.get('matches_found', 0)
                    avg_score = data.get('avg_score', 0)
                    jobs = data.get('jobs', [])
                    
                    # ETL metrics
                    pipeline_metrics = data.get('pipeline_metrics', {})
                    
                    self.log(f"  ✓ Extracted: {total_searched} jobs")
                    self.log(f"  ✓ Extraction time: {extraction_time:.2f}s")
                    
                    if pipeline_metrics:
                        extraction_metrics = pipeline_metrics.get('extraction', {})
                        self.log(f"  ✓ ETL Metrics:")
                        self.log(f"    - Duplicates removed: {extraction_metrics.get('duplicates_removed', 0)}")
                        self.log(f"    - Sources used: {extraction_metrics.get('sources_used', 0)}")
                    
                    # ETL PHASE 2: Matching & Scoring
                    self.log("\n🎯 Phase 2: ML Matching ETL Pipeline")
                    matching_metrics = pipeline_metrics.get('matching', {})
                    matching_time = matching_metrics.get('processing_time', 0)
                    
                    self.log(f"  ✓ Scored: {total_searched} jobs")
                    self.log(f"  ✓ Matched: {matches_found} high-quality matches (≥{SCORE_THRESHOLD}%)")
                    self.log(f"  ✓ Average score: {avg_score}%")
                    self.log(f"  ✓ Matching time: {matching_time:.2f}s")
                    self.log(f"  ✓ Jobs/second: {matching_metrics.get('jobs_per_second', 0):.2f}")
                    
                    # Update run data
                    run_data['success'] = True
                    run_data['jobs_processed'] = total_searched
                    run_data['matches_found'] = matches_found
                    run_data['matching_time'] = matching_time
                    
                    # Update statistics
                    self.total_jobs_found += total_searched
                    self.high_matches_found += matches_found
                    self.last_run = datetime.now()
                    
                    # ETL PHASE 3: Load & Notify
                    if matches_found > 0:
                        self.log("\n📊 Phase 3: Results & Notification")
                        self.log(f"\n{'='*70}")
                        self.log("🎉 TOP MATCHES FOUND:")
                        self.log(f"{'='*70}")
                        
                        for i, job in enumerate(jobs[:5], 1):
                            job_data = job.get('job', {})
                            score = job.get('score', 0)
                            matched_skills = job.get('matched_skills', [])
                            
                            self.log(f"\n{i}. {job_data.get('title')} at {job_data.get('company')}")
                            self.log(f"   📍 Location: {job_data.get('location')}")
                            self.log(f"   💰 Salary: {job_data.get('salary')}")
                            self.log(f"   ⭐ Match Score: {score}%")
                            self.log(f"   🎯 Matched Skills: {', '.join(matched_skills[:5])}")
                            self.log(f"   🔗 Source: {job_data.get('source')}")
                        
                        # Send email notification
                        if EMAIL_NOTIFICATIONS and matches_found > 0:
                            self.log("\n📧 Sending email notification...")
                            self.send_email_notification(jobs[:5])
                    else:
                        self.log("\nℹ️  No high-scoring matches found this cycle")
                        self.log(f"   (Threshold: {SCORE_THRESHOLD}% | Avg Score: {avg_score}%)")
                    
                    # Data Quality Report
                    self.log("\n📊 Data Quality Report:")
                    quality = self.get_data_quality_report()
                    if quality:
                        resume_quality = quality.get('resume_quality', {})
                        jobs_quality = quality.get('jobs_quality', {})
                        
                        self.log(f"  Resume: {resume_quality.get('skills_count', 0)} skills loaded")
                        self.log(f"  Jobs: {jobs_quality.get('complete_jobs', 0)}/{jobs_quality.get('total_jobs', 0)} complete")
                        self.log(f"  Sources: {', '.join(quality.get('data_lineage', {}).get('sources', []))}")
                
                else:
                    error_msg = data.get('error', 'Unknown error')
                    self.log(f"❌ ERROR: {error_msg}", 'error')
                    self.etl_monitor.record_error(error_msg)
            
            elif response.status_code == 400:
                self.log("❌ ERROR: Resume not uploaded. Please upload your resume first.", 'error')
                self.etl_monitor.record_error("Resume not uploaded")
            
            else:
                error_msg = f"API request failed with status {response.status_code}"
                self.log(f"❌ ERROR: {error_msg}", 'error')
                self.etl_monitor.record_error(error_msg)
        
        except requests.exceptions.Timeout:
            error_msg = "Request timed out"
            self.log(f"❌ ERROR: {error_msg}", 'error')
            self.etl_monitor.record_error(error_msg)
        except Exception as e:
            error_msg = f"Unexpected error: {str(e)}"
            self.log(f"❌ ERROR: {error_msg}", 'error')
            self.etl_monitor.record_error(error_msg)
        
        # Record ETL run
        run_data['total_time'] = time.time() - run_start
        self.etl_monitor.record_run(run_data)
        
        # Pipeline summary
        self.log("\n" + "=" * 70)
        self.log("📈 ETL Pipeline Summary:")
        self.log(f"  Total Time: {run_data['total_time']:.2f}s")
        self.log(f"  Extraction: {run_data['extraction_time']:.2f}s")
        self.log(f"  Matching: {run_data['matching_time']:.2f}s")
        self.log(f"  Jobs Processed: {run_data['jobs_processed']}")
        self.log(f"  Matches Found: {run_data['matches_found']}")
        self.log("=" * 70)
        self.log(f"⏰ Next ETL run scheduled in {SEARCH_INTERVAL_MINUTES} minutes\n")
    
    def send_email_notification(self, jobs: list):
        """Send email notification for new matches"""
        if not all([EMAIL_FROM, EMAIL_PASSWORD, EMAIL_TO]):
            self.log("ℹ️  Email credentials not configured. Skipping notification.", 'warning')
            return
        
        try:
            msg = MIMEMultipart('alternative')
            msg['Subject'] = f"🎯 JobMatch AI: {len(jobs)} New High-Scoring Matches!"
            msg['From'] = EMAIL_FROM
            msg['To'] = EMAIL_TO
            
            html_body = self.build_email_html(jobs)
            part = MIMEText(html_body, 'html')
            msg.attach(part)
            
            with smtplib.SMTP(SMTP_SERVER, SMTP_PORT) as server:
                server.starttls()
                server.login(EMAIL_FROM, EMAIL_PASSWORD)
                server.send_message(msg)
            
            self.notifications_sent += 1
            self.log(f"✓ Email notification sent to {EMAIL_TO}")
        
        except Exception as e:
            self.log(f"ERROR: Failed to send email: {str(e)}", 'error')
    
    def build_email_html(self, jobs: list) -> str:
        """Build HTML email content"""
        jobs_html = ""
        
        for job in jobs:
            job_data = job.get('job', {})
            score = job.get('score', 0)
            matched_skills = job.get('matched_skills', [])
            
            score_color = '#4CAF50' if score >= 90 else '#2196F3'
            
            jobs_html += f"""
            <div style="border: 1px solid #e0e0e0; border-radius: 8px; padding: 20px; margin: 15px 0; background: white;">
                <h3 style="margin: 0 0 10px 0; color: #1a1a1a;">{job_data.get('title')}</h3>
                <p style="margin: 5px 0; color: #666;">
                    <strong>{job_data.get('company')}</strong> • {job_data.get('location')}
                </p>
                <p style="margin: 10px 0;">
                    <span style="background: {score_color}; color: white; padding: 5px 15px; border-radius: 20px; font-weight: bold;">
                        {score}% Match
                    </span>
                </p>
                <p style="margin: 10px 0; color: #666;">
                    <strong>💰 Salary:</strong> {job_data.get('salary')}
                </p>
                <p style="margin: 10px 0; color: #666;">
                    <strong>🎯 Matched Skills:</strong> {', '.join(matched_skills[:5])}
                </p>
                <p style="margin: 10px 0;">
                    <a href="{job_data.get('url')}" style="background: #2196F3; color: white; padding: 10px 20px; text-decoration: none; border-radius: 5px; display: inline-block;">
                        View & Apply →
                    </a>
                </p>
            </div>
            """
        
        html = f"""
        <html>
        <body style="font-family: Arial, sans-serif; max-width: 600px; margin: 0 auto; padding: 20px; background: #f5f5f5;">
            <div style="background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); padding: 30px; border-radius: 10px 10px 0 0; text-align: center;">
                <h1 style="color: white; margin: 0;">🎯 JobMatch AI</h1>
                <p style="color: white; margin: 10px 0;">New High-Scoring Job Matches Found!</p>
            </div>
            
            <div style="background: white; padding: 30px; border-radius: 0 0 10px 10px;">
                <p style="font-size: 16px; color: #333;">
                    Great news! Our <strong>ETL pipeline</strong> found <strong>{len(jobs)} new job opportunities</strong> that match your resume with a score of <strong>{SCORE_THRESHOLD}% or higher</strong>.
                </p>
                
                {jobs_html}
                
                <div style="margin-top: 30px; padding: 20px; background: #f9f9f9; border-radius: 8px;">
                    <p style="color: #666; margin: 0; text-align: center;">
                        <strong>📊 ETL Pipeline Active</strong><br>
                        Automated job search running every {SEARCH_INTERVAL_MINUTES} minutes
                    </p>
                </div>
            </div>
            
            <div style="text-align: center; margin-top: 20px; color: #999; font-size: 12px;">
                <p>JobMatch AI - Automated Job Discovery System with Production ETL</p>
                <p>Last run: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</p>
            </div>
        </body>
        </html>
        """
        
        return html
    
    def print_statistics(self):
        """Print comprehensive statistics including ETL metrics"""
        self.log("\n" + "=" * 70)
        self.log("📊 COMPREHENSIVE STATISTICS")
        self.log("=" * 70)
        
        # Job statistics
        self.log("\n🎯 Job Search Statistics:")
        self.log(f"  Total jobs searched: {self.total_jobs_found}")
        self.log(f"  High matches found: {self.high_matches_found}")
        self.log(f"  Notifications sent: {self.notifications_sent}")
        if self.last_run:
            self.log(f"  Last run: {self.last_run.strftime('%Y-%m-%d %H:%M:%S')}")
        
        # ETL Pipeline Health
        health = self.etl_monitor.get_health_report()
        self.log("\n🔧 ETL Pipeline Health:")
        self.log(f"  Status: {health['status'].upper()}")
        self.log(f"  Total pipeline runs: {health['total_runs']}")
        self.log(f"  Recent errors (24h): {health['recent_errors_24h']}")
        
        # Performance Metrics
        perf = health['performance']
        self.log("\n⚡ Performance Metrics:")
        self.log(f"  Avg extraction time: {perf['avg_extraction_time']:.2f}s")
        self.log(f"  Avg matching time: {perf['avg_matching_time']:.2f}s")
        self.log(f"  Total jobs processed: {perf['total_jobs_processed']}")
        self.log(f"  Success rate: {perf['success_rate']:.1f}%")
        
        self.log("=" * 70 + "\n")
    
    def run(self):
        """Start the scheduler with ETL monitoring"""
        self.log("=" * 70)
        self.log("🚀 JobMatch AI Scheduler v2.0 - Enhanced ETL Edition")
        self.log("=" * 70)
        self.log(f"\n⚙️  Configuration:")
        self.log(f"  Search interval: Every {SEARCH_INTERVAL_MINUTES} minutes")
        self.log(f"  Score threshold: {SCORE_THRESHOLD}%")
        self.log(f"  Search query: '{SEARCH_QUERY}'")
        self.log(f"  Email notifications: {'Enabled' if EMAIL_NOTIFICATIONS else 'Disabled'}")
        
        self.log(f"\n📊 ETL Pipeline Architecture:")
        self.log(f"  1. Job Data ETL: Extract → Transform → Load")
        self.log(f"  2. Matching ETL: Feature Engineering → Scoring → Ranking")
        self.log(f"  3. Notification Pipeline: Event Detection → Transform → Deliver")
        
        self.log(f"\n🔍 Data Quality Features:")
        self.log(f"  ✓ Schema validation at each stage")
        self.log(f"  ✓ Deduplication in transformation layer")
        self.log(f"  ✓ Incremental data loading")
        self.log(f"  ✓ Change Data Capture (CDC)")
        self.log(f"  ✓ Data lineage tracking")
        self.log("")
        
        # Run immediately on start
        self.search_jobs()
        
        # Schedule regular runs
        schedule.every(SEARCH_INTERVAL_MINUTES).minutes.do(self.search_jobs)
        
        # Print statistics every 6 hours
        schedule.every(6).hours.do(self.print_statistics)
        
        # Print ETL health every hour
        def print_etl_health():
            health = self.etl_monitor.get_health_report()
            self.log(f"\n🏥 ETL Health Check: {health['status'].upper()}")
            self.log(f"  Success rate: {health['performance']['success_rate']:.1f}%")
            self.log(f"  Recent errors: {health['recent_errors_24h']}\n")
        
        schedule.every(1).hours.do(print_etl_health)
        
        # Keep running
        try:
            while True:
                schedule.run_pending()
                time.sleep(1)
        except KeyboardInterrupt:
            self.log("\n" + "=" * 70)
            self.log("👋 Scheduler stopped by user")
            self.log("=" * 70)
            self.print_statistics()


if __name__ == "__main__":
    # Create necessary directories
    os.makedirs('logs', exist_ok=True)
    
    scheduler = JobMatchScheduler()
    scheduler.run()
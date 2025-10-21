# troubleshoot.py - Diagnostic script for JobMatch AI
"""
Run this script to diagnose connection issues between scheduler and backend
Usage: python troubleshoot.py
"""

import requests
import sys
import os
from datetime import datetime

class Colors:
    GREEN = '\033[92m'
    RED = '\033[91m'
    YELLOW = '\033[93m'
    BLUE = '\033[94m'
    ENDC = '\033[0m'
    BOLD = '\033[1m'

def print_header(text):
    print(f"\n{Colors.BOLD}{Colors.BLUE}{'='*70}{Colors.ENDC}")
    print(f"{Colors.BOLD}{Colors.BLUE}{text}{Colors.ENDC}")
    print(f"{Colors.BOLD}{Colors.BLUE}{'='*70}{Colors.ENDC}\n")

def print_success(text):
    print(f"{Colors.GREEN}✓ {text}{Colors.ENDC}")

def print_error(text):
    print(f"{Colors.RED}✗ {text}{Colors.ENDC}")

def print_warning(text):
    print(f"{Colors.YELLOW}⚠ {text}{Colors.ENDC}")

def print_info(text):
    print(f"{Colors.BLUE}ℹ {text}{Colors.ENDC}")

def check_python_version():
    """Check Python version"""
    print_header("1. Checking Python Version")
    version = sys.version_info
    print(f"Python version: {version.major}.{version.minor}.{version.micro}")
    
    if version.major >= 3 and version.minor >= 8:
        print_success("Python version is compatible (3.8+)")
        return True
    else:
        print_error("Python 3.8+ required")
        return False

def check_dependencies():
    """Check if required packages are installed"""
    print_header("2. Checking Dependencies")
    
    required = [
        'flask', 'flask_cors', 'PyPDF2', 'docx', 'sklearn',
        'bs4', 'requests', 'schedule', 'dotenv'
    ]
    
    missing = []
    for package in required:
        try:
            __import__(package)
            print_success(f"{package} is installed")
        except ImportError:
            print_error(f"{package} is NOT installed")
            missing.append(package)
    
    if missing:
        print_warning(f"\nMissing packages: {', '.join(missing)}")
        print_info("Install with: pip install -r requirements.txt")
        return False
    
    print_success("\nAll dependencies installed")
    return True

def check_directory_structure():
    """Check if required directories exist"""
    print_header("3. Checking Directory Structure")
    
    dirs = ['logs', 'data', 'uploads']
    all_exist = True
    
    for d in dirs:
        if os.path.exists(d):
            print_success(f"{d}/ directory exists")
        else:
            print_warning(f"{d}/ directory missing - creating...")
            try:
                os.makedirs(d)
                print_success(f"Created {d}/ directory")
            except Exception as e:
                print_error(f"Failed to create {d}/: {e}")
                all_exist = False
    
    return all_exist

def check_files():
    """Check if required files exist"""
    print_header("4. Checking Required Files")
    
    files = {
        'app.py': 'Backend application',
        'scheduler.py': 'Job scheduler',
        'requirements.txt': 'Dependencies list'
    }
    
    all_exist = True
    for file, desc in files.items():
        if os.path.exists(file):
            print_success(f"{file} - {desc}")
        else:
            print_error(f"{file} is MISSING - {desc}")
            all_exist = False
    
    if os.path.exists('.env'):
        print_success(".env - Configuration file")
    else:
        print_warning(".env is missing (optional)")
    
    return all_exist

def check_backend_connection():
    """Check if backend is running and accessible"""
    print_header("5. Checking Backend Connection")
    
    base_url = 'http://localhost:5000'
    
    print_info(f"Attempting to connect to: {base_url}")
    
    # Test basic connection
    try:
        response = requests.get(f"{base_url}/health", timeout=5)
        
        if response.status_code == 200:
            print_success("Backend is running and responding")
            print_info(f"Response: {response.json()}")
            return True
        else:
            print_error(f"Backend returned unexpected status: {response.status_code}")
            print_info(f"Response: {response.text}")
            return False
            
    except requests.exceptions.ConnectionError:
        print_error("Cannot connect to backend!")
        print_warning("Backend is not running on http://localhost:5000")
        print_info("\nTo start backend:")
        print_info("  1. Open a new terminal")
        print_info("  2. Navigate to project directory")
        print_info("  3. Run: python app.py")
        print_info("  4. Wait for 'Server running on http://localhost:5000'")
        print_info("  5. Then run scheduler in different terminal")
        return False
        
    except requests.exceptions.Timeout:
        print_error("Connection timeout!")
        print_warning("Backend is slow to respond or hanging")
        return False
        
    except Exception as e:
        print_error(f"Unexpected error: {str(e)}")
        return False

def check_api_endpoints():
    """Test all API endpoints"""
    print_header("6. Testing API Endpoints")
    
    base_url = 'http://localhost:5000'
    endpoints = [
        ('/health', 'GET', 'Health check'),
        ('/api/pipeline-health', 'GET', 'Pipeline health'),
        ('/api/stats', 'GET', 'Statistics'),
    ]
    
    all_working = True
    for endpoint, method, desc in endpoints:
        try:
            response = requests.get(f"{base_url}{endpoint}", timeout=5)
            if response.status_code == 200:
                print_success(f"{endpoint} - {desc}")
            else:
                print_warning(f"{endpoint} - returned {response.status_code}")
                all_working = False
        except Exception as e:
            print_error(f"{endpoint} - {str(e)}")
            all_working = False
    
    return all_working

def check_port_5000():
    """Check if port 5000 is available or in use"""
    print_header("7. Checking Port 5000")
    
    import socket
    
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        result = sock.connect_ex(('localhost', 5000))
        sock.close()
        
        if result == 0:
            print_success("Port 5000 is in use (backend likely running)")
            return True
        else:
            print_warning("Port 5000 is not in use (backend not running)")
            return False
    except Exception as e:
        print_error(f"Cannot check port: {str(e)}")
        return False

def check_logs():
    """Check recent log entries"""
    print_header("8. Checking Recent Logs")
    
    log_file = 'logs/jobmatch.log'
    
    if not os.path.exists(log_file):
        print_warning("No log file found yet")
        return True
    
    try:
        with open(log_file, 'r') as f:
            lines = f.readlines()
            recent = lines[-10:] if len(lines) > 10 else lines
            
            print_info(f"Last {len(recent)} log entries:")
            for line in recent:
                print(f"  {line.strip()}")
        
        # Check for errors
        errors = [line for line in lines if 'ERROR' in line]
        if errors:
            print_warning(f"\nFound {len(errors)} error(s) in logs")
            print_info("Recent errors:")
            for error in errors[-3:]:
                print(f"  {error.strip()}")
        else:
            print_success("No errors in logs")
        
        return True
    except Exception as e:
        print_error(f"Cannot read logs: {str(e)}")
        return False

def test_resume_upload():
    """Test if resume upload would work"""
    print_header("9. Testing Resume Upload Capability")
    
    # Check if we can write to uploads directory
    test_file = 'uploads/test.txt'
    try:
        with open(test_file, 'w') as f:
            f.write('test')
        os.remove(test_file)
        print_success("Can write to uploads/ directory")
        return True
    except Exception as e:
        print_error(f"Cannot write to uploads/: {str(e)}")
        return False

def provide_recommendations(results):
    """Provide recommendations based on test results"""
    print_header("10. Recommendations")
    
    if not results['backend_connection']:
        print_error("CRITICAL: Backend is not running")
        print_info("\n📋 Quick Fix:")
        print_info("  1. Open NEW terminal window")
        print_info("  2. cd to your project directory")
        print_info("  3. Run: python app.py")
        print_info("  4. Wait for success message")
        print_info("  5. Keep that terminal open")
        print_info("  6. Run scheduler in DIFFERENT terminal")
        print_info("\n  Terminal 1: python app.py")
        print_info("  Terminal 2: python scheduler.py")
        return
    
    if not results['dependencies']:
        print_warning("Missing dependencies")
        print_info("\n📋 Fix:")
        print_info("  pip install -r requirements.txt")
        return
    
    if not results['files']:
        print_error("Missing required files")
        print_info("\n📋 Fix:")
        print_info("  Make sure you saved all files:")
        print_info("  - app.py (backend)")
        print_info("  - scheduler.py (scheduler)")
        print_info("  - requirements.txt (dependencies)")
        return
    
    if all(results.values()):
        print_success("✓ All checks passed!")
        print_info("\nYou're ready to run:")
        print_info("  Terminal 1: python app.py")
        print_info("  Terminal 2: python scheduler.py")
    else:
        print_warning("Some checks failed - review errors above")

def main():
    print(f"\n{Colors.BOLD}{'='*70}")
    print(f"  JobMatch AI - Troubleshooting & Diagnostic Tool")
    print(f"  Running diagnostics at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"{'='*70}{Colors.ENDC}\n")
    
    results = {
        'python_version': check_python_version(),
        'dependencies': check_dependencies(),
        'directories': check_directory_structure(),
        'files': check_files(),
        'port': check_port_5000(),
        'backend_connection': check_backend_connection(),
        'api_endpoints': False,  # Will be set below
        'logs': check_logs(),
        'upload_capability': test_resume_upload()
    }
    
    # Only test API if backend is running
    if results['backend_connection']:
        results['api_endpoints'] = check_api_endpoints()
    
    provide_recommendations(results)
    
    # Summary
    print_header("Summary")
    passed = sum(1 for v in results.values() if v)
    total = len(results)
    
    print(f"\nTests Passed: {passed}/{total}")
    
    if passed == total:
        print_success("\n🎉 All systems operational!")
    elif results['backend_connection']:
        print_warning("\n⚠️  System partially operational")
    else:
        print_error("\n❌ System not operational - backend not running")
    
    print(f"\n{Colors.BOLD}End of diagnostics{Colors.ENDC}\n")

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print(f"\n\n{Colors.YELLOW}Diagnostics interrupted by user{Colors.ENDC}\n")
        sys.exit(0)
    except Exception as e:
        print(f"\n{Colors.RED}Unexpected error: {str(e)}{Colors.ENDC}\n")
        sys.exit(1)
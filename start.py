# start.py - Easy startup script for JobMatch AI
"""
This script helps you start the entire JobMatch AI system correctly
Usage: python start.py
"""

import subprocess
import sys
import time
import requests
import os

def print_banner():
    print("""
╔═══════════════════════════════════════════════════════════╗
║                                                           ║
║         🎯  JobMatch AI - Easy Startup Script  🎯         ║
║                                                           ║
║              Starting Your ETL Pipeline System            ║
║                                                           ║
╚═══════════════════════════════════════════════════════════╝
    """)

def check_files():
    """Check if required files exist"""
    print("\n📋 Checking required files...")
    
    required_files = {
        'app.py': 'Backend server',
        'scheduler.py': 'Job scheduler',
        'requirements.txt': 'Dependencies'
    }
    
    missing = []
    for file, desc in required_files.items():
        if os.path.exists(file):
            print(f"  ✓ {file} ({desc})")
        else:
            print(f"  ✗ {file} is MISSING")
            missing.append(file)
    
    if missing:
        print(f"\n❌ Missing files: {', '.join(missing)}")
        print("Please save all required files first.")
        return False
    
    print("\n✓ All required files present\n")
    return True

def create_directories():
    """Create necessary directories"""
    print("📁 Creating directories...")
    
    dirs = ['logs', 'data', 'uploads']
    for d in dirs:
        if not os.path.exists(d):
            os.makedirs(d)
            print(f"  ✓ Created {d}/")
        else:
            print(f"  ✓ {d}/ already exists")
    
    print()

def check_dependencies():
    """Check if dependencies are installed"""
    print("📦 Checking dependencies...")
    
    try:
        import flask
        import PyPDF2
        import docx
        import sklearn
        import bs4
        import schedule
        print("  ✓ All dependencies installed\n")
        return True
    except ImportError as e:
        print(f"  ✗ Missing dependency: {e.name}")
        print("\n❌ Please install dependencies:")
        print("   pip install -r requirements.txt\n")
        return False

def start_backend():
    """Start the backend server"""
    print("🚀 Starting backend server...")
    print("   URL: http://localhost:5000")
    print("   Press Ctrl+C to stop\n")
    print("="*60)
    
    try:
        # Start backend
        process = subprocess.Popen(
            [sys.executable, 'app.py'],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            universal_newlines=True,
            bufsize=1
        )
        
        # Wait for backend to start
        print("\n⏳ Waiting for backend to start...")
        max_attempts = 30
        for i in range(max_attempts):
            try:
                response = requests.get('http://localhost:5050/health', timeout=1)
                if response.status_code == 200:
                    print("\n✓ Backend started successfully!\n")
                    print("="*60)
                    return process
            except:
                pass
            time.sleep(1)
            if i % 5 == 0:
                print(f"  Still waiting... ({i+1}s)")
        
        print("\n❌ Backend failed to start within 30 seconds")
        process.terminate()
        return None
        
    except Exception as e:
        print(f"\n❌ Error starting backend: {str(e)}")
        return None

def start_scheduler():
    """Start the scheduler"""
    print("\n⏰ Starting job scheduler...")
    print("   This will search for jobs automatically")
    print("   Press Ctrl+C to stop\n")
    print("="*60)
    
    try:
        process = subprocess.Popen(
            [sys.executable, 'scheduler.py'],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            universal_newlines=True,
            bufsize=1
        )
        return process
    except Exception as e:
        print(f"\n❌ Error starting scheduler: {str(e)}")
        return None

def show_menu():
    """Show startup menu"""
    print("\n" + "="*60)
    print("What would you like to start?")
    print("="*60)
    print("\n1. 🚀 Start Backend Only")
    print("2. ⏰ Start Scheduler Only (requires backend running)")
    print("3. 🎯 Start Complete System (Backend + Scheduler)")
    print("4. 🔍 Run Diagnostics")
    print("5. ❌ Exit")
    print()
    
    choice = input("Enter your choice (1-5): ").strip()
    return choice

def main():
    print_banner()
    
    # Pre-flight checks
    if not check_files():
        sys.exit(1)
    
    create_directories()
    
    if not check_dependencies():
        sys.exit(1)
    
    # Show menu
    choice = show_menu()
    
    if choice == '1':
        print("\n" + "="*60)
        print("Starting Backend Server Only")
        print("="*60)
        backend = start_backend()
        if backend:
            print("\n📊 Backend is running!")
            print("\n💡 Next steps:")
            print("   1. Open browser: http://localhost:5000/health")
            print("   2. Open dashboard.html in your browser")
            print("   3. Upload your resume and search for jobs")
            print("\n   To start scheduler, open another terminal and run:")
            print("   python scheduler.py")
            print("\n   Press Ctrl+C to stop backend")
            try:
                backend.wait()
            except KeyboardInterrupt:
                print("\n\n👋 Stopping backend...")
                backend.terminate()
                backend.wait()
                print("✓ Backend stopped\n")
    
    elif choice == '2':
        print("\n" + "="*60)
        print("Starting Scheduler Only")
        print("="*60)
        
        # Check if backend is running
        try:
            response = requests.get('http://localhost:5000/health', timeout=2)
            if response.status_code == 200:
                print("\n✓ Backend is running")
            else:
                print("\n❌ Backend is not responding correctly")
                print("   Please start backend first (Option 1)")
                return
        except:
            print("\n❌ Backend is not running!")
            print("   Please start backend first:")
            print("   python app.py")
            return
        
        scheduler = start_scheduler()
        if scheduler:
            print("\n⏰ Scheduler is running!")
            print("\n   It will search for jobs automatically every hour")
            print("   Press Ctrl+C to stop scheduler")
            try:
                scheduler.wait()
            except KeyboardInterrupt:
                print("\n\n👋 Stopping scheduler...")
                scheduler.terminate()
                scheduler.wait()
                print("✓ Scheduler stopped\n")
    
    elif choice == '3':
        print("\n" + "="*60)
        print("Starting Complete System")
        print("="*60)
        print("\n⚠️  Important: This will open TWO processes")
        print("   You'll need to press Ctrl+C to stop both\n")
        
        backend = start_backend()
        if not backend:
            print("\n❌ Failed to start backend")
            return
        
        print("\n" + "="*60)
        time.sleep(2)
        
        scheduler = start_scheduler()
        if not scheduler:
            print("\n❌ Failed to start scheduler")
            backend.terminate()
            return
        
        print("\n" + "="*60)
        print("\n🎉 Complete system is running!")
        print("="*60)
        print("\n✓ Backend: http://localhost:5000")
        print("✓ Scheduler: Running (searches every 60 minutes)")
        print("\n💡 Next steps:")
        print("   1. Open dashboard.html in your browser")
        print("   2. Upload your resume")
        print("   3. Click 'Start ETL Pipeline' to search for jobs")
        print("\n   Press Ctrl+C to stop everything")
        
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\n\n👋 Stopping everything...")
            print("   Stopping scheduler...")
            scheduler.terminate()
            time.sleep(1)
            print("   Stopping backend...")
            backend.terminate()
            time.sleep(1)
            print("\n✓ All stopped\n")
    
    elif choice == '4':
        print("\n" + "="*60)
        print("Running Diagnostics")
        print("="*60 + "\n")
        
        if os.path.exists('troubleshoot.py'):
            subprocess.run([sys.executable, 'troubleshoot.py'])
        else:
            print("❌ troubleshoot.py not found")
            print("   Please save the troubleshooting script first")
    
    elif choice == '5':
        print("\n👋 Goodbye!\n")
    
    else:
        print("\n❌ Invalid choice\n")

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n👋 Interrupted by user\n")
        sys.exit(0)
    except Exception as e:
        print(f"\n❌ Error: {str(e)}\n")
        sys.exit(1)